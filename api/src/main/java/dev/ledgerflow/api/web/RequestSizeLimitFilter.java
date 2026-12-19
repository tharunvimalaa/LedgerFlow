package dev.ledgerflow.api.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.Serial;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Bounds every {@code /v1} request body to {@value #MAX_BODY_BYTES} bytes. A declared
 * Content-Length above the bound is refused before anything is read; a chunked body is counted
 * while it is read and refused as soon as it passes the bound. Either way the answer is 413
 * {@link ErrorCode#PAYLOAD_TOO_LARGE} and nothing is processed.
 */
public final class RequestSizeLimitFilter extends OncePerRequestFilter {

    public static final int MAX_BODY_BYTES = 16 * 1024;

    /** Raised while reading a chunked body that is too large; mapped to 413 by {@link ApiErrorHandler}. */
    public static final class TooLargeException extends IOException {
        @Serial
        private static final long serialVersionUID = 1L;

        TooLargeException() {
            super("request body exceeds " + MAX_BODY_BYTES + " bytes");
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith("/v1/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (request.getContentLengthLong() > MAX_BODY_BYTES) {
            response.setStatus(ErrorCode.PAYLOAD_TOO_LARGE.status().value());
            response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
            response.setHeader("Connection", "close");
            response.getWriter().write("{\"type\":\"" + ErrorCode.PAYLOAD_TOO_LARGE.type() + "\",\"title\":\""
                    + ErrorCode.PAYLOAD_TOO_LARGE.title() + "\",\"status\":413,\"detail\":\"the request body exceeds "
                    + MAX_BODY_BYTES + " bytes\",\"code\":\"" + ErrorCode.PAYLOAD_TOO_LARGE.name() + "\"}");
            return;
        }
        chain.doFilter(new Bounded(request), response);
    }

    private static final class Bounded extends HttpServletRequestWrapper {
        private ServletInputStream stream;

        Bounded(HttpServletRequest request) {
            super(request);
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            if (stream == null) {
                stream = new Counting(super.getInputStream());
            }
            return stream;
        }
    }

    private static final class Counting extends ServletInputStream {
        private final ServletInputStream delegate;
        private long read;

        Counting(ServletInputStream delegate) {
            this.delegate = delegate;
        }

        private int count(int n) throws TooLargeException {
            if (n > 0) {
                read += n;
                if (read > MAX_BODY_BYTES) {
                    throw new TooLargeException();
                }
            }
            return n;
        }

        @Override
        public int read() throws IOException {
            int b = delegate.read();
            if (b >= 0) {
                count(1);
            }
            return b;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            return count(delegate.read(buffer, offset, length));
        }

        @Override
        public boolean isFinished() {
            return delegate.isFinished();
        }

        @Override
        public boolean isReady() {
            return delegate.isReady();
        }

        @Override
        public void setReadListener(ReadListener listener) {
            delegate.setReadListener(listener);
        }
    }
}
