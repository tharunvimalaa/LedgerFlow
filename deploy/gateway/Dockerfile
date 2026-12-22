# LedgerFlow HTTP gateway (Stage 3A, ADR-0024): the only container with a host-facing port.
ARG NGINX_IMAGE=nginx:1.30.9-alpine
FROM ${NGINX_IMAGE}
COPY --chmod=0644 deploy/gateway/nginx.conf /etc/nginx/nginx.conf
