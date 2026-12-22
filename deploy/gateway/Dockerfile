# LedgerFlow HTTP gateway (Stage 3A, ADR-0024) and operations console (Stage 3C, ADR-0026): the only container with a
# host-facing port. A reproducible two-stage build: the console is compiled from the committed lockfile in a Node image,
# and only its static files are copied into the nginx image. Node, npm and the sources are not in the final image.
ARG NODE_IMAGE=node:24.24.0-slim
ARG NGINX_IMAGE=nginx:1.30.9-alpine

FROM ${NODE_IMAGE} AS console-build
WORKDIR /console
# Dependencies first: this layer is rebuilt only when the lockfile changes. --ignore-scripts: no package runs code at install.
COPY frontend/package.json frontend/package-lock.json frontend/.npmrc ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY frontend/index.html frontend/tsconfig.json frontend/tsconfig.app.json frontend/tsconfig.node.json frontend/vite.config.ts ./
COPY frontend/public ./public
COPY frontend/src ./src
RUN npm run build

FROM ${NGINX_IMAGE}
COPY --chmod=0644 deploy/gateway/nginx.conf /etc/nginx/nginx.conf
COPY --chmod=0644 deploy/gateway/security-headers.conf /etc/nginx/ledgerflow-security-headers.conf
COPY --chmod=0755 deploy/gateway/40-ui-config.sh /docker-entrypoint.d/40-ui-config.sh
COPY --from=console-build /console/dist /usr/share/nginx/html
RUN find /usr/share/nginx/html -type d -exec chmod 0755 {} + && find /usr/share/nginx/html -type f -exec chmod 0644 {} +
