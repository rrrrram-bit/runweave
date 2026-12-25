# syntax=docker/dockerfile:1
FROM node:26-alpine AS build
WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY . .
ARG VITE_API_BASE_URL=/api
ENV VITE_API_BASE_URL=$VITE_API_BASE_URL
RUN npm run build

FROM nginx:1.27-alpine
RUN rm -f /etc/nginx/conf.d/default.conf \
    && mkdir -p /run/nginx \
    && sed -i '/^user\s\+nginx;/d; s|/run/nginx.pid|/run/nginx/nginx.pid|' /etc/nginx/nginx.conf \
    && chown -R nginx:nginx /run/nginx /var/cache/nginx /var/log/nginx /etc/nginx/conf.d /usr/share/nginx/html
COPY --chown=nginx:nginx 00-realip.conf /etc/nginx/conf.d/00-realip.conf
COPY --chown=nginx:nginx nginx.conf /etc/nginx/conf.d/default.conf
COPY --chmod=0755 18-runweave-proxy.sh /docker-entrypoint.d/18-runweave-proxy.sh
COPY --chown=nginx:nginx --from=build /app/dist /usr/share/nginx/html

USER nginx
RUN nginx -t && rm -f /run/nginx/nginx.pid
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --retries=6 --start-period=5s \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null 2>&1 || exit 1
