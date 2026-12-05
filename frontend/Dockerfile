FROM node:22.12.0-alpine AS build
WORKDIR /app
COPY frontend/package*.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build
FROM nginx:1.27.3-alpine
COPY --from=build /app/dist /usr/share/nginx/html
COPY infrastructure/proxy/nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 8080
