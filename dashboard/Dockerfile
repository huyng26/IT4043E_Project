# docker build -t urban-air-quality-dashboard:local dashboard
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build

FROM nginx:1.27-alpine
COPY nginx.conf /etc/nginx/nginx.conf
COPY --from=build /app/dist /usr/share/nginx/html
# The numeric UID of the nginx user, so Kubernetes can verify runAsNonRoot.
USER 101
EXPOSE 8080
CMD ["nginx", "-g", "daemon off;"]
