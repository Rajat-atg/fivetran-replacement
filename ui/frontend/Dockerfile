FROM node:20-alpine AS build
WORKDIR /app

COPY ui/frontend/package*.json ./
RUN if [ -f package-lock.json ]; then npm ci; else npm install; fi

COPY ui/frontend/ ./

ARG VITE_API_BASE_URL=/api/v1
ARG VITE_GOOGLE_CLIENT_ID=676340939696-edje4kl041be2qedps3a82jb30fj2cev.apps.googleusercontent.com
ARG VITE_OKTA_ISSUER=
ARG VITE_OKTA_CLIENT_ID=
ARG VITE_OKTA_REDIRECT_URI=

ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}
ENV VITE_GOOGLE_CLIENT_ID=${VITE_GOOGLE_CLIENT_ID}
ENV VITE_OKTA_ISSUER=${VITE_OKTA_ISSUER}
ENV VITE_OKTA_CLIENT_ID=${VITE_OKTA_CLIENT_ID}
ENV VITE_OKTA_REDIRECT_URI=${VITE_OKTA_REDIRECT_URI}

RUN npm run build

FROM nginx:1.27-alpine
COPY --from=build /app/dist /usr/share/nginx/html
COPY ui/nginx/default.conf.template /etc/nginx/templates/default.conf.template
ENV BACKEND_UPSTREAM_URL=http://localhost:8080
ENV NGINX_ENVSUBST_FILTER=BACKEND_UPSTREAM_URL
EXPOSE 8080
CMD ["nginx", "-g", "daemon off;"]
