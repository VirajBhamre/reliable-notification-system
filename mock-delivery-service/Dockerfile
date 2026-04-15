# syntax=docker/dockerfile:1

FROM node:20-alpine
RUN apk add --no-cache curl
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund
COPY server.js ./
ENV SERVER_PORT=8080
EXPOSE 8080
CMD ["node", "server.js"]
