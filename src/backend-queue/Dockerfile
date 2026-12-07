FROM node:22-alpine
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev --no-audit --no-fund
COPY server.js queue.js worker.js valkey.js ./
USER node
EXPOSE 8080 8081 8082 8083 8084 8085
CMD ["node", "server.js"]
