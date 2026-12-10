FROM node:22-alpine AS base
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev --no-audit --no-fund
USER node
EXPOSE 8080

FROM base AS admission-worker
COPY admission-worker.js kubernetes.js valkey.js ./waiting-room/
COPY --from=backend_queue /server.js /worker.js /queue.js /valkey.js ./backend-queue/
CMD ["node", "waiting-room/admission-worker.js"]

FROM base AS ticket-api
COPY ticket-api.js http.js valkey.js ./
CMD ["node", "ticket-api.js"]

FROM base AS socket
COPY socket.js http.js valkey.js ./
CMD ["node", "socket.js"]

FROM base AS admission-gateway
COPY admission-gateway.js http.js kubernetes.js valkey.js ./
CMD ["node", "admission-gateway.js"]

FROM base AS frontend
COPY frontend.js http.js valkey.js ./
COPY public ./public
CMD ["node", "frontend.js"]
