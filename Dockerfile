FROM node:22-alpine AS builder

WORKDIR /app

COPY package*.json ./
RUN npm install

COPY . .
RUN npm run build

FROM node:22-alpine

WORKDIR /app

ENV NODE_ENV=production
RUN apk add --no-cache iproute2

COPY package*.json ./
RUN npm install --omit=dev

COPY --from=builder /app/dist ./dist
COPY --from=builder /app/src ./src
COPY scripts ./scripts

RUN mkdir -p logs snapshots && chmod +x scripts/docker-entry.sh

EXPOSE 5000

ENTRYPOINT ["./scripts/docker-entry.sh"]
