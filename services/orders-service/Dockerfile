# Built from the repo root (docker-compose context: .) to get the contract
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/orders-service/package.json services/orders-service/package-lock.json ./
RUN npm ci --omit=dev

COPY services/orders-service/src ./src
COPY contracts/orders.v1.yaml /contracts/orders.v1.yaml
ENV CONTRACT_PATH=/contracts/orders.v1.yaml

USER node
EXPOSE 3001
CMD ["node", "src/index.js"]
