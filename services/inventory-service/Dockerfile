# Built from the repo root (docker-compose context: .) to get the contract
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/inventory-service/package.json services/inventory-service/package-lock.json ./
RUN npm ci --omit=dev

COPY services/inventory-service/src ./src
COPY contracts/inventory.v1.yaml /contracts/inventory.v1.yaml
ENV CONTRACT_PATH=/contracts/inventory.v1.yaml

USER node
EXPOSE 3002
CMD ["node", "src/index.js"]
