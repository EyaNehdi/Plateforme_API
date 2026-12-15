# Built from the repo root (docker-compose context: .) to get the contract
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/payment-service/package.json services/payment-service/package-lock.json ./
RUN npm ci --omit=dev

COPY services/payment-service/src ./src
COPY contracts/payments.v1.yaml /contracts/payments.v1.yaml
ENV CONTRACT_PATH=/contracts/payments.v1.yaml

USER node
EXPOSE 3003
CMD ["node", "src/index.js"]
