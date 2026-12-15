# Built from the repo root (docker-compose context: .) to get the contract
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/dashboard-api/package.json services/dashboard-api/package-lock.json ./
RUN npm ci --omit=dev

COPY services/dashboard-api/src ./src
COPY contracts/dashboard.v1.yaml /contracts/dashboard.v1.yaml
ENV CONTRACT_PATH=/contracts/dashboard.v1.yaml

USER node
EXPOSE 3005
CMD ["node", "src/index.js"]
