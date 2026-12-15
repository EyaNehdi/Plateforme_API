# Built from the repo root (docker-compose context: .) to get the GraphQL schema
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/catalog-service/package.json services/catalog-service/package-lock.json ./
RUN npm ci --omit=dev

COPY services/catalog-service/src ./src
COPY contracts/catalog.v1.graphql /contracts/catalog.v1.graphql
ENV CONTRACT_PATH=/contracts/catalog.v1.graphql

USER node
EXPOSE 3004
CMD ["node", "src/index.js"]
