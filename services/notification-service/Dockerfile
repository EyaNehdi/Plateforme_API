FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY services/notification-service/package.json services/notification-service/package-lock.json ./
RUN npm ci --omit=dev

COPY services/notification-service/src ./src

USER node
EXPOSE 3007
CMD ["node", "src/index.js"]
