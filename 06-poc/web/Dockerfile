# 웹 채팅 백엔드 이미지 — Task 19. ClusterIP로 노출(Service/web-chat, 3001).
FROM node:20-slim

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
COPY public ./public
RUN npm run build && npm prune --omit=dev

ENV PORT=3001

CMD ["node", "dist/src/app.js"]
