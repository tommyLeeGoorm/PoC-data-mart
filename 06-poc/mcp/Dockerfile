# MCP 서버 이미지 — Task 17. ClusterIP로만 노출(Ingress 없음, 스펙 5-3).
FROM node:20-slim

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build && npm prune --omit=dev

# getSchemaGuide()가 런타임에 process.cwd() 기준으로 이 파일을 읽는다(schemaGuide.ts).
COPY schema-guide.md ./schema-guide.md

ENV HOST=0.0.0.0
ENV PORT=8091

CMD ["node", "dist/src/app.js"]
