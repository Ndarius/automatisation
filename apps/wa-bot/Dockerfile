FROM node:20-bookworm-slim

WORKDIR /app

COPY package.json package-lock.json* ./
COPY apps/wa-bot/package.json ./apps/wa-bot/package.json

RUN npm install --workspace=apps/wa-bot --omit=dev=false

COPY apps/wa-bot ./apps/wa-bot
COPY package.json ./package.json

RUN npm run build -w apps/wa-bot

ENV NODE_ENV=production
EXPOSE 3000

CMD ["npm", "run", "start", "-w", "apps/wa-bot"]
