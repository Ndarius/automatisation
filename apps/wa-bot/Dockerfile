FROM node:20-bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends git openssh-client ca-certificates && rm -rf /var/lib/apt/lists/* \
  && git config --global url."https://github.com/".insteadOf "ssh://git@github.com/" \
  && git config --global url."https://github.com/".insteadOf "git@github.com:" \
  && git config --global url."https://github.com/".insteadOf "git@github.com/" \
  && git config --global url."https://github.com/".insteadOf "ssh://github.com/"

WORKDIR /app

COPY package.json ./
COPY apps/wa-bot/package.json ./apps/wa-bot/package.json

RUN npm install --workspace=apps/wa-bot

COPY apps/wa-bot ./apps/wa-bot

RUN npm run build -w apps/wa-bot

ENV NODE_ENV=production
EXPOSE 3000

CMD ["npm", "run", "start", "-w", "apps/wa-bot"]
