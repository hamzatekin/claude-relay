# syntax=docker/dockerfile:1
FROM node:24-slim
# Pinned so an upgrade is a commit: change the number and push (see README, "Updating Claude Code").
ARG CLAUDE_CODE_VERSION=2.1.358
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && npm install -g "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" \
 && npm cache clean --force
COPY server.ts /app/server.ts
USER node
WORKDIR /app
ENV NODE_ENV=production PORT=8788
EXPOSE 8788
CMD ["node", "server.ts"]
