FROM node:24-bookworm-slim AS build
WORKDIR /app
COPY typescript/package.json typescript/package-lock.json ./
COPY typescript/vendor ./vendor
RUN npm ci
COPY typescript/tsconfig.json typescript/tsconfig.build.json ./
COPY typescript/src ./src
RUN npm run build && npm prune --omit=dev

FROM node:24-bookworm-slim
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY examples/multi-vm-compose/instance.mjs ./instance.mjs
CMD ["node", "instance.mjs"]
