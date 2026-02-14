FROM node:20-alpine

WORKDIR /app

COPY producer/package.json ./
RUN npm install

COPY producer/index.js ./
COPY schemas/ ./schemas/

CMD ["node", "index.js"]
