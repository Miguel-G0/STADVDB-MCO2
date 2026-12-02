FROM node:20-alpine
WORKDIR /srv
COPY package*.json ./
RUN npm install --omit=dev
COPY app ./app
COPY scripts ./scripts
EXPOSE 3000
CMD ["node", "app/server.js"]
