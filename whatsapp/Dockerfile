FROM node:20-slim

WORKDIR /app

ENV WHATSAPP_DATA_DIR=/app/.wa_auth

COPY package.json ./
RUN npm install --omit=dev

COPY index.js ./

EXPOSE 4000

CMD ["node", "index.js"]

