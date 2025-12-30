FROM node:20.16-alpine

RUN mkdir -p /code
WORKDIR /code

COPY . /code

RUN yarn install --production && yarn cache clean
RUN yarn build

ENV NODE_OPTIONS="--max-old-space-size=1536"

CMD ["yarn","start"]

EXPOSE 8080
