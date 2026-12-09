FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder

WORKDIR /project

COPY . .

WORKDIR /project/test/integration

RUN apk --no-cache add build-base && go mod download

CMD ["go", "test", "-v", "-race", "-count=1", "-timeout=10m", "."]
