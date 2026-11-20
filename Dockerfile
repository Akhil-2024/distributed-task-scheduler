
# Stage 1: Build Go application
FROM golang:1-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG APP=api

RUN CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -o /app/server ./cmd/${APP}

# Stage 2: Runtime
FROM alpine:latest

RUN apk add --no-cache ca-certificates

WORKDIR /app

COPY --from=builder /app/server ./server

USER 10001:10001

EXPOSE 8080

CMD ["./server"]
