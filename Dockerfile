# Stage 1: Build the binary
FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o load-balancer .

# Stage 2: Minimal runtime image
FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/load-balancer .

EXPOSE 8080

ENTRYPOINT ["./load-balancer"]
