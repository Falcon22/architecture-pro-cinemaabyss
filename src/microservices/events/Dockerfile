FROM golang:1.23-alpine AS builder

WORKDIR /app

COPY pkg/ ./pkg/
COPY microservices/events/go.mod microservices/events/go.sum ./microservices/events/

WORKDIR /app/microservices/events
RUN go mod download

COPY microservices/events/ ./

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o events-service .

FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root/

COPY --from=builder /app/microservices/events/events-service .

EXPOSE 8082

CMD ["./events-service"]
