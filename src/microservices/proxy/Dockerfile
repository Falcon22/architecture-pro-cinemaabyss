FROM golang:1.23-alpine AS builder

WORKDIR /app

COPY pkg/ ./pkg/
COPY microservices/proxy/go.mod ./microservices/proxy/

WORKDIR /app/microservices/proxy
RUN go mod download

COPY microservices/proxy/ ./

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o proxy-service .

FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root/

COPY --from=builder /app/microservices/proxy/proxy-service .

EXPOSE 8000

CMD ["./proxy-service"]
