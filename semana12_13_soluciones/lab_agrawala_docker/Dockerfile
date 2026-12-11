FROM golang:1.26-alpine AS builder
WORKDIR /build
COPY agrawala_mesh.go .
RUN go mod init agrawala_mesh && CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/agrawala_node agrawala_mesh.go
FROM alpine:3.21
WORKDIR /app
COPY --from=builder /app/agrawala_node .
EXPOSE 9000
ENTRYPOINT ["./agrawala_node"]
