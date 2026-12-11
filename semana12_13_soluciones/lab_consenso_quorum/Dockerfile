FROM golang:1.26-alpine AS builder
WORKDIR /build
COPY consenso_mesh.go .
RUN go mod init consenso_mesh && CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/consenso_node consenso_mesh.go
FROM alpine:3.21
WORKDIR /app
COPY --from=builder /app/consenso_node .
EXPOSE 8000
ENTRYPOINT ["./consenso_node"]
