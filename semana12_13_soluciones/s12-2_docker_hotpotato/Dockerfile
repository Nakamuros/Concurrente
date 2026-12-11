FROM golang:1.26-alpine AS builder
WORKDIR /build
COPY hotpotato_mesh.go .
RUN go mod init hotpotato_mesh && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/hotpotato_node hotpotato_mesh.go

FROM alpine:3.21
WORKDIR /app
COPY --from=builder /app/hotpotato_node .
EXPOSE 9002
ENTRYPOINT ["./hotpotato_node"]
