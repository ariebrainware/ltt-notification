FROM golang:1.26-alpine AS builder
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -ldflags "-s -w" -o /ltt-notification .

FROM alpine:3
RUN adduser -S -u 1000 ltt && mkdir -p /data && chown ltt /data
COPY --from=builder /ltt-notification /usr/local/bin/ltt-notification
USER ltt
VOLUME ["/data"]
EXPOSE 50052
HEALTHCHECK --interval=10s --timeout=5s --retries=5 CMD ["ltt-notification", "healthcheck"]
ENTRYPOINT ["ltt-notification"]
