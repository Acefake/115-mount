FROM golang:1.26-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends libfuse-dev gcc && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG VERSION=0.3.1
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/115-mount ./cmd/115-mount

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates fuse tzdata && rm -rf /var/lib/apt/lists/* \
    && sed -i 's/^#user_allow_other/user_allow_other/' /etc/fuse.conf || true

COPY --from=builder /out/115-mount /usr/local/bin/115-mount

ENV MOUNT115_CONFIG=/data/config.json \
    MOUNT115_CACHE_DIR=/cache

VOLUME ["/data", "/cache", "/mnt/115"]
EXPOSE 11580

ENTRYPOINT ["/usr/local/bin/115-mount"]
CMD ["-headless", "-listen", "0.0.0.0:11580"]
