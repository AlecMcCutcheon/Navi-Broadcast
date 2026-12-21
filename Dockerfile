# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder
WORKDIR /build
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data /music
COPY --from=builder /build/target/release/navi-broadcast /usr/local/bin/navi-broadcast
ENV NAVI_DATA_DIR=/data \
    NAVI_MUSIC_DIR=/music \
    NAVI_PORT=4533
EXPOSE 4533
VOLUME ["/data", "/music"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD curl -fsS http://127.0.0.1:4533/health || exit 1
ENTRYPOINT ["navi-broadcast"]
CMD ["serve"]
