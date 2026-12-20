# Stage 1: Build Ant Design Web Console
FROM node:22-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

# Stage 2: Build Rust single binary (with embedded web/dist)
FROM rust:1.91-slim AS rust-builder
RUN apt-get update && apt-get install -y --no-install-recommends build-essential pkg-config cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY deploy/grafana/rustcdc-dashboard.json ./deploy/grafana/rustcdc-dashboard.json
COPY --from=web-builder /src/web/dist ./web/dist
RUN cargo build --release --locked -p rustcdc-cli -p rustcdc-agent

# Stage 3: Minimal non-root runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
    && groupadd --system rustcdc \
    && useradd --system --gid rustcdc --home-dir /var/lib/rustcdc --shell /usr/sbin/nologin rustcdc \
    && mkdir -p /var/lib/rustcdc/wal \
    && chown -R rustcdc:rustcdc /var/lib/rustcdc
COPY --from=rust-builder /src/target/release/rustcdc /usr/local/bin/rustcdc
COPY --from=rust-builder /src/target/release/rustcdc-agent /usr/local/bin/rustcdc-agent
ENV RUSTCDC_LISTEN="0.0.0.0:6081" \
    RUSTCDC_CONFIG_PATH="/var/lib/rustcdc/rustcdc.config.json" \
    RUSTCDC_WAL_DIR="/var/lib/rustcdc/wal" \
    RUSTCDC_EMBEDDED_AGENT="true" \
    MIMALLOC_PURGE_DELAY="1000" \
    MALLOC_ARENA_MAX="2"
WORKDIR /var/lib/rustcdc
USER rustcdc
EXPOSE 6081
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:6081/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/rustcdc"]
CMD ["server"]
