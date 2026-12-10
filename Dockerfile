# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /src

# Cache dependency compilation separately from application source
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src client \
    && printf 'fn main() {}\n' > src/main.rs \
    && printf '' > src/lib.rs \
    && cargo build --release --locked \
    && rm -rf src client

# Build the real binary with embedded thin client assets
COPY src ./src
COPY client ./client
RUN touch src/lib.rs src/main.rs \
    && cargo build --release --locked \
    && strip target/release/abus-hub

FROM debian:bookworm-slim AS runtime

RUN groupadd --gid 10001 abus \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin abus \
    && mkdir -p /data \
    && chown 10001:10001 /data

COPY --from=builder /src/target/release/abus-hub /usr/local/bin/abus-hub

USER 10001:10001
WORKDIR /data

ENV ABUS_BIND=0.0.0.0:7700 \
    ABUS_DB=/data/bus.db \
    ABUS_MAX_HOPS=16 \
    RUST_LOG=info

EXPOSE 7700
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/abus-hub", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/abus-hub"]
CMD ["serve"]
