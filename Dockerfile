# syntax=docker/dockerfile:1

FROM rust:1.95-slim-bookworm AS builder

# aws-lc-sys builds with CMake, whose default generator requires make.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake make \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src

RUN cargo build --release --locked --features server,ingest

FROM debian:bookworm-slim AS runtime

# TLS trust store for S3/object-store HTTPS. The Rust TLS stack is compiled
# into the binary, so no runtime OpenSSL is needed.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system spock \
    && useradd --system --gid spock --home-dir /nonexistent --no-create-home --shell /usr/sbin/nologin spock

COPY --from=builder /build/target/release/spock /usr/local/bin/spock
RUN chmod 0755 /usr/local/bin/spock

USER spock

EXPOSE 9200

ENTRYPOINT ["spock"]
