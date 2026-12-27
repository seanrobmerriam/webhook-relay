# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS build
WORKDIR /src

# Build dependencies first so they are cached between code changes.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/bin \
    && echo 'fn main() {}' > src/main.rs \
    && echo 'fn main() {}' > src/bin/demo-receiver.rs \
    && touch src/lib.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY src ./src
RUN touch src/lib.rs src/main.rs src/bin/demo-receiver.rs \
    && cargo build --release --locked --bins

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data relay \
    && mkdir -p /data && chown relay /data
COPY --from=build /src/target/release/webhook-relay /src/target/release/demo-receiver /usr/local/bin/
USER relay
WORKDIR /data
ENV BIND_ADDR=0.0.0.0:8080 \
    DATABASE_PATH=/data/webhook-relay.db
VOLUME /data
EXPOSE 8080
CMD ["webhook-relay"]
