# SRV-214 Rust ingest gateway / store worker. Build context: rust/ (workspace root).
#   docker build -f infra/rust/Dockerfile --build-arg BIN=oht-ingest -t oht-ingest-rs:local rust
#   docker build -f infra/rust/Dockerfile --build-arg BIN=oht-store  -t oht-store-rs:local  rust
#   docker build -f infra/rust/Dockerfile --build-arg BIN=oht-replay -t oht-replay-rs:local rust   (DSH-517 one-shot quarantine replay)
# The build stage is also the dev/test toolchain (cmake for librdkafka's static build).
FROM rust:1.90-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ARG BIN=oht-ingest
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p ${BIN} && cp target/release/${BIN} /app

FROM debian:bookworm-slim
COPY --from=build /app /usr/local/bin/app
USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/app"]
