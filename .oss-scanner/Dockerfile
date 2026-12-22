# Build environment for Anthropic's OSS Scanner.
# https://github.com/anthropics/oss-scanner
# Network access is available while this image builds and removed afterwards, so
# every dependency has to be fetched here.
FROM rust:1-bookworm

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates clang cmake git libssl-dev make pkg-config python3 \
    && rm -rf /var/lib/apt/lists/*

COPY . /src
WORKDIR /src

ENV RUSTFLAGS="-C force-frame-pointers=yes"

# Cargo.lock is not committed, so resolve the versions a new consumer would get.
# `cargo fetch` also downloads the dependencies of optional features.
RUN cargo generate-lockfile && cargo fetch --locked
ENV CARGO_NET_OFFLINE=true

# Build the library, tests and examples once per runtime.
RUN cargo test --locked --workspace --no-run \
    && cd s3 \
    && cargo test --locked --no-run --no-default-features \
         --features async-std-native-tls,tags,fail-on-err \
    && cargo test --locked --no-run --no-default-features \
         --features sync-native-tls,tags,fail-on-err

# Run the credential-free suite across every runtime and TLS configuration. This
# also leaves those configurations compiled. The tests use loopback servers only.
RUN make test || echo "WARNING: make test reported failures"
