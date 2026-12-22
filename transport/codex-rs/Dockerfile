# syntax=docker/dockerfile:1.7
# Builds apiary-codex-transportd targeting Ubuntu 22.04 (glibc 2.35) with
# statically linked vendored OpenSSL 3.x + aws-lc-rs.
#
# Export binary to ./bin/linux-amd64/apiary-codex-transportd:
#   docker build --platform linux/amd64 --target export \
#     --output type=local,dest=bin/linux-amd64 transport/codex-rs

FROM ubuntu:22.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive
ENV RUSTUP_HOME=/usr/local/rustup
ENV CARGO_HOME=/usr/local/cargo
ENV PATH=/usr/local/cargo/bin:$PATH

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    cmake \
    curl \
    git \
    perl \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

ARG RUST_VERSION=1.96.1
RUN curl -fsSL https://sh.rustup.rs | sh -s -- -y --default-toolchain "${RUST_VERSION}" --profile minimal \
    && rustc --version && cargo --version

WORKDIR /src

# Cache dependency compilation first.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo 'pub fn _stub() {}' > src/lib.rs \
    && echo 'fn main() {}' > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY src ./src
COPY tests ./tests

# Touch source files so Cargo rebuilds the crate after replacing the stubs.
RUN touch src/lib.rs src/main.rs \
    && cargo test --locked \
    && cargo build --release --locked \
    && strip target/release/apiary-codex-transportd

FROM scratch AS export
COPY --from=builder /src/target/release/apiary-codex-transportd /apiary-codex-transportd
