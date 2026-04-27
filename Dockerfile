# syntax=docker/dockerfile:1.7

FROM rust:1.91-bookworm AS chef

RUN apt-get -qq update && apt-get install -y -q \
    pkg-config curl clang git build-essential sccache

ENV RUSTC_WRAPPER=/usr/bin/sccache \
    SCCACHE_DIR=/var/cache/sccache

RUN cargo install cargo-chef
WORKDIR /build

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/hancho/Cargo.toml crates/hancho/
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /build/recipe.json recipe.json
RUN --mount=type=cache,id=sccache,target=/var/cache/sccache \
    --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git \
    cargo chef cook --release --recipe-path recipe.json
COPY . .
RUN --mount=type=cache,id=sccache,target=/var/cache/sccache \
    --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git \
    cargo build --release -p hancho

FROM debian:bookworm-slim AS runtime

RUN apt-get update -q -y \
        && apt-get install -q -y ca-certificates libssl3 curl \
        && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/hancho /usr/local/bin/hancho

ENTRYPOINT ["/usr/local/bin/hancho"]
