FROM rust:1.91-bookworm AS chef

RUN apt-get -qq update && apt-get install -y -q \
    pkg-config curl clang git build-essential

RUN cargo install cargo-chef
WORKDIR /build

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json
COPY . .
RUN cargo build --release -p hancho

FROM debian:bookworm-slim AS runtime

RUN apt-get update -q -y \
        && apt-get install -q -y ca-certificates libssl3 \
        && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/hancho /usr/local/bin/hancho

ENTRYPOINT ["/usr/local/bin/hancho"]