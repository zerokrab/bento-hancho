FROM rust:1.91-bookworm AS builder

ARG DEBIAN_FRONTEND=noninteractive
ENV TZ="America/Los_Angeles"

RUN apt-get -qq update && apt-get install -y -q \
    pkg-config curl clang git build-essential

WORKDIR /build/
COPY ./src ./src
COPY ./migrations ./migrations
COPY ./Cargo.lock .
COPY ./Cargo.toml .

RUN cargo build --release

FROM debian:bookworm-slim AS runtime

COPY --from=builder /build/target/release/bento-hancho /app/bento-hancho

ENTRYPOINT ["/app/bento-hancho"]