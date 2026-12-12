FROM rust:1.85.1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --locked --release -p mirrorjam-cli

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/mirrorjam /usr/local/bin/mirrorjam
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/mirrorjam"]
CMD ["--help"]
