FROM rust:1.89.0-bookworm@sha256:948f9b08a66e7fe01b03a98ef1c7568292e07ec2e4fe90d88c07bb14563c84ff AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --locked --release -p mirrorjam-cli

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
# Shell-free runtime with TLS, glibc and native C++ libraries. The image
# scan remains mandatory; no vulnerable packages are filtered from reports.
COPY --from=build /src/target/release/mirrorjam /usr/local/bin/mirrorjam
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/mirrorjam"]
CMD ["--help"]
