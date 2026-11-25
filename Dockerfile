FROM docker.io/rust:1.100-trixie AS builder
WORKDIR /src/
RUN cargo init --bin
COPY Cargo.toml Cargo.lock ./
RUN cargo build --release
COPY . /src/
RUN touch src/main.rs && cargo build --release

FROM docker.io/debian:trixie-slim
RUN DEBIAN_FRONTEND=noninteractive apt-get update -y \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        tini \
        ca-certificates \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app/

COPY --from=builder /src/target/release/clearcut /app/
COPY --from=builder /src/target/release/clearcut-admin /app/clearcut-admin
ENTRYPOINT ["/usr/bin/tini", "-v", "--", "/app/clearcut"]
