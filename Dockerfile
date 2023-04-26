FROM docker.io/rust:1.69-bullseye AS builder
ENV CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse
# ENV CARGO_TARGET_DIR=/target
WORKDIR /src/
RUN cargo init --bin
COPY Cargo.toml Cargo.lock ./
COPY benches/ benches/
RUN cargo build --release
COPY . /src/
RUN touch src/main.rs && cargo build --release --no-default-features

FROM docker.io/debian:bullseye
RUN apt-get update && apt-get install ca-certificates -y && apt-get clean
WORKDIR /app/

ENV TINI_VERSION v0.19.0
ADD https://github.com/krallin/tini/releases/download/${TINI_VERSION}/tini /tini
RUN chmod +x /tini

COPY --from=builder /src/target/release/clearcut /app/
# COPY --from=builder /src/target/release/import /app/clearcut-import
ENTRYPOINT ["/tini", "-v", "--", "/app/clearcut"]
