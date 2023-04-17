FROM docker.io/rust:1.68-bullseye AS builder
ENV CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse
# ENV CARGO_TARGET_DIR=/target
WORKDIR /src/
RUN cargo init --bin
COPY Cargo.toml Cargo.lock ./
COPY benches/ benches/
RUN cargo build --release
COPY . /src/
RUN touch src/main.rs && cargo build --release --no-default-features --features=json

FROM docker.io/debian:bullseye
RUN apt-get update && apt-get install ca-certificates -y && apt-get clean
WORKDIR /app/
COPY --from=builder /src/target/release/clearcut /app/
# COPY --from=builder /src/target/release/import /app/clearcut-import
ENTRYPOINT [ "/app/clearcut" ]
