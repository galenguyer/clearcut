FROM docker.io/rustlang/rust:nightly-bullseye AS builder
ENV CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse
# ENV CARGO_TARGET_DIR=/target
WORKDIR /src/
RUN cargo init --bin
COPY Cargo.toml Cargo.lock ./
COPY benches/ benches/
RUN cargo build --release
COPY . /src/
RUN touch src/main.rs && cargo build --release

FROM debian:bullseye
RUN apt update && apt install ca-certificates -y
COPY --from=builder /src/target/release/clearcut /app/
COPY --from=builder /src/target/release/import /app/clearcut-import
WORKDIR /app/
ENTRYPOINT [ "/app/clearcut" ]