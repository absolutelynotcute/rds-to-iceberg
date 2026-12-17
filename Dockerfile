FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS build
WORKDIR /build
COPY Cargo.lock Cargo.toml ./
COPY vendor vendor
COPY src src
RUN cargo build --locked --release --bin ice1

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY --from=build /build/target/release/ice1 /usr/local/bin/ice1
COPY vendor/iceberg-catalog-sql/LICENSE vendor/iceberg-catalog-sql/NOTICE /usr/share/doc/ice1/
USER 10001:10001
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/ice1"]
