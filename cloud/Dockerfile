FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS build
WORKDIR /build
COPY Cargo.lock Cargo.toml ./
COPY vendor vendor
COPY src src
RUN cargo build --locked --release --bin ice1-v3
FROM ghcr.io/astral-sh/uv:0.8.22@sha256:9874eb7afe5ca16c363fe80b294fe700e460df29a55532bbfea234a0f12eddb1 AS uv
FROM python:3.13-slim-bookworm@sha256:f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3
WORKDIR /opt/ice1
COPY --from=build /build/target/release/ice1-v3 /usr/local/bin/ice1-v3
ENV ICE1_V3_BIN=/usr/local/bin/ice1-v3
COPY --from=uv /uv /usr/local/bin/uv
COPY cloud/pyproject.toml cloud/uv.lock ./
RUN uv sync --frozen --no-dev --no-cache
COPY --chmod=644 cloud/v3.py cloud/intake.sql cloud/guard.py cloud/rows.py cloud/publisher.py cloud/journal.py cloud/pipeline.py cloud/service.py ./
ENV PYTHONDONTWRITEBYTECODE=1
ADD --chmod=444 --checksum=sha256:90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem /opt/rds.pem
USER 65532:65532
ENTRYPOINT ["/opt/ice1/.venv/bin/python", "service.py"]
CMD ["serve"]
