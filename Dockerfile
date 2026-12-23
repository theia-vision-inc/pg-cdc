# syntax=docker/dockerfile:1

FROM rust:1.100.1-slim-trixie@sha256:391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578 AS build
ARG TARGETARCH
ENV RUSTUP_TOOLCHAIN=1.99.0
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry \
    --mount=type=cache,target=/src/target,id=cargo-target-${TARGETARCH} \
    cargo build --release --locked --package pg-cdc \
    && cp target/release/pg-cdc /usr/local/bin/pg-cdc

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:b7e81cb1af38d9345680e68bcf564d388f96304e25222030fc8c051faf8565b3
COPY --from=build /usr/local/bin/pg-cdc /usr/local/bin/pg-cdc
USER nonroot:nonroot
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=3 \
    CMD ["/usr/local/bin/pg-cdc", "health"]
ENTRYPOINT ["/usr/local/bin/pg-cdc"]
CMD ["run", "--config", "/etc/pg-cdc/config.yaml"]
