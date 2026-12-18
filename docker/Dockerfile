# syntax=docker/dockerfile:1
#
# One Dockerfile for all four services; build it with `docker buildx bake`
# (see docker-bake.hcl). The builder stage compiles every binary in a single
# cargo invocation per architecture, and each service stage only copies its
# own binary out of it — so a release compiles the workspace twice (amd64 +
# arm64), not once per service per architecture.
#
# `tradingbutler-base` is the builder toolchain (docker/base/Dockerfile). bake
# links it in as a named context (target:base), so the base always comes from
# the same commit; a plain `docker build` uses a local image of that name
# (`make docker-base`).
#
# Every build stage runs on the build host's platform and cross-compiles to
# musl; the runtime stages only COPY. No emulation (QEMU) is involved, so keep
# RUN instructions out of the runtime stages.

FROM --platform=$BUILDPLATFORM tradingbutler-base AS chef
WORKDIR /app

# Recipe of the workspace's dependencies. Its content only changes when a
# manifest or Cargo.lock does, which keeps the cook layer below cached across
# source-only changes.
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY sdk ./sdk
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
ARG TARGETARCH
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --locked \
      --target "$(/get_rust_target.sh ${TARGETARCH})" \
      --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY sdk ./sdk
RUN RUST_TARGET="$(/get_rust_target.sh ${TARGETARCH})" && \
    cargo build --release --locked --target "${RUST_TARGET}" \
      -p collector -p json-writer -p rate-streamer -p admin-api && \
    mkdir /out && \
    for bin in collector json-writer rate-streamer admin-api; do \
      cp "target/${RUST_TARGET}/release/${bin}" /out/; \
    done

FROM gcr.io/distroless/static-debian13:nonroot AS runtime
USER nonroot
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/app/service", "healthcheck"]
ENTRYPOINT ["/app/service"]
CMD ["start"]

FROM runtime AS collector
COPY --from=builder /out/collector /app/service

FROM runtime AS json-writer
COPY --from=builder /out/json-writer /app/service

FROM runtime AS rate-streamer
COPY --from=builder /out/rate-streamer /app/service

FROM runtime AS admin-api
COPY --from=builder /out/admin-api /app/service
