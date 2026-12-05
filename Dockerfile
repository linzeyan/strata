# syntax=docker/dockerfile:1

# The aggregator and the leaf worker are one binary (`strata`, `strata worker`); the leaves and
# meta are Postgres 17 with pgvector (docker-compose.yml), not this image.
#
# Two ways to fill the image:
#   docker build .                    compiles from the sources (make build-image)
#   docker build --target prebuilt C  copies the binary `strata` at the root of context C: the
#                                     release workflow's, compiled on the runner with the
#                                     shipping LTO, so each architecture compiles once.

# On the same Debian release as the runtime image, so the binary links against the glibc it runs
# with. 1.97 is the toolchain the tree is built and tested with (2026-11-28).
FROM rust:1.97-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY vendor ./vendor
RUN cargo build --release --locked --bin strata

# distroless/cc carries glibc and libgcc, and no shell or package manager. The nonroot tag runs as
# uid 65532 with HOME=/home/nonroot, under which the segment cache defaults to .cache/ (set
# STRATA_SEGMENT_CACHE_DIR to a mounted volume to keep it past the container).
FROM gcr.io/distroless/cc-debian13:nonroot AS base
# The binary's defaults listen on 127.0.0.1, which nothing outside the container reaches.
# STRATA_AUTH still defaults to trust, as the binary's does: set it before publishing the port.
ENV STRATA_LISTEN=0.0.0.0:5433 \
    STRATA_WORKER_LISTEN=0.0.0.0:5450
# The Postgres protocol (aggregator) and the worker's gRPC.
EXPOSE 5433 5450
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/strata"]

FROM base AS prebuilt
COPY strata /usr/local/bin/strata

# Last, so a plain `docker build .` builds this one.
FROM base AS runtime
COPY --from=build /src/target/release/strata /usr/local/bin/strata
