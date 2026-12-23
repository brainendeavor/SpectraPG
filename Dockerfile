# syntax=docker/dockerfile:1
# ------------------------------------------------------------------------------
# SpectraPG Runtime Dockerfile (PGv3 Wire Pooler, Observability Tap & PostgREST)
# ------------------------------------------------------------------------------

FROM rust:1-slim-bookworm AS builder
WORKDIR /usr/src/spectrapg

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY diagnostics ./diagnostics
COPY crates ./crates
COPY assets ./assets

RUN cargo build --release -p spectrapg-server --bin spectrapg

# Ultra-lean runtime image
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system spectrapg \
    && useradd --system --gid spectrapg --home-dir /etc/spectrapg --shell /usr/sbin/nologin spectrapg

COPY --from=builder /usr/src/spectrapg/target/release/spectrapg /usr/local/bin/spectrapg

WORKDIR /etc/spectrapg
COPY spectra-pg.toml /etc/spectrapg/spectra-pg.toml
RUN chown -R spectrapg:spectrapg /etc/spectrapg

USER spectrapg

EXPOSE 6432 6433 3000

ENV RUST_LOG=info

HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
  CMD curl -sf http://127.0.0.1:6433/healthz || exit 1

ENTRYPOINT ["spectrapg"]
CMD ["--config", "/etc/spectrapg/spectra-pg.toml"]
