# syntax=docker/dockerfile:1
#
# eez-node image. Builds the production node binaries (release) with cargo-chef
# dependency-layer caching — reth is a large, rarely-changing tree, so
# the cooked-deps layer is reused across code changes.
#
# The node build is self-contained in `crates/` and `Cargo.{toml,lock}`; the
# Solidity protocol submodule and `contracts/` are NOT needed (ABI is
# inline `sol!`). The proof-signer target also needs the provers/ submodule.
# Contract deploys are a separate `forge` step (see scripts/deploy.sh +
# README).

# ── chef base: toolchain + system deps reth/mdbx/secp256k1 need ───────
FROM rust:1.96-bookworm AS chef
RUN apt-get update && apt-get install -y --no-install-recommends \
        clang libclang-dev pkg-config cmake libssl-dev git ca-certificates protobuf-compiler mold \
    && rm -rf /var/lib/apt/lists/* \
    && cargo install cargo-chef --locked
# reth_gnosis turns on reth's `jit` (evm2-jit → LLVM 23) and `gmp` (m4).
COPY scripts/ci/install-llvm.sh /usr/local/lib/eez/install-llvm.sh
RUN bash /usr/local/lib/eez/install-llvm.sh && rm -rf /var/lib/apt/lists/*
ENV LLVM_SYS_231_PREFIX=/usr/lib/llvm-23
ENV PATH="/usr/lib/llvm-23/bin:${PATH}"
# mold cuts the final link from tens of seconds (single-threaded bfd on a
# reth-sized symbol table) to a few. Set here so cook and build see the
# SAME flags — RUSTFLAGS is part of cargo's fingerprint, and a mismatch
# between the two RUNs would rebuild deps in the hot source layer.
# Docker-only on purpose: host builds keep the default linker.
ENV RUSTFLAGS="-C link-arg=-fuse-ld=mold"
WORKDIR /build

# ── planner: compute the dependency recipe from manifests ────────────
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo chef prepare --recipe-path recipe.json

# ── builder: cook deps (cached), then build eez-node ─────────────────
# Keep target/ in Docker layers, not a BuildKit cache mount. The cooked
# dependency artifacts then survive into the source build layer and can be
# exported/restored by the GitHub Actions cache. A target/ cache mount is
# useful on a persistent local builder, but GitHub-hosted runners start cold
# often enough that it makes the hot source layer recompile too much.
# Mount registry/git subdirs only (never all of $CARGO_HOME — that would hide
# cargo-chef in $CARGO_HOME/bin).
FROM chef AS builder
# `release` (workspace profile: cgu=16, stripped, thin LTO) is the
# fast-to-build default; BUILD_PROFILE=maxperf for production binaries.
ARG BUILD_PROFILE=release
COPY --from=planner /build/recipe.json recipe.json
# Slow, cache-friendly layer: only re-runs when the dep graph changes.
RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git,sharing=locked \
    cargo chef cook --profile "$BUILD_PROFILE" --recipe-path recipe.json \
        --package eez-node --package eez-sequencer --package eez-follower
# Workspace sources; only this layer rebuilds on first-party code changes.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=eez-node-target,target=/build/target,sharing=locked \
    cargo build --profile "$BUILD_PROFILE" -p eez-node -p eez-sequencer --bin eez-composer --bin eez-sequencer --example genesis_state_root --example genesis_block_hash \
    && cargo build --profile "$BUILD_PROFILE" -p eez-follower --bin eez-follower \
    && cp "target/$BUILD_PROFILE/eez-composer" /build/eez-composer \
    && cp "target/$BUILD_PROFILE/eez-sequencer" /build/eez-sequencer \
    && cp "target/$BUILD_PROFILE/eez-follower" /build/eez-follower \
    && cp "target/$BUILD_PROFILE/examples/genesis_state_root" /build/genesis_state_root \
    && cp "target/$BUILD_PROFILE/examples/genesis_block_hash" /build/genesis_block_hash

# Each prover keeps its own workspace and lockfile. The helper redirects all
# eez-rollup0 crates, including stateful's follower and EVM, to this checkout.
FROM chef AS prover-base
ARG BUILD_PROFILE=release
COPY Cargo.toml ./
COPY crates ./crates
COPY scripts/provers-cargo.sh ./scripts/provers-cargo.sh

FROM prover-base AS stateless-builder
COPY provers/stateless-ecdsa ./provers/stateless-ecdsa
RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=eez-prover-target,target=/build/target,sharing=locked \
    bash scripts/provers-cargo.sh build --profile "$BUILD_PROFILE" --target-dir target \
        -p eez-prover-stateless --bin eez-proof-signer \
    && cp "target/$BUILD_PROFILE/eez-proof-signer" /build/eez-proof-signer

FROM prover-base AS stateful-builder
COPY provers/stateful-ecdsa ./provers/stateful-ecdsa
RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=eez-stateful-target,target=/build/target,sharing=locked \
    bash scripts/provers-cargo.sh --stateful build --profile "$BUILD_PROFILE" --target-dir target \
        -p eez-prover-stateful --bin eez-prover-stateful \
    && cp "target/$BUILD_PROFILE/eez-prover-stateful" /build/eez-prover-stateful

FROM debian:bookworm-slim AS proof-signer
RUN apt-get update && apt-get install -y --no-install-recommends netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*
COPY --from=stateless-builder --chmod=0555 /build/eez-proof-signer /usr/local/bin/eez-proof-signer
WORKDIR /app
USER 65532:65532
EXPOSE 50061/tcp
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/eez-proof-signer"]

# Stateful prover owns its default evm2 follower, database and gRPC server.
FROM debian:bookworm-slim AS stateful-prover
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
# Its follower allocates with mimalloc, as the nodes do (see node-base).
ENV MIMALLOC_ALLOW_THP=0
COPY --from=stateful-builder --chmod=0555 /build/eez-prover-stateful /usr/local/bin/eez-prover-stateful
WORKDIR /app
EXPOSE 50061/tcp
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/eez-prover-stateful"]
CMD ["--help"]

# ── node-base: what every node image starts from ────────────────
FROM debian:bookworm-slim AS node-base
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*
# mimalloc, the nodes' allocator, would mark its reservations for transparent
# huge pages, which makes each reth engine about 2 GB larger.
ENV MIMALLOC_ALLOW_THP=0

# ── one image per role: `--target sequencer`, `composer` or `follower` ──
FROM node-base AS sequencer
COPY --from=builder /build/eez-sequencer /usr/local/bin/eez-sequencer
ENTRYPOINT ["eez-sequencer"]
CMD ["--help"]

FROM node-base AS composer
COPY --from=builder /build/eez-composer /usr/local/bin/eez-composer
ENTRYPOINT ["eez-composer"]
CMD ["--help"]

FROM node-base AS follower
COPY --from=builder /build/eez-follower /usr/local/bin/eez-follower
ENTRYPOINT ["eez-follower"]
CMD ["--help"]

# ── runtime (the default target): every node binary and the genesis tools ──
FROM node-base AS runtime
COPY --from=builder /build/eez-composer /usr/local/bin/eez-composer
COPY --from=builder /build/eez-sequencer /usr/local/bin/eez-sequencer
COPY --from=builder /build/eez-follower /usr/local/bin/eez-follower
COPY --from=builder /build/genesis_state_root /usr/local/bin/eez-genesis-state-root
COPY --from=builder /build/genesis_block_hash /usr/local/bin/eez-genesis-block-hash
# Deployment generates the L2 genesis with its own system address. It must be
# mounted explicitly; the image must never ship a privileged test identity.
ENTRYPOINT ["eez-composer"]
CMD ["--help"]
