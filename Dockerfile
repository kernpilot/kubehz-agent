# syntax=docker/dockerfile:1

# ── Build stage ──────────────────────────────────────────────────────────────
# Pinned by digest (supply chain): golang:1.27.5-bookworm, verified against
# Docker Hub on 2026-12-11. Update the tag AND the digest together. This stage
# builds the shipped binary with the newest 1.27 patch. go.mod's `toolchain`
# and the workflows' GO_VERSION name the same patch (k8s.io/client-go 0.38
# needs go 1.27, and golangci-lint v2.15.0 is built with go 1.27). When an
# advisory names a Go release, move the three together to the fixed patch
# (go1.27.5 fixes GO-2026-7038, GO-2026-7049, GO-2026-7051 and GO-2026-7052).
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build

WORKDIR /src

# Cache modules separately from source for faster rebuilds.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

COPY . .

# Version is stamped into the binary (agent.version / User-Agent).
ARG VERSION=dev
# buildx populates these; default to the build host otherwise.
ARG TARGETOS=linux
ARG TARGETARCH=amd64

# CGO off + trimpath + stripped => a fully static, reproducible binary that runs
# on a distroless/static base with no libc.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath \
      -ldflags="-s -w -X github.com/kernpilot/kubehz-agent/internal/buildinfo.Version=${VERSION}" \
      -o /out/kubehz-agent ./cmd/kubehz-agent

# ── Runtime stage ────────────────────────────────────────────────────────────
# distroless static (no shell, no package manager, minimal CVE surface), running
# as the built-in nonroot user. Pinned by digest (gcr.io, verified 2026-07-05).
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

# OCI metadata (spec §1.5: public, auditable image).
LABEL org.opencontainers.image.title="kubehz-agent" \
      org.opencontainers.image.description="Informer-based live-view agent for the kubehz managed tier (outbound-only)." \
      org.opencontainers.image.source="https://github.com/kernpilot/kubehz-agent" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.vendor="kernpilot"

COPY --from=build /out/kubehz-agent /usr/local/bin/kubehz-agent

# 65532 = distroless nonroot uid. Redundant with the base's default, but explicit.
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/kubehz-agent"]
