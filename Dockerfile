# syntax=docker/dockerfile:1
#
# Multi-target image definition. Build one target at a time:
#
#   docker build --target cafi-server -t cafi-server .   # server (default target)
#   docker build --target cafi-client -t cafi-client .   # client
#   docker build --target cafi-oidc-fake -t cafi-oidc-fake .   # DEMO/TEST ONLY: fake OIDC provider
#
# The server and client images are published to GHCR on a version tag (see
# .github/workflows/release-images.yml), for linux/amd64. cafi-oidc-fake is not
# published and is never part of a deployment: see its stage below.
#
# cafi-server is a base image: deployments extend it (FROM cafi-server) with
# the extraction toolchain they need (poppler, tesseract, ffmpeg, ...);
# images/toolchain/Dockerfile is the reference for it.
ARG GO_VERSION=1.25
# Reported by /api/v1/session; the release workflow passes the tag.
ARG VERSION=dev

FROM golang:${GO_VERSION}-bookworm AS build-base
WORKDIR /app
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .

# The server is pure Go.
FROM build-base AS build-server
ARG VERSION
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags "-X github.com/VincentChalnot/cafi/internal/httpapi.Version=${VERSION}" -o /out/cafi-server ./cmd/cafi-server/

# The client links go-sqlite3 (its scan state), which needs CGO and glibc: the
# runtime image must be Debian-based, not scratch/alpine.
FROM build-base AS build-client
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -o /out/cafi-client ./cmd/cafi-client/

FROM debian:bookworm-slim AS runtime-base
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Client. The scan state (SQLite) and the server connection live in
# /var/lib/cafi: mount a volume there. Mount the scanned tree read-only, at
# the path the source was registered with (the state is keyed by source code
# and relative path, so only `source update-path` is needed if it moves).
# CAFI_IGNORE_FILE points at an optional gitignore-style blocklist.
FROM runtime-base AS cafi-client
LABEL org.opencontainers.image.source="https://github.com/VincentChalnot/cafi" \
      org.opencontainers.image.title="cafi-client" \
      org.opencontainers.image.description="Cafi scan client"
COPY --from=build-client /out/cafi-client /usr/local/bin/cafi-client
ENV CAFI_DB_URL=/var/lib/cafi/cafi.db \
    CAFI_IGNORE_FILE=/etc/cafi/ignore.txt
WORKDIR /var/lib/cafi
VOLUME /var/lib/cafi
ENTRYPOINT ["cafi-client"]

# Fake OpenID Connect provider (cmd/cafi-oidc-fake) for demos and manual testing of
# single sign-on. DEMO AND TESTING ONLY: it signs in anyone without a password. It is
# not published, not in compose.yaml, and has no default account, secret or redirect:
# it refuses to start without them. Keep this stage above cafi-server, which must stay
# the last stage (the default target).
FROM build-base AS build-oidc-fake
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/cafi-oidc-fake ./cmd/cafi-oidc-fake/

FROM runtime-base AS cafi-oidc-fake
LABEL org.opencontainers.image.source="https://github.com/VincentChalnot/cafi" \
      org.opencontainers.image.title="cafi-oidc-fake" \
      org.opencontainers.image.description="Fake OIDC provider for demos and tests. NOT for production."
COPY --from=build-oidc-fake /out/cafi-oidc-fake /usr/local/bin/cafi-oidc-fake
USER 10001:10001
EXPOSE 9000
ENTRYPOINT ["cafi-oidc-fake"]
CMD ["-listen", "0.0.0.0:9000"]

# Server (last stage: the default target of a plain `docker build .`).
FROM runtime-base AS cafi-server
LABEL org.opencontainers.image.source="https://github.com/VincentChalnot/cafi" \
      org.opencontainers.image.title="cafi-server" \
      org.opencontainers.image.description="Cafi indexing server (base image)"
COPY --from=build-server /out/cafi-server /usr/local/bin/cafi-server
# The reference processors configuration: copy it, adapt it, and point
# CAFI_PROCESSORS_FILE at it. Content indexation stays off while that variable is
# unset. The tools it names come from the deployment image (images/toolchain).
COPY config/processors.toml /usr/share/cafi/processors.toml
# Numeric identity leaves downstream toolchain images free to create a named
# account. Mounted writable directories must provide the same permissions.
RUN install -d -o 10001 -g 10001 -m 0700 /var/lib/cafi /home/cafi
ENV HOME=/home/cafi
USER 10001:10001
EXPOSE 50051 8080
ENTRYPOINT ["cafi-server"]
CMD ["serve"]
