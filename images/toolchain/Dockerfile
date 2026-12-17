#
# Reference extraction toolchain for cafi-server processors
# (config/processors.toml). cafi-server is a base image: this is what a
# deployment adds to it. Not published; instances extend it with their own
# file, which may start from this one.
#
#   docker build -t cafi-server --target cafi-server .
#   docker build -t cafi-server-toolchain -f images/toolchain/Dockerfile .
#
# Used by the CI and `mise run test-toolchain` to run the extraction tests
# against the real tools.
ARG BASE_IMAGE=cafi-server
ARG GO_VERSION=1.25
# pdf2md is pinned: it is the full-text PDF extractor of the default config.
ARG PDF2MD_REF=7b9ecf3

FROM golang:${GO_VERSION}-bookworm AS pdf2md
ARG PDF2MD_REF
RUN git clone https://github.com/VincentChalnot/pdf2md /src \
    && cd /src && git checkout "${PDF2MD_REF}" \
    && CGO_ENABLED=0 go build -trimpath -o /out/pdf2md ./cmd/pdf2md

FROM ${BASE_IMAGE}
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        poppler-utils tesseract-ocr tesseract-ocr-eng tesseract-ocr-fra ocrmypdf \
        libimage-exiftool-perl ffmpeg python3-pip \
    && pip install --no-cache-dir --break-system-packages magika \
    && rm -rf /var/lib/apt/lists/*
COPY --from=pdf2md /out/pdf2md /usr/local/bin/pdf2md
# The base image already runs as the numeric unprivileged user (see
# docs/processors.md): go back to it instead of creating a second account.
USER 10001:10001
