FROM rust:1.100.1-alpine AS build
RUN apk add --no-cache cmake g++ make jq pkgconf openssl-dev openssl-libs-static ca-certificates
WORKDIR /src
COPY Cargo.toml Cargo.lock LICENSE notices.sh ./
COPY scenarios/ scenarios/
COPY src/ src/
COPY tests/ tests/
ARG TARGETARCH
ENV OPENSSL_DIR=/usr OPENSSL_STATIC=1
RUN --mount=type=cache,id=datagen-registry-${TARGETARCH},target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=datagen-build-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --release --locked && cargo build --release --locked \
    && cp target/release/kafka-data-generator /datagen && sh notices.sh

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/conduktor/kafka-data-generator" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.title="Kafka Data Generator"
COPY --from=build /etc/ssl/cert.pem /etc/ssl/cert.pem
ENV SSL_CERT_FILE=/etc/ssl/cert.pem
COPY --from=build /licenses /licenses
COPY --from=build /datagen /datagen
USER 65532:65532
ENTRYPOINT ["/datagen"]
