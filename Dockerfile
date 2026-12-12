FROM docker.io/library/rust:1.100-alpine@sha256:5c7584b1eeb97b488e5124358520a0d1b00925a0a54c53b00d1175b1947430ef AS build
RUN apk add --no-cache build-base ca-certificates cmake git perl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
RUN cargo build --locked --release --bin feno-mcp-github && \
    install -m 0755 target/release/feno-mcp-github /server && strip /server

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/fenocroft/feno-mcp-github"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /server /server
USER 65532:65532
ENTRYPOINT ["/server"]
