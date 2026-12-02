# Build stage. aws-lc (TLS for the S3 client and the wire server) needs cmake
# and a C toolchain.
FROM rust:1-bookworm AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake clang \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests
RUN cargo build --release --locked --bin siltdb

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /var/lib/siltdb siltdb
COPY --from=build /src/target/release/siltdb /usr/local/bin/siltdb
USER siltdb
WORKDIR /var/lib/siltdb
EXPOSE 5432
ENTRYPOINT ["siltdb"]
# Inside a container the server has to accept connections from outside it.
CMD ["serve", "--host", "0.0.0.0"]
