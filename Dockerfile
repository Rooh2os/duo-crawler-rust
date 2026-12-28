# --- build stage ---
FROM rust:1.88-slim-bookworm AS builder
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config ca-certificates && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml ./
# build deps cache layer
RUN mkdir src && echo "fn main(){}" > src/main.rs && cargo build --release || true
COPY src ./src
COPY static ./static
RUN touch src/main.rs && cargo build --release

# --- runtime stage ---
FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tini && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/duo-crawler /usr/local/bin/duo-crawler
COPY static ./static
ENV DUO_HOST=0.0.0.0
ENV DUO_PORT=8000
ENV DUO_DATA_DIR=/data
EXPOSE 8000
VOLUME ["/data"]
ENTRYPOINT ["/usr/bin/tini","--"]
CMD ["/usr/local/bin/duo-crawler"]
