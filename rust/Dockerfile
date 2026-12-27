FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS builder
WORKDIR /build
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --home-dir /opt/pmcopy --shell /usr/sbin/nologin pmcopy \
    && install -d -o pmcopy -g pmcopy /opt/pmcopy /opt/pmcopy/data
WORKDIR /opt/pmcopy
COPY --from=builder /build/target/release/pmcopy /usr/local/bin/pmcopy
COPY config ./config
COPY migrations ./migrations
USER pmcopy
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s CMD ["pmcopy", "health-check"]
CMD ["pmcopy", "run"]
