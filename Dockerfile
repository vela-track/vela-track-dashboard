FROM rust:1.100-slim-trixie AS builder
WORKDIR /app
COPY . /app
RUN cargo build --release

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --chown=nonroot:nonroot --from=builder /app/target/release/vela-track-dashboard /bin/vela-track-dashboard
ENTRYPOINT ["/bin/vela-track-dashboard"]
