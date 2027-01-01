# The threefs program with mounts. Build from the root of the repository:
# docker build -f deploy/container/Dockerfile -t threefs .
FROM rust:1.100.1-slim-bookworm AS build
WORKDIR /source
COPY . .
RUN cargo build --release --locked -p threefs-cli --features fuse -p threefs-deploy
# Copied below to give new volumes the right owner.
RUN install -d -o 65532 -g 65532 /data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /source/target/release/threefs /source/target/release/threefs-deploy /usr/local/bin/
COPY --from=build --chown=65532:65532 /data /data
ENTRYPOINT ["/usr/local/bin/threefs"]
CMD ["--help"]
