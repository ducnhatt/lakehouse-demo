FROM golang:1.24.9-bookworm AS build

WORKDIR /src
RUN git clone --depth 1 \
    --branch RELEASE.2025-08-13T08-35-41Z \
    https://github.com/minio/mc.git .

RUN CGO_ENABLED=0 go build -trimpath -o /out/mc .

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/mc /usr/local/bin/mc

ENTRYPOINT ["mc"]