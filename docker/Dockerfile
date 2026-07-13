FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/streamborg ./cmd/streamborg

FROM ubuntu:24.04

RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      borgbackup \
      mariadb-backup \
      mariadb-client \
      fuse3 \
    && rm -rf /var/lib/apt/lists/*

# Official juicefs install script; installs to /usr/local/bin/juicefs.
RUN curl -sSL https://d.juicefs.com/install | sh -

COPY --from=build /out/streamborg /usr/local/bin/streamborg

ENTRYPOINT ["streamborg"]
CMD ["run"]
