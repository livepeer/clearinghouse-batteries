FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
ENV CGO_ENABLED=1 GOTOOLCHAIN=local GOENV=off GOWORK=off GOFLAGS=-mod=readonly
WORKDIR /src
COPY go.mod go.sum ./
RUN sha256sum go.mod go.sum > /tmp/modules.sha256 && \
    test "$(go env GOVERSION)" = "go$(awk '$1 == "go" {print $2}' go.mod)" && \
    go mod download && go mod verify
COPY . .
ARG VERSION
ARG COMMIT=unknown
# Keep SQLite's CGO driver while avoiding shared libc/NSS and extension-loader dependencies.
RUN --mount=type=cache,target=/root/.cache/go-build \
    version="${VERSION:-v$(cat VERSION)-dev}" && \
    go build -trimpath -buildvcs=false -tags netgo,osusergo,sqlite_omit_load_extension \
    -ldflags "-s -w -buildid= -linkmode external -extldflags=-static -X github.com/livepeer/clearinghouse/internal/version.Version=${version} -X github.com/livepeer/clearinghouse/internal/version.Commit=${COMMIT}" \
    -o /out/clearinghouse ./cmd/clearinghouse && \
    sha256sum -c /tmp/modules.sha256

FROM scratch AS binaries
COPY --from=build /out/ /

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=binaries / /usr/local/bin/
ENTRYPOINT ["clearinghouse"]
