FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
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

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=binaries / /usr/local/bin/
ENTRYPOINT ["clearinghouse"]
