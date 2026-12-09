# Same Go base image as the Platform Mesh operators.
FROM --platform=$BUILDPLATFORM golang:1.26.7@sha256:dc2521c2a906db43073b8b4d99f491b6341cf15610b6ebbab187c45153f9959e AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -ldflags '-w -s' -o /out/eventing .

# The sample provider, for the guide and the e2e tests: docker build --target
# sample-provider. Its own image, so the eventing image ships no test code.
FROM builder AS sample-builder
RUN --mount=type=cache,target=/go/pkg/mod     --mount=type=cache,target=/root/.cache/go-build     CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH}     go build -ldflags '-w -s' -o /out/sample-provider ./test/sample-provider

FROM scratch AS sample-provider
COPY --from=sample-builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=sample-builder /out/sample-provider /sample-provider
USER 1001:1001
ENTRYPOINT ["/sample-provider"]

# The default target, last: eventing.
FROM scratch AS eventing
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /out/eventing /eventing
USER 1001:1001
ENTRYPOINT ["/eventing"]
