FROM golang:1.27.1-alpine AS build

ARG BINARY=broker
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# The cache mount lets successive binaries' builds share compiled packages.
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${BINARY}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
# Numeric: runAsNonRoot can't verify a user name. 65532 is distroless nonroot.
USER 65532:65532
ENTRYPOINT ["/app"]
