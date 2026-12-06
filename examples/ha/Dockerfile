# Build from the repository root so the example worker uses its local modules.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go -C services build -trimpath -o /out/rankquery ./cmd/rankquery && \
    CGO_ENABLED=0 go -C services build -trimpath -o /out/rankownership ./cmd/rankownership && \
    CGO_ENABLED=0 go -C services build -trimpath -o /out/rankcut ./cmd/rankcut && \
    CGO_ENABLED=0 go -C examples/flowrank build -trimpath -o /out/flowrank ./cmd/flowrank

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/ /
USER 65532:65532
ENTRYPOINT ["/rankquery"]
