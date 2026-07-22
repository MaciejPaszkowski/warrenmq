FROM golang:1.25-bookworm AS builder
ARG GO_BUILD_TAGS
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -tags="${GO_BUILD_TAGS}" -trimpath -ldflags="-s -w" -o /out/warrenmq ./cmd/mqserver && \
    CGO_ENABLED=0 GOOS=linux go build -tags="${GO_BUILD_TAGS}" -trimpath -ldflags="-s -w" -o /out/warrenmq-cli ./cmd/mqcli && \
    CGO_ENABLED=0 GOOS=linux go build -tags="${GO_BUILD_TAGS}" -trimpath -ldflags="-s -w" -o /out/warrenmq-tool ./cmd/mqtool && \
    mkdir -p /out/data

FROM debian:bookworm-slim AS qualification
RUN groupadd --gid 65532 nonroot && useradd --uid 65532 --gid nonroot --no-create-home nonroot \
    && mkdir -p /var/lib/warrenmq/data /qualification \
    && chown -R 65532:65532 /var/lib/warrenmq /qualification
COPY --from=builder /out/warrenmq /usr/local/bin/warrenmq
COPY --from=builder /out/warrenmq-cli /usr/local/bin/warrenmq-cli
COPY --from=builder /out/warrenmq-tool /usr/local/bin/warrenmq-tool
COPY configs/mqserver.docker.yaml /etc/warrenmq/mqserver.yaml
USER 65532:65532
EXPOSE 5672 15672
ENTRYPOINT ["/usr/local/bin/warrenmq", "-config", "/etc/warrenmq/mqserver.yaml"]

FROM gcr.io/distroless/static-debian12:nonroot AS production
COPY --from=builder /out/warrenmq /usr/local/bin/warrenmq
COPY --from=builder /out/warrenmq-cli    /usr/local/bin/warrenmq-cli
COPY --from=builder /out/warrenmq-tool   /usr/local/bin/warrenmq-tool
COPY configs/mqserver.docker.yaml /etc/warrenmq/mqserver.yaml
COPY --from=builder --chown=65532:65532 /out/data /var/lib/warrenmq/data
EXPOSE 5672 15672
VOLUME ["/var/lib/warrenmq"]
ENTRYPOINT ["/usr/local/bin/warrenmq", "-config", "/etc/warrenmq/mqserver.yaml"]
