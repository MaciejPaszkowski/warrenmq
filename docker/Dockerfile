FROM golang:1.25-bookworm AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/warrenmq ./cmd/mqserver && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/warrenmq-cli ./cmd/mqcli && \
    mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/warrenmq /usr/local/bin/warrenmq
COPY --from=builder /out/warrenmq-cli    /usr/local/bin/warrenmq-cli
COPY configs/mqserver.docker.yaml /etc/warrenmq/mqserver.yaml
COPY --from=builder --chown=65532:65532 /out/data /var/lib/warrenmq/data
EXPOSE 5672 15672
VOLUME ["/var/lib/warrenmq/data"]
ENTRYPOINT ["/usr/local/bin/warrenmq", "-config", "/etc/warrenmq/mqserver.yaml"]
