FROM golang:1.26.5-bookworm AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/warrenmq ./cmd/mqserver && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/warrenmq-cli ./cmd/mqcli

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/warrenmq /usr/local/bin/warrenmq
COPY --from=builder /out/warrenmq-cli    /usr/local/bin/warrenmq-cli
COPY configs/mqserver.yaml /etc/warrenmq/mqserver.yaml
EXPOSE 5672 15672
VOLUME ["/var/lib/warrenmq"]
ENTRYPOINT ["/usr/local/bin/warrenmq", "-config", "/etc/warrenmq/mqserver.yaml"]
