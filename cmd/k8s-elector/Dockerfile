FROM golang:1.27 AS builder
WORKDIR /work

COPY ./go.mod ./go.sum ./
RUN go mod download && go mod verify
COPY ./ ./
RUN CGO_ENABLED=0 go build -ldflags "-s -w" -o k8s-elector ./cmd/k8s-elector

# ---------------------------------
FROM gcr.io/distroless/static-debian13

COPY --from=builder /work/k8s-elector /usr/local/bin/

CMD ["k8s-elector"]
