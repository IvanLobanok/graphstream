FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go/go.mod go/go.sum ./
RUN go mod download
COPY go/ ./
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /graphstream ./cmd/graphstream
FROM scratch
COPY --from=builder /graphstream /graphstream
ENTRYPOINT ["/graphstream"]
