FROM golang:1.25.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY tests/integration/ ./tests/integration/
RUN CGO_ENABLED=0 go test -c -tags=integration -o /pipeline.test ./tests/integration

FROM alpine:3.22
COPY --from=build /pipeline.test /pipeline.test
USER 65532:65532
ENTRYPOINT ["/pipeline.test", "-test.v", "-test.timeout=5m"]
