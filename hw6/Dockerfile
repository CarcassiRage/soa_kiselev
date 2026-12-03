FROM golang:1.25.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -o /warehouse ./cmd/warehouse

FROM alpine:3.22
WORKDIR /app
COPY --from=build /warehouse /app/warehouse
COPY schemas ./schemas
USER 65532:65532
ENTRYPOINT ["/app/warehouse"]
