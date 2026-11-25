FROM golang:1.25.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/aggregation-service/ ./cmd/aggregation-service/
RUN CGO_ENABLED=0 go build -trimpath -o /aggregation-service ./cmd/aggregation-service

FROM alpine:3.22
COPY --from=build /aggregation-service /aggregation-service
USER 65532:65532
ENTRYPOINT ["/aggregation-service"]
