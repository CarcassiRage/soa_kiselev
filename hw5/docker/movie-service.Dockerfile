FROM golang:1.25.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY schemas/ ./schemas/
COPY gen/ ./gen/
COPY cmd/movie-service/ ./cmd/movie-service/
RUN CGO_ENABLED=0 go build -trimpath -o /movie-service ./cmd/movie-service

FROM alpine:3.22
COPY --from=build /movie-service /movie-service
USER 65532:65532
ENTRYPOINT ["/movie-service"]
