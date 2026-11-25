FROM golang:1.25.4-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd/schema-init/ ./cmd/schema-init/
RUN CGO_ENABLED=0 go build -trimpath -o /schema-init ./cmd/schema-init

FROM scratch
COPY --from=build /schema-init /schema-init
USER 65532:65532
ENTRYPOINT ["/schema-init"]
