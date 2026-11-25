#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/.."
tools_dir=$(mktemp -d)
trap 'rm -rf "$tools_dir"' EXIT
GOBIN="$tools_dir" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
mkdir -p gen
protoc --proto_path=schemas \
  --plugin="protoc-gen-go=$tools_dir/protoc-gen-go" \
  --go_out=gen --go_opt=paths=source_relative \
  movie/v1/movie_event.proto
