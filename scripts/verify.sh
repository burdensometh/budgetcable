#!/bin/sh
set -eu
export CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT HUP INT TERM
go version
go test -count=1 ./...
go build -trimpath -o "$tmp/budgetcable" ./cmd/budgetcable
python3 -B scripts/smoke.py --binary "$tmp/budgetcable"
python3 -B scripts/handoff_check.py --binary "$tmp/budgetcable"
