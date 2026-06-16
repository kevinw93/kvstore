#!/bin/sh
# Starts a 5-node cluster on localhost. Ctrl-C stops all of them.
set -e
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/...

NODES=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004,127.0.0.1:7005
for port in 7001 7002 7003 7004 7005; do
	./bin/kvserver -addr 127.0.0.1:$port -nodes $NODES &
done
trap 'kill $(jobs -p)' INT TERM
echo "try: ./bin/kvcli -nodes $NODES put greeting hello"
wait
