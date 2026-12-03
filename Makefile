.PHONY: build test test-short lincheck bench proto cluster

build:
	go build -o bin/ ./cmd/...

test:
	go test -race ./...

test-short:
	go test -short ./...

# Linearizability check over many randomized fault-injected histories.
lincheck:
	go test ./kv/ -run TestLinearizability -histories=50 -chaos=5s -v -timeout 60m

bench: build
	./bin/kvbench -duration 10s -clients 64 -failovers 5

proto:
	protoc -I api --go_out=. --go_opt=module=github.com/Raybeta1/raft-kv-store \
		--go-grpc_out=. --go-grpc_opt=module=github.com/Raybeta1/raft-kv-store api/raftkv/v1/raftkv.proto

cluster:
	docker compose up -d --build
