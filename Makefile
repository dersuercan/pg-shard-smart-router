.PHONY: build run test test-integration up down clean

BINARY := bin/pg-shard-router

build:
	go build -o $(BINARY) ./cmd/router

run: build
	./$(BINARY) -config configs/config.yaml

test:
	go test -race -v ./internal/...

test-integration:
	go test -tags=integration -race -v ./tests/...

up:
	docker compose -f deploy/docker-compose.yml up -d --wait

down:
	docker compose -f deploy/docker-compose.yml down -v

clean:
	rm -rf bin/
