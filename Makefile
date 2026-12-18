-include .env
export

format:
	cargo fmt --all

lint: format
	cargo clippy --all --all-targets --all-features -- -D warnings -D dead_code

test:
	cargo test --all --all-features

dev:
	cargo build --all-features

collector:
	ID=collector1 HTTP_PORT=20000 cargo run -p collector -- start

admin-api:
	ID=adminapi1 HTTP_PORT=20001 cargo run -p admin-api -- start

rate-streamer:
	ID=ratestreamer1 HTTP_PORT=20002 cargo run -p rate-streamer -- start

json-writer:
	ID=jsonwriter1 HTTP_PORT=20003 cargo run -p json-writer -- start

# Run all four services together (needs Valkey at REDIS_URL). Ctrl-C stops them all.
run:
	$(MAKE) -j4 collector admin-api rate-streamer json-writer

prod:
	cargo build --release --all-features

# Images are defined in docker-bake.hcl and built from one Dockerfile
# (docker/Dockerfile) that compiles the workspace once per architecture.
# Multi-platform builds need a docker-container builder (`docker buildx create --use`).
docker-base:
	docker buildx bake base --load

docker-images:
	docker buildx bake

docker-collector:
	docker buildx bake collector

docker-json-writer:
	docker buildx bake json-writer

docker-admin-api:
	docker buildx bake admin-api

docker-rate-streamer:
	docker buildx bake rate-streamer

.PHONY: dev run collector admin-api rate-streamer json-writer prod format lint test \
        docker-base docker-images docker-collector docker-json-writer docker-admin-api docker-rate-streamer
