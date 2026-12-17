.PHONY: check build up smoke live down

MODE ?= polling

# Needs no database.
check:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo test --locked

build:
	cargo build --locked --bins

up:
	docker compose up -d --wait

# MODE=polling (default) or MODE=streaming, e.g. `make smoke MODE=streaming`.
# The two scripts below write to the lab database; stop any running consumer and producer first.
smoke: build up
	MODE=$(MODE) sh smoke.sh

live: build up
	MODE=$(MODE) sh live-test.sh

down:
	docker compose stop
