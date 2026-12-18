.PHONY: check build up smoke live verify down

MODE ?= streaming

# Needs no database.
check:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo test --locked

build:
	cargo build --locked --bins

up:
	docker compose up -d --wait

# MODE=streaming (default) or MODE=polling, e.g. `make smoke MODE=polling`.
# The two scripts below write to the lab database; stop any running consumer and producer first.
smoke: build up
	MODE=$(MODE) sh smoke.sh

live: build up
	MODE=$(MODE) sh live-test.sh

# Completion conditions 2-9 of notes/v0.2-spec.md, in a throw-away container on port 55433.
# The lab database is not used. BIG_ROWS and ROUNDS shorten or lengthen the run.
verify: build
	sh verify.sh

down:
	docker compose stop
