.PHONY: check build up smoke live verify bench down

MODE ?= streaming
BIG_ROWS ?= 1000000
ROUNDS ?= 12

# Needs no database.
check:
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked --workspace
	sh scripts/check-deps.sh

build:
	cargo build --locked --workspace --bins

up:
	docker compose up -d --wait

# MODE=streaming (default) or MODE=polling, e.g. `make smoke MODE=polling`.
# The two scripts below write to the lab database; stop any running cdc and producer first.
smoke: build up
	MODE=$(MODE) sh scripts/smoke.sh

live: build up
	MODE=$(MODE) sh scripts/live-test.sh

# Completion conditions 2-9 of notes/v0.2-spec.md, in a throw-away container on port 55433.
# The lab database is not used. BIG_ROWS and ROUNDS shorten or lengthen the run.
verify: build
	BIG_ROWS=$(BIG_ROWS) ROUNDS=$(ROUNDS) sh scripts/verify.sh

# Polling against streaming with release binaries, in a throw-away container on port 55434.
# Results of the last recorded run: notes/measurement.md.
bench:
	cargo build --release --locked --workspace --bins
	sh scripts/bench.sh

down:
	docker compose stop
