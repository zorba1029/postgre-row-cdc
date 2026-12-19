.PHONY: check sim build up smoke live verify bench down

MODE ?= streaming
BIG_ROWS ?= 1000000
ROUNDS ?= 12
SEEDS ?= 5000
START ?= 1

# Needs no database.
check:
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked --workspace
	sh scripts/check-deps.sh

# Deterministic simulation: the real pipeline against the in-memory source and sink, with
# faults, crashes and stops drawn from each seed. Needs no database. `make check` runs 200
# seeds; this runs SEEDS of them from START. One failing seed, with its record:
#   SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture
sim:
	SIM_SEEDS=$(SEEDS) SIM_START=$(START) cargo test --release --locked -p cdc-testkit \
		--test simulation seeds_hold_the_invariants -- --nocapture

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
