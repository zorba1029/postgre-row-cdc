#!/bin/sh
# Condition 9 of notes/v1.0-spec.md: the code blocks of notes/quickstart.md, run from the first
# to the last as they stand there, on servers that hold nothing of this project. Only the
# addresses and the kind of build are replaced. ```sh blocks run in one shell; ```sql NAME blocks
# go to the source, to the sink, or to the database of the events.
# Ports 55675 (source), 55676 (sink), 55677-55679 (broker). ~1 min.
set -eu
C=pg-row-cdc-quickstart
S=$C-sink
K=$C-broker
KAFKA_PORT=55677
IMAGE=postgres:${PG_VERSION:-17}-alpine
. scripts/broker.sh
work=$(mktemp -d)
doc=$PWD/notes/quickstart.md
root=$PWD
fail() {
  echo "FAIL  $*"
  rm -rf target/quickstart-logs
  cp -R "$work" target/quickstart-logs && echo "logs kept in target/quickstart-logs"
  exit 1
}
cleanup() {
  [ ! -f "$work/cdc.pid" ] || kill -9 "$(cat "$work/cdc.pid")" 2>/dev/null || :
  docker rm -f "$C" "$S" >/dev/null 2>&1 || :
  broker_stop
  rm -rf "$work"
}
trap cleanup EXIT
cargo build --locked --workspace --bins
docker rm -f "$C" "$S" >/dev/null 2>&1 || :
docker run -d --name "$C" -p 127.0.0.1:55675:5432 -e POSTGRES_PASSWORD=admin -e POSTGRES_DB=shop "$IMAGE" postgres -c wal_level=logical >/dev/null
docker run -d --name "$S" -p 127.0.0.1:55676:5432 -e POSTGRES_PASSWORD=admin "$IMAGE" >/dev/null
broker_start || fail "the broker did not start"
sql() { docker exec -i "$1" psql -XAt -v ON_ERROR_STOP=1 -U postgres -d "$2"; }
for one in "$C shop" "$S postgres"; do
  ready=0
  for _ in $(seq 1 60); do
    # Twice: the image restarts the server once.
    # shellcheck disable=SC2086
    if echo "SELECT 1" | sql $one >/dev/null 2>&1; then ready=$((ready + 1)); else ready=0; fi
    [ "$ready" = 3 ] && break
    sleep 1
  done
  [ "$ready" = 3 ] || fail "$one did not start"
done
# What the reader has: an application with its tables and rows, which goes on writing.
sql "$C" shop >/dev/null <<'EOF'
CREATE TABLE orders(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, customer text NOT NULL, cents bigint);
CREATE TABLE order_items(order_id bigint, line int, sku text, PRIMARY KEY (order_id, line));
INSERT INTO orders(customer, cents) SELECT 'c' || n, n FROM generate_series(1, 1000) n;
INSERT INTO order_items SELECT n, 1, 'sku' FROM generate_series(1, 1000) n;
EOF
(
  n=0
  while [ -d "$work" ] && [ "$n" -lt 600 ]; do
    n=$((n + 1))
    echo "INSERT INTO orders(customer, cents) VALUES ('live', $n); UPDATE orders SET cents = -$n WHERE id = $n; DELETE FROM order_items WHERE order_id = $n;"
    sleep 0.2
  done | sql "$C" shop >"$work/app" 2>&1
) &

# The blocks, one file each: NN.sh, NN.source.sql, ...
sed -e 's/source\.example:5432/127.0.0.1:55675/g' -e 's/sink\.example:5432/127.0.0.1:55676/g' \
  -e "s/kafka\.example:9092/$KAFKA_BROKERS/g" -e 's/cargo build --release/cargo build/' \
  -e 's/target\/release/target\/debug/g' "$doc" |
  awk -v dir="$work" '
    /^```$/ && file { close(file); file = ""; next }
    /^```(sh|sql)/ { n++; file = sprintf("%s/%02d.%s%s", dir, n, $2 ? $2 "." : "", substr($1, 4)); next }
    file { print > file }'
ln -s "$root/target" "$work/target"
ln -s "$root/Cargo.toml" "$root/Cargo.lock" "$root/crates" "$root/apps" "$work/"
blocks=0
cd "$work"
: >env.sh
for file in [0-9][0-9].*; do
  case $file in
  *.source.sql) sql "$C" shop <"$file" >"$file.out" 2>&1 || fail "$file: $(tail -n 3 "$file.out")" ;;
  *.sink.sql) sql "$S" postgres <"$file" >"$file.out" 2>&1 || fail "$file: $(tail -n 3 "$file.out")" ;;
  *.events.sql) sql "$S" shop_events <"$file" >"$file.out" 2>&1 || fail "$file: $(tail -n 3 "$file.out")" ;;
  *) sh -e "$file" >"$file.out" 2>&1 </dev/null || fail "$file: $(tail -n 5 "$file.out" | cut -c1-400)" ;;
  esac
  blocks=$((blocks + 1))
  # `TERM` ends the pipeline; the slot is free when it has.
  case $(cat "$file") in *"kill -TERM"*)
    for _ in $(seq 1 30); do kill -0 "$(cat cdc.pid)" 2>/dev/null || break; sleep 1; done ;;
  esac
done
cat ./*.out >all
grep -q "attention no pipeline has started on this sink" all || fail "status before the first start does not say what the document says"
[ "$(grep -c "^attention" all)" = 1 ] || fail "more attention than the document says: $(grep "^attention" all)"
grep -q "^streaming$" all || fail "/health did not say streaming"
state=$(grep "^state " all) || fail "no comparison"
case "$state " in *" missing=0 extra=0 different=0 "*) ;; *) fail "$state" ;; esac
grep -q "^orders|READ|" all || fail "no rows of the snapshot among the events"
grep -q "^orders|UPDATE|" all || fail "no changes among the events"
grep -q "shop.checkpoint" all || fail "nothing in Kafka"
if grep -q "change-me" all cdc.log; then fail "a password is in the output"; fi
if grep -q restarting cdc.log; then fail "the pipeline restarted: $(grep -m1 restarting cdc.log)"; fi
[ "$(echo "SELECT count(*) FROM pg_replication_slots" | sql "$C" shop)" = 0 ] || fail "a slot is left"
echo "PASS  quickstart: $blocks blocks of notes/quickstart.md in order; $state"
echo "ALL PASS"
