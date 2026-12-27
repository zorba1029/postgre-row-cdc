-- The tables, and the rows the snapshot reads.
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE DOMAIN cents AS bigint CHECK (VALUE >= 0);
CREATE TYPE pair AS (a int, b text);
CREATE TABLE types (
  id bigint PRIMARY KEY, b bool, i2 int2, i4 int4, i8 int8, f4 float4, f8 float8,
  n numeric, n2 numeric(12,2), mo money, t text, vc varchar(10), c char(3), u uuid,
  d date, tm time, tm3 time(3), tz3 timetz, ts timestamp, ts0 timestamp(0), ts3 timestamp(3),
  tz timestamptz, tz0 timestamptz(0), iv interval, by bytea, j json, jb jsonb, x xml,
  b1 bit(1), b8 bit(12), vb varbit(12), ia int4[], ta text[], na numeric(6,2)[], tsa timestamp[],
  ma int4[], m mood, dom cents, ip inet, ci cidr, mac macaddr, o oid, p point, r int4range,
  tr tstzrange, v tsvector, comp pair);
CREATE TABLE by_default (id int, line int, a text, big text, PRIMARY KEY (id, line));
CREATE TABLE by_full (id int PRIMARY KEY, a text, big text);
CREATE TABLE by_index (code text NOT NULL, a text);
CREATE TABLE by_nothing (id int PRIMARY KEY, a text);
CREATE TABLE no_key (id int, a text);
CREATE TABLE no_key_full (id int, a text);
ALTER TABLE by_default ALTER big SET STORAGE EXTERNAL;
ALTER TABLE by_full ALTER big SET STORAGE EXTERNAL;
ALTER TABLE by_full REPLICA IDENTITY FULL;
ALTER TABLE no_key_full REPLICA IDENTITY FULL;
CREATE UNIQUE INDEX by_index_code ON by_index (code);
ALTER TABLE by_index REPLICA IDENTITY USING INDEX by_index_code;
ALTER TABLE by_nothing REPLICA IDENTITY NOTHING;
CREATE PUBLICATION v10 FOR ALL TABLES;
INSERT INTO by_default VALUES (1, 1, 'snapshot', 'short');
INSERT INTO by_full VALUES (1, 'snapshot', 'short');
INSERT INTO types (id, d, ts, tz, t) VALUES (1, '2026-12-27', '2026-12-27 10:11:12.123456', '2026-12-27 10:11:12.123456+09', 'snapshot');
