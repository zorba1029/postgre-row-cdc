-- What experiments/v10-precheck/q1-debezium-records did not ask: more types, arrays of every
-- kind, and a TOAST value of several types that is not sent again.
CREATE DOMAIN word AS text;
CREATE TABLE more (
  id int PRIMARY KEY, b12 bit(12), vb1 varbit(1), vb20 varbit(20), bya bytea[], ba bool[], fa float8[],
  f4a float4[], da date[], tza timestamptz[], tz0a timestamptz(0)[], ts3a timestamp(3)[], tma time[],
  ttza timetz[], iva interval[], ma mood[], ja jsonb[], ua uuid[], dom_a cents[], w word, wa word[],
  ttz0 timetz(0), ttz3 timetz(3), tz3 timestamptz(3), tz6 timestamptz(6), ts1 timestamp(1), tm0 time(0),
  tm6 time(6), nm name, iv interval, iv0 interval(0), lb int4[], pa point[], bx box, mac8 macaddr8,
  at pg_lsn, nr numrange, mr int4multirange, n5 numeric(5,0), na numeric[], oa oid[], bia bit(3)[],
  bi1a bit(1)[], vba varbit[], mo money, moa money[], ch "char", xa xml[], b2 bigint[], s2 int2[],
  vca varchar(9)[], ca char(2)[], ipa inet[], "odd ""name" int);
CREATE TABLE toasted (
  id int PRIMARY KEY, a int, t text, vc varchar, by bytea, ta text[], ia int4[], n numeric, j json,
  jb jsonb, x xml, bya bytea[], na numeric[], ua uuid[], w word, vb varbit, tsa timestamp[], mp int4[]);
ALTER TABLE toasted ALTER t SET STORAGE EXTERNAL, ALTER vc SET STORAGE EXTERNAL, ALTER by SET STORAGE EXTERNAL,
  ALTER ta SET STORAGE EXTERNAL, ALTER ia SET STORAGE EXTERNAL, ALTER n SET STORAGE EXTERNAL,
  ALTER j SET STORAGE EXTERNAL, ALTER jb SET STORAGE EXTERNAL, ALTER x SET STORAGE EXTERNAL,
  ALTER bya SET STORAGE EXTERNAL, ALTER na SET STORAGE EXTERNAL, ALTER ua SET STORAGE EXTERNAL,
  ALTER w SET STORAGE EXTERNAL, ALTER vb SET STORAGE EXTERNAL, ALTER tsa SET STORAGE EXTERNAL;
INSERT INTO more (id, tz3, iv) VALUES (1, '2026-12-27 10:11:12.1+00', '-1 mon');
