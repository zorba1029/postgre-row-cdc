-- The changes the stream delivers. One statement is one transaction unless BEGIN says otherwise.
INSERT INTO types VALUES (10, true, 1, 2, 9007199254740993, 1.1, 0.1,
  1.50, 12.50, 1234.5, 'a"b', 'vc', 'c', '0B1C2D3E-0000-4000-8000-00000000000A',
  '2026-12-27', '10:11:12.123456', '10:11:12.123', '10:11:12.5+09', '2026-12-27 10:11:12.123456',
  '2026-12-27 10:11:12', '2026-12-27 10:11:12.123', '2026-12-27 10:11:12.123456+09',
  '2026-12-27 10:11:12+09', '1 year 2 mons 3 days 04:05:06.7', '\x00ff10', '{"a": 1.0}', '{"b":1, "a":[1,2]}', '<a>1</a>',
  B'1', B'101010101010', B'101', '{1,NULL,3}', '{a,"b c",NULL}', '{1.50,2}', '{"2026-12-27 10:11:12.123456"}',
  '{{1,2},{3,4}}', 'ok', 5, '10.0.0.1/8', '10.0.0.0/8', '08:00:2b:01:02:03', 26, '(1,2.5)', '[1,5]',
  '[2026-12-27 00:00+00,2026-12-28 00:00+00)', 'a b', ROW(1,'x'));
INSERT INTO types (id) VALUES (11);
INSERT INTO types (id, f4, f8, n, d, ts, tz) VALUES
  (12, 'NaN', 'NaN', 'NaN', 'infinity', 'infinity', 'infinity'),
  (13, 'Infinity', '-Infinity', 'Infinity', '-infinity', '-infinity', '-infinity'),
  (14, -0.0, 1e300, 1e-20, '0044-03-15 BC', '0044-03-15 12:00 BC', '0044-03-15 12:00+00 BC'),
  (15, 1e10, 1e21, 123456789012345678901234567890.123, '1969-12-31', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00'),
  (16, 100, 1e7, 100, '1500-02-28', '1500-02-28 00:00:00.000001', '2026-12-27 00:00:00+00');
INSERT INTO types (id, tm, tm3, tz3, iv, by, ia, u) VALUES
  (17, '24:00:00', '00:00:00', '23:00:00-05', '-1 day 02:00', '', '{}', NULL),
  (18, '00:00:00', '23:59:59.999', '10:00:00+00', '00:00:00', '\x00', '{NULL}', NULL),
  (19, '00:00:00.1', '00:00:00.01', '10:11:12.123456+05:30', '14 mons', '\xffffffffff', '{1}', NULL);
UPDATE types SET t = 'u' WHERE id = 11;

INSERT INTO by_default VALUES (2, 1, 'x', repeat('0123456789', 1000));
UPDATE by_default SET a = 'toast' WHERE id = 2;
UPDATE by_default SET id = 3 WHERE id = 2;
UPDATE by_default SET a = NULL, big = NULL WHERE id = 3;
DELETE FROM by_default WHERE id = 3;

INSERT INTO by_full VALUES (2, 'x', repeat('0123456789', 1000));
UPDATE by_full SET a = 'toast' WHERE id = 2;
UPDATE by_full SET id = 3, big = 'short' WHERE id = 2;
DELETE FROM by_full WHERE id = 3;

INSERT INTO by_index VALUES ('a', 'x');
UPDATE by_index SET a = 'y';
UPDATE by_index SET code = 'b';
DELETE FROM by_index;

INSERT INTO by_nothing VALUES (1, 'x');
INSERT INTO no_key VALUES (1, 'x');
INSERT INTO no_key_full VALUES (1, 'x');
UPDATE no_key_full SET a = 'y';
DELETE FROM no_key_full;

BEGIN;
INSERT INTO by_default VALUES (7, 1, 'one', NULL), (7, 2, 'two', NULL);
INSERT INTO by_full VALUES (7, 'same transaction', NULL);
COMMIT;
TRUNCATE by_default, by_full;
