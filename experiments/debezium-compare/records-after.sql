INSERT INTO more VALUES (2, B'000000000001', B'1', B'00000000000000000001', '{"\\x00ff",NULL}', '{t,f,NULL}',
  '{1.5,NaN,-0}', '{0.1}', '{2026-12-27,1969-12-31}', '{"2026-12-27 10:11:12.5+09"}', '{"2026-12-27 10:11:12+09"}',
  '{"2026-12-27 10:11:12.123"}', '{10:11:12.5}', '{10:11:12+09}', '{"1 day 02:03:04"}', '{ok,happy}', '{"{\"a\": 1}",null}',
  '{0b1c2d3e-0000-4000-8000-00000000000a}', '{5}', 'w', '{a,b}', '10:11:12+09', '10:11:12.5+09',
  '2026-12-27 10:11:12.12+00', '2026-12-27 10:11:12.12+00', '2026-12-27 10:11:12.1', '10:11:12', '10:11:12.5',
  'a name', '-1 year -2 mons -3 days -04:05:06.789', '1 day 02:03:04', '[2:4]={1,2,3}', '{"(1,2)"}', '((1,2),(3,4))',
  '08:00:2b:01:02:03:04:05', '16/B374D848', '[1.5,2.5)', '{[1,3),[5,8)}', 12345, '{NaN,1.10}', '{26}', '{101,001}',
  '{1,0}', '{101,1}', '-1234.5', '{1.5}', 'c', '{<a/>}', '{9007199254740993}', '{1}', '{abc}', '{a}', '{10.0.0.1}', 7);
INSERT INTO more (id, b12, vb1, vb20, ttz3, ttza, iv, tz3, f4a, ts1, tma) VALUES
  (3, B'000000000000', B'0', B'', '00:00:00.001+14', '{24:00:00+00,00:30:00.10+01}', '-00:00:00.5',
   '0001-01-01 00:00:00+00', '{}', '1969-12-31 23:59:59.9', '{24:00:00}'),
  (4, B'111111111111', NULL, B'11111111111111111111', '24:00:00+00', '{NULL}', '100 years -5 days +00:00:01',
   '10000-01-01 00:00:00+00', '{Infinity}', '0001-12-31 23:59:59.9 BC', '{00:00:00}');
INSERT INTO more (id, da, tza, na) VALUES (5, '{infinity,"0044-03-15 BC"}', '{infinity,-infinity}', '{Infinity,-Infinity}');
INSERT INTO more (id, iv, tz6) VALUES (6, '-00:59:59', '1500-02-28 00:00:00.000001+00'), (7, '25:00:00.000001', '2026-12-27 00:00:00+00');

INSERT INTO toasted SELECT 1, 1, big, big, big::bytea, array[big], (SELECT array_agg(i) FROM generate_series(1, 3000) i),
  ('1' || repeat('0123456789', 1000))::numeric, to_json(big), to_jsonb(big), ('<a>' || big || '</a>')::xml, array[big::bytea],
  array[('1' || repeat('0123456789', 1000))::numeric], (SELECT array_agg('0b1c2d3e-0000-4000-8000-00000000000a'::uuid) FROM generate_series(1, 500)),
  big, repeat('10', 40000)::varbit, (SELECT array_agg('2026-12-27'::timestamp) FROM generate_series(1, 1000)), '{1}'
  FROM (SELECT repeat('0123456789', 1000)) AS b (big);
UPDATE toasted SET a = 2;
UPDATE toasted SET id = 2;
-- The last change: the script waits for it.
INSERT INTO more (id) VALUES (99);
