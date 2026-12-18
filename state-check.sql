-- Differences between the final state rebuilt from row_events and public.orders.
-- No rows means nothing was lost, duplicated or applied out of order.
-- Assumes every row of public.orders was created after the replication slot.
WITH last AS (
  SELECT DISTINCT ON (id) id, event->>'op' AS op, event->'after' AS after
  FROM (SELECT coalesce(event#>>'{after,id}', event#>>'{before,id}') AS id,
               event, commit_lsn, event_index
        FROM public.row_events) e
  ORDER BY id, commit_lsn DESC, event_index DESC
), rebuilt AS (
  SELECT after FROM last WHERE op <> 'DELETE'
), source AS (
  SELECT jsonb_build_object('id', id::text, 'customer', customer,
           'total_cents', total_cents::text, 'status', status, 'note', note) AS after
  FROM public.orders
)
(SELECT 'missing in events' AS side, after FROM source EXCEPT SELECT 'missing in events', after FROM rebuilt)
UNION ALL
(SELECT 'extra in events', after FROM rebuilt EXCEPT SELECT 'extra in events', after FROM source);
