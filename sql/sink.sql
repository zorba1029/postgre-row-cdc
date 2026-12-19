CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 event_index integer NOT NULL,
 xid bigint NOT NULL,
 event jsonb NOT NULL,
 PRIMARY KEY(commit_lsn,event_index)
);
CREATE TABLE IF NOT EXISTS public.row_checkpoint(
 slot_name text PRIMARY KEY,
 end_lsn pg_lsn NOT NULL
);
