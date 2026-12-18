CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 event_index integer NOT NULL,
 xid bigint NOT NULL,
 event jsonb NOT NULL,
 PRIMARY KEY(commit_lsn,event_index)
);
-- One row per slot, written by `cdc setup`: the row is what makes the sink initialised.
-- It says which source the events belong to and up to where they are complete.
CREATE TABLE IF NOT EXISTS public.row_checkpoint(
 slot_name text PRIMARY KEY,
 -- The source: its server (pg_control_system) and database, and the timeline it was on.
 system_identifier text NOT NULL,
 database text NOT NULL,
 timeline integer NOT NULL,
 -- Raised each time a pipeline opens the sink; only the newest one may commit.
 generation bigint NOT NULL,
 end_lsn pg_lsn NOT NULL
);
