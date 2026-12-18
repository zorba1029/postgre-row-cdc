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
 end_lsn pg_lsn NOT NULL,
 -- The name the pipeline that opened the sink last chose for itself, one per process.
 owner text NOT NULL DEFAULT ''
);
-- A sink that was set up before the column existed.
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM information_schema.columns WHERE table_schema='public'
   AND table_name='row_checkpoint' AND column_name='owner') THEN
  ALTER TABLE public.row_checkpoint ADD COLUMN owner text NOT NULL DEFAULT '';
 END IF;
END $$;
