-- One row per event. The event is version 2 of the format (notes/v0.5-spec.md 3.5); which
-- table it belongs to and what its columns are is in row_schemas.
CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 event_index integer NOT NULL,
 -- The source transaction and when it committed. NULL for an event that did not come
 -- from a transaction of the stream.
 xid bigint,
 relation_oid oid NOT NULL,
 schema_version integer NOT NULL,
 commit_time timestamptz,
 event jsonb NOT NULL,
 PRIMARY KEY(commit_lsn,event_index)
);
-- The versions of each table's schema, numbered from 1 in the order they were met. A
-- version is stored in the transaction of the first event that uses it.
CREATE TABLE IF NOT EXISTS public.row_schemas(
 relation_oid oid NOT NULL,
 version integer NOT NULL,
 schema_name text NOT NULL,
 table_name text NOT NULL,
 -- d default, n nothing, f full, i index
 replica_identity "char" NOT NULL,
 -- [{name, type, type_oid, type_mod, key}] in the order of the table's columns
 columns jsonb NOT NULL,
 -- The transaction whose event used the version first.
 first_commit_lsn pg_lsn NOT NULL,
 PRIMARY KEY(relation_oid,version)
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
