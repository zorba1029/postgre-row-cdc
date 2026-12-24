-- One row per event. The event is version 2 of the format (notes/v0.5-spec.md 3.5); which
-- table it belongs to and what its columns are is in row_schemas.
CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 -- The place in the source transaction, or from 2^32 the serial number in a snapshot.
 event_index bigint NOT NULL,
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
-- A sink that was set up while an event's index was an integer: a table can have more rows
-- than that, and a snapshot numbers all of them (notes/v0.7-spec.md 3.6).
DO $$
BEGIN
 IF EXISTS (SELECT FROM information_schema.columns WHERE table_schema='public'
   AND table_name='row_events' AND column_name='event_index' AND data_type='integer') THEN
  ALTER TABLE public.row_events ALTER COLUMN event_index TYPE bigint;
 END IF;
END $$;
-- How far the snapshot of each table is (notes/v0.7-spec.md 3.7). A table without a row was
-- never asked for: its changes are delivered from the slot's position on, as before. A row
-- is written in the transaction of the events it speaks of.
CREATE TABLE IF NOT EXISTS public.row_snapshots(
 relation_oid oid PRIMARY KEY,
 schema_name text NOT NULL,
 table_name text NOT NULL,
 -- pending: asked for. copying: SNAPSHOT_BEGIN is stored. done: SNAPSHOT_END is stored.
 -- withdrawn: asked for, and the publication did not have the table any more.
 state text NOT NULL CONSTRAINT row_snapshots_state CHECK (state IN ('pending', 'copying', 'done', 'withdrawn')),
 -- The position the snapshot was made at. Once done, the changes of the table that
 -- committed at or after it are delivered, the earlier ones are in the snapshot.
 snapshot_lsn pg_lsn,
 -- The chunks whose rows are stored, as ranges: [[first, last], ...]
 chunks jsonb NOT NULL DEFAULT '[]',
 -- The index of the next event of this snapshot.
 next_index bigint,
 -- The position the sink had when the snapshot was asked for (0/0: at the first start).
 -- The changes of the table between it and snapshot_lsn are not delivered; earlier ones
 -- were, when the table is asked for again.
 requested_lsn pg_lsn,
 -- A table that is asked for again keeps both of the snapshot it had, so that the events
 -- of the next one get other numbers should it be made at the same position.
 CONSTRAINT row_snapshots_numbered CHECK ((snapshot_lsn IS NULL) = (next_index IS NULL)),
 CONSTRAINT row_snapshots_made CHECK (state IN ('pending', 'withdrawn') OR snapshot_lsn IS NOT NULL)
);
-- A sink that was set up before a table could be asked for again (Step 6): it has no
-- requested_lsn, a pending table could not keep its numbers and a request could not be
-- withdrawn. Its checks have the names the server gave them; they are replaced.
ALTER TABLE public.row_snapshots ADD COLUMN IF NOT EXISTS requested_lsn pg_lsn;
DO $$
DECLARE old name;
BEGIN
 FOR old IN SELECT conname FROM pg_constraint WHERE conrelid = 'public.row_snapshots'::regclass
   AND contype = 'c' AND conname NOT IN ('row_snapshots_state', 'row_snapshots_numbered', 'row_snapshots_made') LOOP
  EXECUTE format('ALTER TABLE public.row_snapshots DROP CONSTRAINT %I', old);
 END LOOP;
 IF old IS NOT NULL THEN
  ALTER TABLE public.row_snapshots
   DROP CONSTRAINT IF EXISTS row_snapshots_state,
   DROP CONSTRAINT IF EXISTS row_snapshots_numbered,
   DROP CONSTRAINT IF EXISTS row_snapshots_made,
   ADD CONSTRAINT row_snapshots_state CHECK (state IN ('pending', 'copying', 'done', 'withdrawn')),
   ADD CONSTRAINT row_snapshots_numbered CHECK ((snapshot_lsn IS NULL) = (next_index IS NULL)),
   ADD CONSTRAINT row_snapshots_made CHECK (state IN ('pending', 'withdrawn') OR snapshot_lsn IS NOT NULL);
 END IF;
END $$;
