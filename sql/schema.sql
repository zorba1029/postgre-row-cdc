CREATE TABLE IF NOT EXISTS public.orders(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 customer text NOT NULL,
 total_cents bigint NOT NULL CHECK(total_cents >= 0),
 status text NOT NULL DEFAULT 'created',
 note text
);
ALTER TABLE public.orders REPLICA IDENTITY FULL;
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
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='row_lab_pub') THEN
  CREATE PUBLICATION row_lab_pub FOR TABLE public.orders
   WITH (publish='insert,update,delete');
 END IF;
END $$;
