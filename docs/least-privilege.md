# Least privilege

Workers and clients run as a role that isn't a superuser, doesn't own Oxbow's tables, and can't create objects
(not even temporary tables). This is the exact set of grants, from `OxbowSchema.GetGrants("app_role")`:

```sql
GRANT USAGE ON SCHEMA public TO "app_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.oxbow_job, public.oxbow_queue, public.oxbow_leader TO "app_role";
GRANT SELECT ON public.oxbow_migration TO "app_role";
GRANT USAGE ON SEQUENCE public.oxbow_job_id_seq TO "app_role";
GRANT EXECUTE ON FUNCTION public.oxbow_job_state_in_bitmask(bit(8), public.oxbow_job_state) TO "app_role";
-- version 2: batches
GRANT SELECT, INSERT, UPDATE, DELETE ON public.oxbow_batch TO "app_role";
GRANT USAGE ON SEQUENCE public.oxbow_batch_id_seq TO "app_role";
-- version 2: durable periodic jobs
GRANT SELECT, INSERT, UPDATE, DELETE ON public.oxbow_periodic_job TO "app_role";
-- version 2: rate limiting
GRANT SELECT, INSERT, UPDATE, DELETE ON public.oxbow_rate_limit TO "app_role";
-- version 3: job steps
GRANT SELECT, INSERT ON public.oxbow_job_step TO "app_role";
```

`oxbow_job_step` rows are deleted with their job by its foreign key's `ON DELETE CASCADE`, which Postgres runs as the
table's owner, so the runtime role needs no `DELETE` on it.

LISTEN and NOTIFY need no grant. Postgres checks no permission on NOTIFY, so Oxbow treats a control notification
(cancel, pause, resume) only as a prompt to read the row it names, and acts on what the row says. A role that can
connect but can't update a job or queue row, such as an application role with none of these grants, can't cancel the
job or pause the queue by sending one. The runtime role above can update every job and queue, so it can.

## SQL functions

Schema version 4's [`job_insert`](transactional-enqueue.md#from-sql), [`job_cancel` and
`job_retry`](managing-jobs.md#from-sql) are for your SQL; Oxbow's runtime never calls them, so `GetGrants` doesn't grant
them. The migration revokes `EXECUTE` from `PUBLIC`. Grant it to the roles whose SQL calls them:

```sql
GRANT EXECUTE ON FUNCTION
    public.oxbow_job_insert(text, jsonb, integer, text, integer, timestamptz, text[], jsonb, text),
    public.oxbow_job_cancel(bigint),
    public.oxbow_job_retry(bigint)
TO app_role;
```

- **They run as their caller** (`SECURITY INVOKER`), so `EXECUTE` gives a role nothing it didn't have: it still needs
  `INSERT` on the columns the insert names (`args, kind, max_attempts, metadata, priority, queue, scheduled_at, state,
  tags, partition_key`), `SELECT` on the rows it inserts and `USAGE` on `oxbow_job_id_seq` to insert, and `SELECT` and
  `UPDATE` on the jobs it cancels or retries. Row-level security policies and triggers on `oxbow_job` apply as to any
  insert or update of that role.
- **From a `SECURITY DEFINER` function**, they run as that function's owner. Owned by the role that owns Oxbow's tables,
  it needs no grant at all, and the roles calling it need `EXECUTE` on it alone.
- **`search_path` is pinned** to `pg_catalog, pg_temp` for their duration, and every object they name is
  schema-qualified, so a caller's `search_path` can't redirect them. A trigger function on `oxbow_job` runs with that
  path too: qualify its names, or give it a `SET search_path` of its own.

## What Oxbow assumes about your session

Nothing. Every identifier is schema-qualified, so `search_path` doesn't matter. Oxbow never calls `SET` or
`set_config`, never creates temporary tables, and sends enum, JSON and bit values as text or integers cast in SQL,
so it doesn't need type mappings registered on your `NpgsqlDataSource`.

## Row-level security

Oxbow's tables don't enable RLS. Your other tables can use forced RLS freely; the integration tests insert jobs in the
same transaction as writes to a `FORCE ROW LEVEL SECURITY` table, under a tenant setting.

If you enable RLS on Oxbow's own tables, add a policy that lets the runtime role see and change every row, since
workers fetch jobs for all tenants:

```sql
CREATE POLICY oxbow_runtime ON public.oxbow_job TO app_role USING (true) WITH CHECK (true);
```

## How it's tested

The integration suite creates a role with `LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes `CREATE` on `public`
and `TEMPORARY` on the database, grants exactly the above, and runs every test as that role.
