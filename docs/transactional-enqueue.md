# Transactional enqueue

Insert a job on the same connection and transaction as the data it belongs to. If the transaction rolls back, the job
never existed; if it commits, the job is worked. No outbox, no dual write.

```csharp
await using var connection = await dataSource.OpenConnectionAsync();
await using var transaction = await connection.BeginTransactionAsync();

await using (var command = new NpgsqlCommand("INSERT INTO orders (id, total) VALUES (@id, @total)", connection, transaction))
{
    command.Parameters.AddWithValue("id", orderId);
    command.Parameters.AddWithValue("total", total);
    await command.ExecuteNonQueryAsync();
}

await oxbow.InsertAsync(connection, transaction, new ChargeOrder(orderId));
await transaction.CommitAsync();
```

- Workers can't see the job until the transaction commits.
- The wake-up NOTIFY is part of the transaction too, so a rolled-back insert wakes nobody.
- Oxbow runs its SQL on your connection without changing its role, settings, `search_path` or row-level security
  context.
- `InsertManyAsync(connection, transaction, items)` inserts a batch in one statement, with the same guarantees.
- Pass `transaction: null` to insert on your connection in autocommit mode. The insert and its NOTIFY are then two
  commands, so a crash or cancellation between them leaves the job to the queue's poll (`FetchPollInterval`, 1 s).

## Dapper

Dapper uses the same `NpgsqlConnection` and `NpgsqlTransaction`, so the overload above is all you need.

## EF Core

With `Oxbow.EntityFrameworkCore`:

```csharp
await using var transaction = await db.Database.BeginTransactionAsync();
db.Orders.Add(order);
await db.SaveChangesAsync();
await oxbow.InsertAsync(db, new ChargeOrder(order.Id));
await transaction.CommitAsync();
```

`InsertAsync(db, …)` throws `InvalidOperationException` when the context has no current transaction, because the job
would otherwise commit on its own, ahead of `SaveChanges`. To commit a job immediately, use `IOxbowClient.InsertAsync`
without a `DbContext`.

## Ambient transaction

To enqueue without passing a connection or context, for example from an application layer that references only
`Oxbow.Abstractions`, register a transaction accessor. The scoped `IOxbowClient` then inserts in its current
transaction:

```csharp
services.AddOxbow(o => o.RequireAmbientTransaction = true).AddDbContextTransaction<AppDbContext>();

await using var transaction = await db.Database.BeginTransactionAsync();
db.Orders.Add(order);
await db.SaveChangesAsync();
await oxbow.InsertAsync(new ChargeOrder(order.Id)); // in db's transaction
await transaction.CommitAsync();
```

`RequireAmbientTransaction` makes an insert with no current transaction throw instead of committing on its own. See
[abstractions](abstractions.md) for what the scoped client changes.

## From SQL

Schema version 4 installs `{schema}.{prefix}job_insert`, the client's insert as a SQL function, for SQL that enqueues
in its own transaction: a trigger, a procedure, a `SECURITY DEFINER` function that inserts on behalf of a role that
can't. It inserts the job, wakes its queue on Oxbow's channel in the caller's transaction (delivered when it commits)
if the job is available to run, and returns its id. Don't write `INSERT INTO oxbow_job` or Oxbow's NOTIFY yourself.

```sql
oxbow_job_insert(
    kind text, args jsonb, max_attempts integer,
    queue text DEFAULT 'default', priority integer DEFAULT 1, scheduled_at timestamptz DEFAULT NULL,
    tags text[] DEFAULT '{}', metadata jsonb DEFAULT '{}', partition_key text DEFAULT NULL) RETURNS bigint
```

```sql
CREATE FUNCTION app.place_order(p_customer bigint, p_total numeric) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE order_id bigint;
BEGIN
    INSERT INTO app.orders (customer_id, total) VALUES (p_customer, p_total) RETURNING id INTO order_id;
    PERFORM public.oxbow_job_insert(
        kind => 'charge_order',
        args => jsonb_build_object('orderId', order_id),
        max_attempts => 10,
        queue => 'payments');
    RETURN order_id;
END $$;
```

- The defaults are the client's for args that declare none (`GetInsertOptions`): queue `default`, priority 1, now, no
  tags, `{}` metadata, no partition key. `max_attempts` has no default, because the client's comes from
  `OxbowOptions.MaxAttempts`, which the database can't see. Pass whatever the kind's `GetInsertOptions` would set.
- A future `scheduled_at` inserts the job `scheduled`, compared with the clock at the call (not the transaction's start),
  and wakes nothing: the scheduler makes it available and wakes the queue then. A paused queue gets the job and the
  wake-up, as from the client, and runs it once resumed.
- It validates as the client does and raises `invalid_parameter_value` (22023): kind and queue 1 to 127 characters and
  not blank, queue not `*`, priority 1 to 4, `max_attempts` 1 to 32767, tags matching `^\w[\w\-]+\w$` and at most 255
  characters, a partition key 1 to 255 characters. `args` and `metadata` must be JSON objects.
- It has no unique keys, sequences or batches, and doesn't encrypt: those are built in .NET. Args are stored as given, so
  a kind with `[EncryptArgs]`, or any kind under `OxbowOptions.EncryptAllArgs`, must be inserted by the client. Insert
  middleware, the unknown-kind check and the `oxbow.jobs.inserted` metric are the client's too.
- A `BEFORE INSERT` trigger's changes hold: the queue woken is the one stored, and a row the trigger skips returns NULL and
  wakes nothing.
- It runs with the caller's privileges, row-level security and triggers, so it lets no role enqueue that couldn't insert
  into the job table already. See [least privilege](least-privilege.md#sql-functions) for its grants.

Its function name is the job table's plus `_insert`, so SQL that knows a job table (`public.oxbow_job`) knows its function.
[Managing jobs](managing-jobs.md#from-sql) covers `job_cancel` and `job_retry`.
