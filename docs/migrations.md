# Migrations

Oxbow never runs DDL at runtime. You add its schema to your own migrations, and the client checks on startup that the
version it needs is installed. If it isn't, startup fails with the exact call that produces the missing SQL.

Every object Oxbow creates (tables, enum, function, indexes, constraints, NOTIFY channels) uses a configurable
**schema** (default `public`) and **prefix** (default `oxbow_`). Configure the same values in `AddOxbow`:

```csharp
services.AddOxbow(o => { o.Schema = "jobs"; o.TablePrefix = "oxbow_"; });
```

## Plain SQL

```csharp
foreach (var migration in OxbowSchema.GetMigrations(fromVersion: 0, toVersion: OxbowSchema.LatestVersion))
    File.WriteAllText($"V{migration.Version}__oxbow.sql", migration.Sql);
```

`GetMigrations(1, 0)` returns the down scripts. Each script records its version in `{prefix}migration`.

## EF Core

One EF migration per Oxbow schema version, each granting what that version adds:

```csharp
public partial class AddOxbow : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddOxbowSchema(version: 1);
        migrationBuilder.GrantOxbowAccess("app_role", version: 1);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.RemoveOxbowSchema(version: 1);
}

public partial class UpgradeOxbowToV2 : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddOxbowSchema(version: 2);
        migrationBuilder.GrantOxbowAccess("app_role", version: 2);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.RemoveOxbowSchema(version: 2);
}
```

Versions are required rather than defaulting to the latest, so an old migration replays the same SQL after you upgrade
the package. For the same reason, `GrantOxbowAccess(role, version)` grants only the objects that version adds;
`OxbowSchema.GetGrants(role)` (no version) is the full set for the latest schema, for plain SQL setups.

## CLI

```shell
dotnet tool install --global Oxbow.Cli --prerelease
oxbow sql --from 0 --to 2 > oxbow.sql
OXBOW_CONNECTION_STRING="Host=...;Username=owner;..." oxbow migrate
```

`oxbow migrate` reads the installed version and applies what's missing in one transaction. Run it as the schema
owner, not the runtime role.

## Upgrading Oxbow

When a release raises `OxbowSchema.LatestVersion`, its changelog says so. Add a migration with the new version's
script before deploying the release; the previous release keeps working against the newer schema.

A release's runtime may need less than its latest version. Version 4 adds only the [SQL
functions](transactional-enqueue.md#from-sql), which Oxbow's runtime never calls, so 1.3 starts on version 3 and logs a
warning naming the missing script, and 1.2 runs on version 4. Apply it whenever suits, before or after the deploy, and
switch your SQL over to the functions once it's in; roll it back only after switching back. It creates three functions
and touches no table, so it's safe to run against a live queue. `GrantOxbowAccess(role, version: 4)` grants nothing, as
the runtime role doesn't need the functions; grant `EXECUTE` to the roles whose SQL calls them
([least privilege](least-privilege.md#sql-functions)).

`LatestVersion` is a constant, and `GetMigrations(fromVersion)` defaults `toVersion` to it, so code compiled against an
older release keeps that release's value until it's rebuilt.
