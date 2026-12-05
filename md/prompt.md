# Add a target table and an ETL pipeline job

A pipeline reads from a source table, view, or query and writes a transformed
snapshot to a dedicated PostgreSQL table. The metadata database stores the job
in `pipeline_jobs`, its field mappings in `pipeline_maps`, and run history in
`pipeline_actions`.

## Reusable implementation prompt

Copy this block and replace the placeholders.

```text
Add a PostgreSQL target table and an ETL pipeline job to this repository.

- Pipeline name, version, and environment = <name>, <version>, <env>
- Source connection and type = <connection>, <postgres or clickhouse>
- Source table or view = <table or view>
- Source query = <SELECT statement or NULL>
- Source fields, types, and nullability = <source schema or query result schema>
- PostgreSQL target connection and table = <connection>, <table>
- Field mappings and conversions = <source fields, target fields, target types, transformers>
- Batch size and UTC run window = <settings or defaults>
- Synthetic test input and expected output = <rows>

Check that the reader and writer expose the requested connections in the job
environment. Create any source table or view in the source database. Create the
target table in the target database with the standard ETL columns and a unique
row_hash. Use a dedicated target table for each job.

In the metadata database, insert the job and its active mappings in one
transaction. Use the ID returned by the job insert for the mappings. Give each
mapped target field one mapping and assign distinct, positive sort_order values.

Run the job with the synthetic input. Verify the active target rows, conversions,
and completed action. Run it again and check that unchanged rows stay active
without duplicates. Report the SQL files added and the verification results.
```

## Where to apply the SQL

| Change | Database |
| --- | --- |
| Source table or view, if needed | The connection named by `source_database` |
| PostgreSQL target table | The connection named by `target_database` |
| Job and field mappings | `WriteAggregateDB`, the PostgreSQL metadata database |

In test mode, the reader exposes `ClickHouseTestDB`, `WriteTestDB`, and the
optional `ReadTestDB`. The writer exposes `WriteTestDB`. See the
[configuration guide](../README.md#configuration) for connection settings.

The [startup migration runner](../internal/db/migrate/runner.go) applies
embedded migrations to the metadata database and rejects startup when the
existing migration version is greater than 1. For local development, apply
additional setup SQL to each database explicitly. The
[built-in sample setup](../internal/db/sample/sample.go) shows how to provision
a source table, target table, and job automatically in test mode.

## Walkthrough with synthetic rows

This example reads three generated rows from ClickHouse `sample_input` and
writes them to a new PostgreSQL table named `synthetic_output`. The source
provides `label` and `amount` as strings. The mapping preserves `label` and
converts `amount` to `DOUBLE PRECISION`.

### 1. Start the local test environment

Run these commands from the repository root. Leave the app running while you
apply the SQL in a second terminal.

```sh
test -f .env || cp .env.example .env
docker compose --profile test up -d --wait
ENV=test go run ./cmd/app
```

Wait for the app to start. Startup creates and populates `sample_input` and
initializes the metadata schema. For a new source, create its table or view on
the source connection first and inspect the columns returned by the job's
`SELECT`. For a PostgreSQL source, `source_table` must name an existing table
or view even when `query` is set, because the reader counts rows on that
relation separately.

### 2. Create the PostgreSQL target table

Use an unqualified target name on the connection's default search path. The
writer quotes the configured target name as a single identifier. Give each job
its own table because a refresh marks all active rows in that table as deleted
before upserting the current snapshot.

```sh
docker compose exec -T postgres-write sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
CREATE TABLE synthetic_output (
    id BIGSERIAL PRIMARY KEY,
    label TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    row_hash VARCHAR(32) NOT NULL UNIQUE,
    job_id INT NOT NULL,
    extra_data JSON,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ
);
SQL
```

Map the data columns, `label` and `amount`. The mapper supplies `row_hash` and
`job_id`, and the target table supplies the ID and timestamp defaults. The
unique constraint on `row_hash` lets the writer reactivate an unchanged row.

### 3. Register the job and its mappings

Run this registration once in the metadata database. The
`INSERT … RETURNING` statement passes the generated job ID to both mappings.
For a job that reads the entire source relation, set `query` to `NULL`.
The default hour settings allow the job to run at any time.

```sh
docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
WITH new_job AS (
    INSERT INTO pipeline_jobs (
        pipeline_name, pipeline_version, env,
        source_database, source_database_type, source_table, query,
        target_database, target_database_type, target_table
    )
    VALUES (
        'synthetic_pipeline', 1, 'test',
        'ClickHouseTestDB', 'clickhouse', 'sample_input',
        'SELECT label, amount FROM sample_input ORDER BY label LIMIT 3',
        'WriteTestDB', 'postgres', 'synthetic_output'
    )
    RETURNING id
)
INSERT INTO pipeline_maps (
    job_id, source_fields, source_data_types, target_field, target_type,
    transformer, sort_order
)
SELECT new_job.id, mapping.*
FROM new_job
CROSS JOIN (VALUES
    ('["label"]'::jsonb, '[{"field":"label","type":"TEXT"}]'::jsonb,
     'label', 'TEXT', 'identity', 1),
    ('["amount"]'::jsonb, '[{"field":"amount","type":"TEXT"}]'::jsonb,
     'amount', 'DOUBLE PRECISION', 'cast_to_double', 2)
) AS mapping;
SQL
```

Use the result column names returned by the source query in `source_fields`,
including any aliases. Choose a [registered transformer](../internal/pipelines/mapper/transformer/transformer.go)
that produces the target column type.

To draft mappings for another job, create the tables and register the job
with `enable = FALSE`. Call `pipeline.GenerateMapping(ctx, jobID, 100)` from
a focused integration test, then review the returned SQL for missing fields
and conversions before applying it and enabling the job. The generator needs
at least one source row. If your source query already contains a `LIMIT`, pass
`0` to use that query as written.

### 4. Verify the output and execution history

The worker checks for enabled jobs in the current environment every 30
seconds. After the next pass, query the target and metadata databases.

```sh
docker compose exec -T postgres-write sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT label, amount
FROM synthetic_output
WHERE deleted_at IS NULL
ORDER BY label;
SQL

docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT a.processed_records, a.failed_records
FROM pipeline_actions AS a
JOIN pipeline_jobs AS j ON j.id = a.job_id
WHERE j.pipeline_name = 'synthetic_pipeline' AND j.env = 'test'
  AND a.action = 'done'
ORDER BY a.id DESC
LIMIT 2;
SQL
```

Expect three active rows with labels `item-0001` through `item-0003` and
amounts `1` through `3`. After a second pass, expect the same three active
rows and two completed actions that each report three processed records and
zero failures.

For automated coverage, use
[`test/pipeline_e2e_test.go`](../test/pipeline_e2e_test.go) as the starting
point. It uses the app's dependency wiring to run the built-in sample in test
mode. For a focused test, call `pipeline.Sync(ctx, jobID, 0)` on dedicated test
data. The final argument `0` reads the full configured table or query result.

Stop the app before running the suite so the background worker does not
interfere with execution-history assertions.

```sh
go test -tags=e2e -count=1 ./test
```
