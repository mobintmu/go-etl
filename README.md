# go_etl

`go_etl` is a Go starter for SQL-based extract, transform, and load (ETL) pipelines. A pipeline reads rows from a source table or query, applies field mappings, and refreshes a PostgreSQL target table. Job definitions, mappings, and execution history live in a separate PostgreSQL metadata database.

The project ships with one synthetic example. It reads 1,000 rows from ClickHouse, converts text amounts to numbers, and writes the results to a dedicated test PostgreSQL database.

## How it works

```mermaid
flowchart LR
    Source["ClickHouse source"] --> Reader["Read source rows"]
    Reader --> Mapper["Apply field mappings"]
    Mapper --> Writer["Write batches to PostgreSQL"]
    Metadata["PostgreSQL metadata"] --> Reader
    Metadata --> Mapper
    Writer --> Metadata
```

1. **Extract.** The worker checks for enabled jobs at startup and every 30 seconds. It runs jobs that match `ENV` and fall within their configured UTC hours, if set. For each job, the reader uses a named database connection and reads from the configured table or SQL query.
2. **Transform.** The mapper applies the active field mappings to each row. A mapping selects source fields, names the target column, and chooses a transformer. The sample uses `identity` for the label and `cast_to_double` for the amount. The mapper also computes a hash of each output row.
3. **Load.** The PostgreSQL writer refreshes the target table in one transaction. It marks current rows as deleted, then upserts the new snapshot in batches. A matching row hash reactivates an existing row. Rows absent from the new snapshot retain their `deleted_at` timestamp, so queries for current data use `WHERE deleted_at IS NULL`. Each job should use a target table dedicated to its snapshot.

The [baseline migration](internal/db/migrations/000001_init.up.sql) is embedded in the binary and applied at startup.

| Metadata table | What it stores |
| --- | --- |
| `pipeline_jobs` | Job name, environment, source and target connections, table names, optional source SQL, batch size, and scheduling window |
| `pipeline_maps` | Field mappings and transformer names for each job |
| `pipeline_actions` | Read, transform, and write events with record counts and messages |

## Run locally

You need Go 1.27 or later and Docker Compose. From the repository root:

```sh
test -f .env || cp .env.example .env
docker compose up -d --wait
go run ./cmd/app
```

This starts the metadata database and the Go service. The default `ENV=prod` starts the HTTP service without the synthetic test job. If port `5432` is in use, set `PG_PORT` in `.env` to a free local port before starting Compose.

Open [Swagger UI](http://127.0.0.1:8080/swagger/index.html) to inspect the health API. The `/health`, `/ready`, and `/live` endpoints all check whether the metadata database is reachable. Set `HTTP_ADDRESS` and `HTTP_PORT` to change the listener.

## Run the ClickHouse sample

Stop the default app if it is already listening on port `8080`, then run:

```sh
test -f .env || cp .env.example .env
docker compose --profile test up -d --wait
ENV=test go run ./cmd/app
```

On startup, test mode seeds ClickHouse `sample_input` and registers `sample_pipeline`. The rows have labels `item-0001` through `item-1000` and text amounts `"1"` through `"1000"`. The pipeline copies the labels and writes the amounts as `DOUBLE PRECISION` in PostgreSQL `sample_output`. Seeding and rerunning the sample preserves one copy of each unchanged row.

In another terminal, check the target row count and inspect the latest completed pipeline runs:

```sh
docker compose exec -T postgres-write sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT COUNT(*) FROM sample_output WHERE deleted_at IS NULL;
SELECT label, amount FROM sample_output WHERE deleted_at IS NULL ORDER BY label LIMIT 5;
SQL

docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT j.pipeline_name, a.processed_records, a.failed_records, a.created_at
FROM pipeline_actions AS a
JOIN pipeline_jobs AS j ON j.id = a.job_id
WHERE j.pipeline_name = 'sample_pipeline' AND a.action = 'done'
ORDER BY a.id DESC
LIMIT 5;
SQL
```

A successful pass yields 1,000 active target rows and a `done` event with 1,000 processed records and zero failures.

## Configuration

Copy [`.env.example`](.env.example) to `.env` for local defaults. Shell environment variables take precedence. When you start the app with `ENV=test`, it uses `.env.test` if that file exists and falls back to `.env`. The provided credentials are for local use.

| Connection | Settings | Default local port | Role |
| --- | --- | --- | --- |
| Metadata PostgreSQL | `DEST_DRIVER`, `PG_*` | 5432 | Job definitions and execution history |
| `ClickHouseTestDB` | `CH_TEST_*` | 8990 | Sample source over the ClickHouse native protocol |
| `WriteTestDB` | `WRITE_TEST_DRIVER`, `WRITE_TEST_PG_*` | 5434 | Sample PostgreSQL output |
| `ReadTestDB` | `READ_TEST_DRIVER`, `READ_TEST_PG_*` | 5433 | Optional PostgreSQL source connection |

To enable `ReadTestDB`, start it with `docker compose up -d --wait postgres-read` and set `READ_TEST_DRIVER=postgres` for the test-mode app.

## Project layout

| Path | Purpose |
| --- | --- |
| [`cmd/app`](cmd/app) and [`internal/app`](internal/app) | Application entry point, dependency wiring, and background worker |
| [`internal/process`](internal/process) | Orchestration for reading, mapping, and writing a job |
| [`internal/datahub`](internal/datahub) | SQL readers and the PostgreSQL writer |
| [`internal/pipelines`](internal/pipelines) | Job and mapping storage, execution history, and field transformers |
| [`internal/db/sample`](internal/db/sample) | SQL for the sample tables, seed rows, and job definition |
| [`test/pipeline_e2e_test.go`](test/pipeline_e2e_test.go) | Integration checks against ClickHouse and PostgreSQL |

## Run tests

```sh
go test ./...
docker compose --profile test up -d --wait
go test -tags=e2e -count=1 ./test
```

Run the end-to-end test with the sample app stopped so the test can measure execution history from its own runs. The suite reads `.env` or falls back to `.env.example`. It checks the 1,000 stored ClickHouse rows, every transformed PostgreSQL row after two passes, execution history, and the health endpoints.
