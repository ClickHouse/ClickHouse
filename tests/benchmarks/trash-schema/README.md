# Trash Schema Benchmark

The queries of [ClickBench](https://github.com/ClickHouse/ClickBench) over a `hits` table that is split into 105 tables, one per column. Each table has the columns `id` and one column of `hits`, and is sorted by `id`. The view `hits` joins all of them by `id`. See [issue 109426](https://github.com/ClickHouse/ClickHouse/issues/109426).

There are two sets of queries:

* `queries/` reads from the view, so every query joins 105 tables.
* `queries_needed_tables/` joins only the tables whose columns the query reads. The difference between the two sets is the cost of joining tables that the query does not need. There is no `query_24.sql`, because it is `SELECT *` and needs all tables.

## Loading the data

The data is the public ClickBench dataset, about 100 million rows in 100 Parquet files. This loads the first 10 files (10 million rows); use `hits_{0..99}.parquet` for the full dataset.

```bash
clickhouse client --queries-file init.sql &&
clickhouse client --query "
    CREATE TABLE hits_flat ENGINE = MergeTree ORDER BY id AS
    SELECT
        row_number() OVER () AS id,
        * REPLACE (
            toDateTime(EventTime) AS EventTime,
            toDateTime(ClientEventTime) AS ClientEventTime,
            toDateTime(LocalEventTime) AS LocalEventTime,
            toDate(EventDate) AS EventDate)
    FROM s3('s3://clickhouse-public-datasets/hits_compatible/athena_partitioned/hits_{0..9}.parquet', NOSIGN)
    SETTINGS schema_inference_make_columns_nullable = 0" &&
clickhouse client --query "
    SELECT format('INSERT INTO hits_{0} SELECT id, {0} FROM hits_flat;', name)
    FROM system.columns
    WHERE database = currentDatabase() AND table = 'hits_flat' AND name != 'id'
    FORMAT TSVRaw" > /tmp/trash_schema_load.sql &&
clickhouse client --queries-file /tmp/trash_schema_load.sql &&
clickhouse client --query "
    SELECT count(), min(total_rows), max(total_rows)
    FROM system.tables
    WHERE database = currentDatabase() AND startsWith(name, 'hits_')"
```

The commands stop at the first error. The last one prints the number of tables and their smallest and largest number of rows, here 106, 10000000 and 10000000.

`hits_flat` has the same data in one table. To compare with it, read from `hits_flat` instead of `hits` in `queries/`, and use `SELECT * EXCEPT (id)` in `query_24.sql`. Otherwise drop it.

The tables have the default column statistics.

# List of known problems

* With a server memory limit of 20 GiB, some queries over the view fail with `MEMORY_LIMIT_EXCEEDED`: Q28, Q29 and sometimes Q40 with 10 million rows; Q11 to Q15, Q25 to Q29, Q31, Q32 and Q40 with the full dataset.
