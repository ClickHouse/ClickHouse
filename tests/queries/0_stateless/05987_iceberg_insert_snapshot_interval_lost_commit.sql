-- Tags: no-fasttest, no-parallel, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.
-- Tag no-parallel: the fail point is global, and the insert of another test could hit it.

-- The outcome of the commit of the first early snapshot is unknown. No later snapshot of the insert is committed, so
-- the files the unknown snapshot references are kept, and the table stays readable.

SET allow_insert_into_iceberg = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t/', 'Parquet');
INSERT INTO t VALUES (-1);

SYSTEM ENABLE FAILPOINT iceberg_writes_lose_metadata_commit_request;
INSERT INTO t SELECT number FROM numbers_mt(1000000)
SETTINGS iceberg_insert_snapshot_interval_minutes = 0.0000002, max_threads = 8, max_insert_threads = 8,
    max_block_size = 1000, min_insert_block_size_rows = 1000, min_insert_block_size_bytes = 0; -- { serverError CANNOT_WRITE_TO_FILE, DATALAKE_DATABASE_ERROR }
SYSTEM DISABLE FAILPOINT iceberg_writes_lose_metadata_commit_request;

SELECT count(), sum(x) FROM t;
SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't';

INSERT INTO t SELECT number FROM numbers(10);
SELECT count(), sum(x) FROM t;

DROP TABLE t;
