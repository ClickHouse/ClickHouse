-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

-- The totals of the snapshots that mutations write: an `UPDATE` adds the new version of the row and a position delete,
-- a `DELETE` adds only a position delete, and `OPTIMIZE ... MANIFEST` takes every total from its parent.

SET allow_insert_into_iceberg = 1;
SET allow_experimental_iceberg_compaction = 1;

DROP TABLE IF EXISTS t_mutation_totals;
CREATE TABLE t_mutation_totals (id Int, value String) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t_mutation_totals/', 'Parquet');

INSERT INTO t_mutation_totals VALUES (1, 'a'), (2, 'b'), (3, 'c');
-- With a `Replicated` database every replica executes the mutations. They match no rows when they run again.
ALTER TABLE t_mutation_totals UPDATE value = 'updated' WHERE value = 'b';
ALTER TABLE t_mutation_totals DELETE WHERE id = 1;
OPTIMIZE TABLE t_mutation_totals MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1;

SELECT
    operation,
    summary['added-records'],
    summary['added-position-deletes'],
    summary['total-records'],
    summary['total-data-files'],
    summary['total-delete-files'],
    summary['total-position-deletes'],
    summary['total-equality-deletes']
FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 't_mutation_totals'
-- Two snapshots can share a millisecond; the totals order them too.
ORDER BY made_current_at, toUInt64(summary['total-records']) + toUInt64(summary['total-position-deletes']), operation = 'REPLACE';

SELECT id, value FROM t_mutation_totals ORDER BY id;

DROP TABLE t_mutation_totals;
