-- The function for a `Dynamic` argument is built when the key is calculated, and it uses the context of the key analysis.

SET engine_file_truncate_on_insert = 1;

CREATE TABLE src (d Dynamic) ENGINE = Memory;
INSERT INTO src SELECT [toUInt64(1), 2];

INSERT INTO FUNCTION file(currentDatabase() || '_partition_key_dynamic_{_partition_id}.tsv', 'TSV', 'd Dynamic')
PARTITION BY toString(arrayReduceInRanges('sum', [(1, 2)], d))
SELECT d FROM src;

SELECT replaceOne(_file, currentDatabase(), 'db'), d
FROM file(currentDatabase() || '_partition_key_dynamic_*.tsv', 'TSV', 'd String');

DROP TABLE src;
