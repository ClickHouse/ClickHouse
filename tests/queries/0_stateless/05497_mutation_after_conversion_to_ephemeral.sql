DROP TABLE IF EXISTS t_mutation_after_conversion_to_ephemeral;

CREATE TABLE t_mutation_after_conversion_to_ephemeral (id UInt64, a UInt64, b UInt32)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_mutation_after_conversion_to_ephemeral VALUES (1, 10, 20);
ALTER TABLE t_mutation_after_conversion_to_ephemeral MODIFY COLUMN a UInt64 EPHEMERAL;

-- Changing `b` rewrites the compact part. Copying unchanged columns must skip `a`.
ALTER TABLE t_mutation_after_conversion_to_ephemeral MODIFY COLUMN b UInt64 SETTINGS alter_sync = 2;

SELECT id, b FROM t_mutation_after_conversion_to_ephemeral;
SELECT column, type
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_mutation_after_conversion_to_ephemeral'
    AND active AND column IN ('id', 'a', 'b')
ORDER BY column;

DROP TABLE t_mutation_after_conversion_to_ephemeral;
