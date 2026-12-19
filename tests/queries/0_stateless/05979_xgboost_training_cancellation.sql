-- Tags: no-fasttest
-- no-fasttest: needs the XGBoost contrib, which is not built in the fast test.

-- max_execution_time stops the training of an XGBoost dictionary, also while it reads the source, and the failed CREATE leaves no dictionary.

SET enable_xgboost = 1;

CREATE TABLE training_05979 (x1 Float64, x2 Float64, y Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO training_05979 SELECT number, number * 2, 2 * number + 3 * (number * 2) FROM numbers(100000);

SET max_execution_time = 1;
CREATE DICTIONARY model_05979 (x1 Float64, x2 Float64, y Float64) PRIMARY KEY (x1, x2)
SOURCE(CLICKHOUSE(TABLE 'training_05979')) LAYOUT(XGBOOST(num_iterations 1000000)) LIFETIME(0)
SETTINGS(dictionary_lazy_load = 0); -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0;

SELECT count() FROM system.dictionaries WHERE database = currentDatabase() AND name = 'model_05979';

SYSTEM FLUSH LOGS query_log;
SELECT query_duration_ms < 30000 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionBeforeStart' AND query LIKE 'CREATE DICTIONARY%model_05979%';

-- A slow source and a single boosting round: only the check after each block read from the source can stop it in time.
CREATE VIEW slow_source_05979 AS SELECT toFloat64(number) AS x1, toFloat64(number * 2) AS x2, toFloat64(8 * number) AS y
FROM numbers(12000000) WHERE NOT ignore(sipHash64(repeat(toString(number), 3000)));

SET max_execution_time = 1;
CREATE DICTIONARY model_slow_read_05979 (x1 Float64, x2 Float64, y Float64) PRIMARY KEY (x1, x2)
SOURCE(CLICKHOUSE(TABLE 'slow_source_05979')) LAYOUT(XGBOOST(num_iterations 1)) LIFETIME(0)
SETTINGS(dictionary_lazy_load = 0, max_block_size = 1000); -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0;

SELECT count() FROM system.dictionaries WHERE database = currentDatabase() AND name = 'model_slow_read_05979';

SYSTEM FLUSH LOGS query_log;
SELECT query_duration_ms < 30000 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionBeforeStart' AND query LIKE 'CREATE DICTIONARY%model_slow_read_05979%';

DROP VIEW slow_source_05979;
DROP TABLE training_05979;
