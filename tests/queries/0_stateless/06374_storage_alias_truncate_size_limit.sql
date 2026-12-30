SET allow_experimental_alias_table_engine = 1;

DROP TABLE IF EXISTS alias_limit_wrapper;
DROP TABLE IF EXISTS alias_limit_target;

CREATE TABLE alias_limit_target (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE alias_limit_wrapper ENGINE = Alias('alias_limit_target');
INSERT INTO alias_limit_target SELECT number FROM numbers(10000);

TRUNCATE TABLE alias_limit_wrapper SETTINGS max_table_size_to_drop = 1; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
SELECT count() FROM alias_limit_target;

-- Dropping only the alias must leave the target intact regardless of its size.
DROP TABLE alias_limit_wrapper SETTINGS max_table_size_to_drop = 1;
SELECT count() FROM alias_limit_target;

CREATE TABLE alias_limit_wrapper ENGINE = Alias('alias_limit_target');
TRUNCATE TABLE alias_limit_wrapper SETTINGS max_table_size_to_drop = 0;
SELECT count() FROM alias_limit_target;

DROP TABLE alias_limit_wrapper;
DROP TABLE alias_limit_target;
