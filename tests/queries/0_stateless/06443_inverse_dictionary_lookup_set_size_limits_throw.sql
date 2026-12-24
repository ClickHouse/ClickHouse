-- Tags: no-parallel-replicas
-- no-parallel-replicas: Dictionary is not available on parallel-replica workers.

-- With `max_rows_in_set` or `max_bytes_in_set` and the default `set_overflow_mode = 'throw'`,
-- `optimize_inverse_dictionary_lookup` must not build an `IN` set that the original `dictGet` does not need.

SET enable_analyzer = 1;
SET optimize_inverse_dictionary_lookup = 1;

DROP DICTIONARY IF EXISTS dict_06443;
DROP TABLE IF EXISTS ref_06443;
DROP TABLE IF EXISTS t_06443;

CREATE TABLE t_06443 (id UInt64) ENGINE = Memory;
INSERT INTO t_06443 VALUES (1), (2), (3);
CREATE TABLE ref_06443 (id UInt64, attr String) ENGINE = Memory;
INSERT INTO ref_06443 VALUES (1, 'a'), (2, 'a'), (3, 'b');
CREATE DICTIONARY dict_06443 (id UInt64, attr String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'ref_06443')) LAYOUT(FLAT()) LIFETIME(0);

SELECT id, dictGet('dict_06443', 'attr', id) > '' AS p FROM t_06443 ORDER BY id SETTINGS max_rows_in_set = 1;
SELECT id FROM t_06443 WHERE dictGet('dict_06443', 'attr', id) = 'a' ORDER BY id SETTINGS max_rows_in_set = 1;
SELECT id FROM t_06443 WHERE dictGet('dict_06443', 'attr', id) > 'a' ORDER BY id SETTINGS max_bytes_in_set = 1;

DROP DICTIONARY dict_06443;
DROP TABLE ref_06443;
DROP TABLE t_06443;
