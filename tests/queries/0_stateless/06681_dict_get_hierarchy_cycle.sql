-- https://github.com/ClickHouse/ClickHouse/issues/144903
-- The hierarchy of a key in a parent cycle must not depend on the keys before it in the block.

DROP DICTIONARY IF EXISTS d_cycle_flat;
DROP DICTIONARY IF EXISTS d_cycle_hashed;
DROP TABLE IF EXISTS t_cycle_src;

CREATE TABLE t_cycle_src (id UInt64, parent_id UInt64) ENGINE = Memory;
INSERT INTO t_cycle_src VALUES (11, 22), (22, 11), (33, 11);

CREATE DICTIONARY d_cycle_flat (id UInt64, parent_id UInt64 HIERARCHICAL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_cycle_src')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY d_cycle_hashed (id UInt64, parent_id UInt64 HIERARCHICAL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_cycle_src')) LAYOUT(HASHED()) LIFETIME(0);

SELECT arrayMap(x -> dictGetHierarchy('d_cycle_flat', x), materialize([toUInt64(22)]));
SELECT arrayMap(x -> dictGetHierarchy('d_cycle_flat', x), materialize([toUInt64(11), 22]));
SELECT arrayMap(x -> dictGetHierarchy('d_cycle_flat', x), materialize([toUInt64(33), 22, 11]));
SELECT arrayMap(x -> dictIsIn('d_cycle_flat', x, toUInt64(11)), materialize([toUInt64(11), 22]));
SELECT arrayMap(x -> dictGetHierarchy('d_cycle_hashed', x), materialize([toUInt64(11), 22]));
SELECT arrayMap(x -> dictIsIn('d_cycle_hashed', x, toUInt64(11)), materialize([toUInt64(11), 22]));

DROP DICTIONARY d_cycle_flat;
DROP DICTIONARY d_cycle_hashed;
DROP TABLE t_cycle_src;
