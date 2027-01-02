-- `optimize_inverse_dictionary_lookup` must not build an `IN (subquery)` inside the expression of an ALIAS column.

SET optimize_inverse_dictionary_lookup = 1;

DROP TABLE IF EXISTS t_alias_dict;
DROP DICTIONARY IF EXISTS d_alias_dict;
DROP TABLE IF EXISTS d_alias_dict_source;

CREATE TABLE d_alias_dict_source (id UInt64, f Float64) ENGINE = Memory;
INSERT INTO d_alias_dict_source VALUES (1, 1), (2, 2), (3, 1);
CREATE DICTIONARY d_alias_dict (id UInt64, f Float64)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'd_alias_dict_source')) LAYOUT(HASHED()) LIFETIME(0);

CREATE TABLE t_alias_dict
(
    id UInt64,
    eq UInt8 ALIAS dictGet('d_alias_dict', 'f', id) = 1,
    gt UInt8 ALIAS dictGet('d_alias_dict', 'f', id) > 1,
    in_set UInt8 ALIAS dictGet('d_alias_dict', 'f', id) IN (2, 3)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_dict VALUES (1), (2), (3), (4);

SELECT id, eq, gt, in_set FROM t_alias_dict ORDER BY id;
SELECT id FROM t_alias_dict WHERE eq ORDER BY id;
SELECT id FROM t_alias_dict PREWHERE gt ORDER BY id;

ALTER TABLE t_alias_dict DELETE WHERE eq SETTINGS mutations_sync = 2;
SELECT id FROM t_alias_dict ORDER BY id;

DROP TABLE t_alias_dict;
DROP DICTIONARY d_alias_dict;
DROP TABLE d_alias_dict_source;
