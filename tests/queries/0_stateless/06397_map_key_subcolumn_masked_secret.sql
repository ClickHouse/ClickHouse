-- Tags: no-fasttest
-- no-fasttest: `encrypt` needs OpenSSL

-- A constant key inside a secret argument must not leak into EXPLAIN through the name of the key subcolumn.

SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_map_key_secret;
DROP TABLE IF EXISTS t_json_key_secret;

CREATE TABLE t_map_key_secret (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_map_key_secret VALUES (1, {'public': 'value'});

SELECT countIf(explain LIKE '%SUPER_SECRET_KEY%')
FROM (EXPLAIN actions = 1 SELECT count() FROM t_map_key_secret
    WHERE encrypt('aes-128-ecb', '0123456789abcdef', ifNull(m['SUPER_SECRET_KEY'], '0123456789abcdef')) != '');

CREATE TABLE t_json_key_secret (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_key_secret VALUES (1, '{"public": "value"}');

SELECT countIf(explain LIKE '%SUPER_SECRET_KEY%')
FROM (EXPLAIN actions = 1 SELECT count() FROM t_json_key_secret
    WHERE encrypt('aes-128-ecb', '0123456789abcdef', ifNull(j['SUPER_SECRET_KEY']::String, '0123456789abcdef')) != '');

DROP TABLE t_map_key_secret;
DROP TABLE t_json_key_secret;
