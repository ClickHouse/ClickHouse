-- Tags: no-fasttest
-- Masked secret literals must not leak into rewritten Map subcolumn names (requires OpenSSL `encrypt`).
SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET format_display_secrets_in_show_and_select = 0;

DROP TABLE IF EXISTS t_ki_secret;
CREATE TABLE t_ki_secret (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;
INSERT INTO t_ki_secret VALUES (1, {'SUPER_SECRET': '0123456789abcdef'});
SELECT count() FROM (EXPLAIN QUERY TREE SELECT encrypt('aes-128-ecb', 'data', m['SUPER_SECRET']) FROM t_ki_secret)
WHERE explain LIKE '%SUPER_SECRET%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT encrypt('aes-128-ecb', 'data', leftPad(toString(mapContains(m, 'SUPER_SECRET')), 16, '*')) FROM t_ki_secret)
WHERE explain LIKE '%SUPER_SECRET%';
DROP TABLE t_ki_secret;
