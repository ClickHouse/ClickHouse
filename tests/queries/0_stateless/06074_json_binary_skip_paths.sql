-- Skipping JSON paths while reading a JSON value from a binary format (RowBinary)
-- into a JSON type that declares SKIP / SKIP REGEXP hints. The binary round-trip
-- is what makes the hints apply in the serialization of the JSON type, which is a
-- code path of its own, separate from parsing JSON text.
-- Expected behaviour per docs/reference/data-types/newjson.mdx (JSON parameters table):
--   "SKIP path.to.skip"         - the path is never stored; if it is a nested JSON
--                                 object, the whole nested object is skipped.
--   "SKIP REGEXP 'path_regexp'" - every path matching the regular expression is
--                                 never stored.
-- Every statement reads one binary-encoded JSON value into the same type
-- JSON(SKIP a, SKIP z, SKIP REGEXP '.*_tmp') and prints the decoded value.
-- Two known defects of this binary path are deliberately not asserted here, so
-- that every expected value below stays correct once they are fixed:
--   https://github.com/ClickHouse/ClickHouse/issues/125975
--     a SKIP path matches without the dot boundary, and the largest declared
--     SKIP path keeps its own subpaths.
--   https://github.com/ClickHouse/ClickHouse/issues/139378
--     SKIP REGEXP always uses a full match; the setting
--     type_json_use_partial_match_to_skip_paths_by_regexp is ignored.

-- A path that is declared in SKIP exactly is dropped, its sibling is kept.
SELECT 'exact', *
FROM format(RowBinary, 'j JSON(SKIP a, SKIP z, SKIP REGEXP ''.*_tmp'')',
    (SELECT formatRow('RowBinary', '{"a":1,"b":2}'::JSON)));

-- A subpath of a declared object path is dropped, an unrelated path is kept.
SELECT 'subpath', *
FROM format(RowBinary, 'j JSON(SKIP a, SKIP z, SKIP REGEXP ''.*_tmp'')',
    (SELECT formatRow('RowBinary', '{"a":{"b":1},"c":2}'::JSON)));

-- A path that sorts before every declared path is kept.
SELECT 'before', *
FROM format(RowBinary, 'j JSON(SKIP a, SKIP z, SKIP REGEXP ''.*_tmp'')',
    (SELECT formatRow('RowBinary', '{"Q":3}'::JSON)));

-- A path that matches the declared regular expression in full is dropped.
SELECT 'regexp', *
FROM format(RowBinary, 'j JSON(SKIP a, SKIP z, SKIP REGEXP ''.*_tmp'')',
    (SELECT formatRow('RowBinary', '{"x_tmp":4,"y":5}'::JSON)));

-- A path that matches neither a declared path nor the regular expression is kept.
SELECT 'kept', *
FROM format(RowBinary, 'j JSON(SKIP a, SKIP z, SKIP REGEXP ''.*_tmp'')',
    (SELECT formatRow('RowBinary', '{"y":5}'::JSON)));
