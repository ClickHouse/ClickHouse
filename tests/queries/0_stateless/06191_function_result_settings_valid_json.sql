-- Tags: no-fasttest
-- no-fasttest: compares both JSON parsers, and the Fast test build has no rapidjson

-- The parsers of `allow_simdjson` accept another nesting depth, so a skip index on `isValidJSON` must not be used by a session
-- that changes it. The full scan runs first: the query condition cache would otherwise give it the granules the query with the
-- index selected.

DROP TABLE IF EXISTS t_valid_json;
CREATE TABLE t_valid_json (s String, INDEX idx isValidJSON(s) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_valid_json SELECT concat(repeat('[', 2000), '1', repeat(']', 2000));

SET allow_simdjson = 0;
SELECT 'valid json expected', count() FROM t_valid_json WHERE isValidJSON(s) = 1 SETTINGS use_skip_indexes = 0;
SELECT 'valid json', count() FROM t_valid_json WHERE isValidJSON(s) = 1;

DROP TABLE t_valid_json;
