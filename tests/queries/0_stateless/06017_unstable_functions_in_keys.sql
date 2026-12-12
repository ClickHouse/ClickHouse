-- A deterministic function whose result for the same arguments can change with a new release or with a redefinition
-- of a user-defined object is not allowed in the keys and the skip indices of a `MergeTree` table,
-- unless `allow_unstable_functions_in_keys` is enabled.
-- `removeGarbageParametersFromURL` is a heuristic that is expected to change in new releases.
-- `test_function_deterministic(a, b)` is an executable user-defined function from `tests/config/test_function.xml`,
-- which is declared deterministic.

-- `MODIFY ORDER BY` below appends to the sorting key, which is refused when the randomized setting makes it descending.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_unstable;
DROP TABLE IF EXISTS t_stable;

SELECT 'rejected in the keys and in the skip indices';
CREATE TABLE t_unstable (url String) ENGINE = MergeTree ORDER BY removeGarbageParametersFromURL(url); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String) ENGINE = MergeTree ORDER BY (url, length(removeGarbageParametersFromURL(url))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String) ENGINE = MergeTree ORDER BY (removeGarbageParametersFromURL(url), url) PRIMARY KEY removeGarbageParametersFromURL(url); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String) ENGINE = MergeTree PARTITION BY cityHash64(removeGarbageParametersFromURL(url)) % 8 ORDER BY url; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String) ENGINE = MergeTree ORDER BY cityHash64(removeGarbageParametersFromURL(url)) SAMPLE BY cityHash64(removeGarbageParametersFromURL(url)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String, INDEX idx removeGarbageParametersFromURL(url) TYPE bloom_filter) ENGINE = MergeTree ORDER BY url; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String) ENGINE = ReplacingMergeTree ORDER BY removeGarbageParametersFromURL(url); -- { serverError BAD_ARGUMENTS }
-- A call with constant arguments is folded into a constant, but the stored definition calls it again when the table is loaded.
CREATE TABLE t_unstable (url String) ENGINE = MergeTree ORDER BY concat(url, removeGarbageParametersFromURL('https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (url String, INDEX idx concat(url, removeGarbageParametersFromURL('https://example.com/')) TYPE bloom_filter) ENGINE = MergeTree ORDER BY url; -- { serverError BAD_ARGUMENTS }

SELECT 'rejected inside a lambda';
CREATE TABLE t_unstable (urls Array(String)) ENGINE = MergeTree ORDER BY arrayMap(x -> removeGarbageParametersFromURL(x), urls); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (urls Array(String), prefix String) ENGINE = MergeTree ORDER BY arrayMap(x -> removeGarbageParametersFromURL(concat(prefix, x)), urls); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (urls Array(Array(String))) ENGINE = MergeTree ORDER BY arrayMap(x -> arrayMap(y -> removeGarbageParametersFromURL(y), x), urls); -- { serverError BAD_ARGUMENTS }

SELECT 'an executable user-defined function';
CREATE TABLE t_unstable (a UInt64) ENGINE = MergeTree ORDER BY test_function_deterministic(a, 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unstable (a UInt64, INDEX idx test_function_deterministic(a, 1) TYPE minmax) ENGINE = MergeTree ORDER BY a; -- { serverError BAD_ARGUMENTS }

SELECT 'allowed outside of the keys';
CREATE TABLE t_stable (url String, clean String MATERIALIZED removeGarbageParametersFromURL(url)) ENGINE = MergeTree ORDER BY url;
INSERT INTO t_stable VALUES ('https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e&lang=en');
SELECT clean FROM t_stable;

SELECT 'allowed with the setting';
CREATE TABLE t_unstable (url String, a UInt64, INDEX idx removeGarbageParametersFromURL(url) TYPE bloom_filter)
ENGINE = MergeTree ORDER BY (removeGarbageParametersFromURL(url), test_function_deterministic(a, 1))
SETTINGS index_granularity = 1; -- { serverError BAD_ARGUMENTS }

SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_unstable (url String, a UInt64, INDEX idx removeGarbageParametersFromURL(url) TYPE bloom_filter)
ENGINE = MergeTree ORDER BY (removeGarbageParametersFromURL(url), test_function_deterministic(a, 1))
SETTINGS index_granularity = 1;
SET allow_unstable_functions_in_keys = 0;

INSERT INTO t_unstable VALUES ('https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e&lang=en', 1), ('https://example.com/?lang=de', 2);
SELECT url, a FROM t_unstable ORDER BY ALL;

SELECT 'an existing table is loaded and altered';
DETACH TABLE t_unstable;
ATTACH TABLE t_unstable;
ALTER TABLE t_unstable ADD COLUMN b UInt8;
ALTER TABLE t_unstable ADD INDEX idx_b b TYPE minmax;
ALTER TABLE t_unstable MODIFY COMMENT 'a table with unstable functions in its keys';
SELECT url, a, b FROM t_unstable WHERE removeGarbageParametersFromURL(url) = 'https://example.com/?lang=en';

SELECT 'a new use is rejected in ALTER';
ALTER TABLE t_unstable ADD INDEX idx_length length(removeGarbageParametersFromURL(url)) TYPE minmax; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_stable ADD INDEX idx removeGarbageParametersFromURL(url) TYPE bloom_filter; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_stable ADD COLUMN other String, MODIFY ORDER BY (url, removeGarbageParametersFromURL(other)); -- { serverError BAD_ARGUMENTS }

SET allow_unstable_functions_in_keys = 1;
ALTER TABLE t_stable ADD INDEX idx removeGarbageParametersFromURL(url) TYPE bloom_filter;
ALTER TABLE t_stable ADD COLUMN other String, MODIFY ORDER BY (url, removeGarbageParametersFromURL(other));
SET allow_unstable_functions_in_keys = 0;

SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_stable';
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_stable';

DROP TABLE t_unstable;
DROP TABLE t_stable;
