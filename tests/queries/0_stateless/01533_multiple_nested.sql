-- Tags: no-object-storage, no-random-merge-tree-settings, no-random-settings, no-parallel
-- no-s3 because read FileOpen metric
DROP TABLE IF EXISTS nested;

SET flatten_nested = 0;
SET use_uncompressed_cache = 0;
SET use_columns_cache = 0;
SET local_filesystem_read_method='pread';

CREATE TABLE nested
(
    col1 Nested(a UInt32, s String),
    col2 Nested(a UInt32, n Nested(s String, b UInt32)),
    col3 Nested(n1 Nested(a UInt32, b UInt32), n2 Nested(s String, t String))
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, string_serialization_version = 'with_size_stream';

INSERT INTO nested VALUES ([(1, 'q'), (2, 'w'), (3, 'e')], [(4, [('a', 5), ('s', 6), ('d', 7)])], [([(8, 9), (10, 11)], [('z', 'x'), ('c', 'v')])]);
INSERT INTO nested VALUES ([(12, 'qq')], [(4, []), (5, [('b', 6), ('n', 7)])], [([], []), ([(44, 55), (66, 77)], [])]);

OPTIMIZE TABLE nested FINAL;

SELECT 'all';
SELECT * FROM nested;
SELECT 'col1';
SELECT col1.a, col1.s FROM nested;
SELECT 'col2';
SELECT col2.a, col2.n, col2.n.s, col2.n.b FROM nested;
SELECT 'col3';
SELECT col3.n1, col3.n2, col3.n1.a, col3.n1.b, col3.n2.s, col3.n2.t FROM nested;

SELECT 'read files';

SYSTEM CLEAR MARK CACHE;
SELECT col1.a FROM nested FORMAT Null;

-- 4 files: (col1.size0, col1.a) x2
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['FileOpen'] - ProfileEvents['CreatedReadBufferDirectIOFailed']
FROM system.query_log
WHERE (type = 'QueryFinish') AND (lower(query) LIKE lower('SELECT col1.a FROM %nested%'))
    AND event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase();

SYSTEM CLEAR MARK CACHE;
SELECT col3.n2.s FROM nested FORMAT Null;

-- 8 files: (col3.size0, col3.n2.size1, col3.n2.s, col3.n2.s.size) x2
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['FileOpen'] - ProfileEvents['CreatedReadBufferDirectIOFailed']
FROM system.query_log
WHERE (type = 'QueryFinish') AND (lower(query) LIKE lower('SELECT col3.n2.s FROM %nested%'))
    AND event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase();

-- The two one-byte strings in `col3.n2.s` share a width. The layout stores it once for the granule.
CREATE TABLE nested_adaptive AS nested SETTINGS string_serialization_version = 'adaptive';
INSERT INTO nested_adaptive SELECT * FROM nested;
SYSTEM CLEAR MARK CACHE;
SELECT col3.n2.s FROM nested_adaptive SETTINGS log_comment = '01533_adaptive';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['FileOpen'] - ProfileEvents['CreatedReadBufferDirectIOFailed']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '01533_adaptive';

DROP TABLE nested_adaptive;
DROP TABLE nested;

CREATE TABLE nested
(
    id UInt32,
    col1 Nested(a UInt32, n Nested(s String, b UInt32))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO nested SELECT number, arrayMap(x -> (x, arrayMap(y -> (toString(y * x), y + x), range(number % 17))), range(number % 19)) FROM numbers(100000);
SELECT id % 10, sum(length(col1)), sumArray(arrayMap(x -> length(x), col1.n.b)) FROM nested GROUP BY id % 10;

SELECT arraySum(col1.a), arrayMap(x -> x * x * 2, col1.a) FROM nested ORDER BY id LIMIT 5;
-- Pin `optimize_read_in_order` so the test's expected row order, which relies on
-- `arrayJoin` consuming pre-sorted source rows in primary-key order, is stable.
-- See https://github.com/ClickHouse/ClickHouse/issues/82279.
SELECT untuple(arrayJoin(arrayJoin(col1.n))) FROM nested ORDER BY id LIMIT 10 OFFSET 10 SETTINGS optimize_read_in_order = 1;

DROP TABLE nested;
