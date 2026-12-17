-- Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree
-- The UNIQUE KEY probe skips a part whose SST key range misses the batch's [min, max] keys; `out_of_range` counts the skipped (key, part) pairs.
-- Red if a part whose range misses the batch is probed (`out_of_range` lines), or a part whose range meets it is skipped, edges included (`duplicated` lines).
-- no-fasttest: the dense-index SST needs RocksDB. no-ordinary-database, no-replicated-database, no-shared-merge-tree: UNIQUE KEY is plain MergeTree only.

SET enable_unique_key = 1;
-- The probe's ProfileEvents are read from each INSERT's query_log row, which an async flush would not carry.
SET async_insert = 0;

DROP TABLE IF EXISTS uk_range_prune;
CREATE TABLE uk_range_prune (id UInt32, v String)
ENGINE = MergeTree ORDER BY id UNIQUE KEY (id);
-- Keeps one part per insert, so each part keeps its own key range.
SYSTEM STOP MERGES uk_range_prune;

-- Three parts with disjoint key ranges: [1, 10], [101, 110], [201, 210].
INSERT INTO uk_range_prune SELECT number + 1, 'init' FROM numbers(10);
INSERT INTO uk_range_prune SELECT number + 101, 'init' FROM numbers(10);
INSERT INTO uk_range_prune SELECT number + 201, 'init' FROM numbers(10);

-- 1. Re-insert a key of the last part: it is out of range in the other parts on their first probe, as a reader knows its range from its open.
INSERT INTO uk_range_prune SETTINGS log_comment = 'uk_range_prune_reinsert_1' VALUES (205, 'reinsert');

-- 2. A part's exact max and min key: the key is checked in that part and out of range in the others.
INSERT INTO uk_range_prune SETTINGS log_comment = 'uk_range_prune_max_edge' VALUES (10, 'edge');
INSERT INTO uk_range_prune SETTINGS log_comment = 'uk_range_prune_min_edge' VALUES (101, 'edge');

-- 3. An unsorted batch: its bounds are its min and max keys, [1, 301], which meet every part's range, so every part is probed and 1 is found.
INSERT INTO uk_range_prune SETTINGS log_comment = 'uk_range_prune_all' VALUES (301, 'all'), (1, 'all'), (150, 'all');

-- 4. A batch above every part's range, [1, 301] included: both keys are out of range in all seven parts.
INSERT INTO uk_range_prune SETTINGS log_comment = 'uk_range_prune_above_all' VALUES (401, 'above'), (402, 'above');

SELECT 'rows', count(), uniqExact(id) FROM uk_range_prune;
SELECT 'duplicated', id FROM uk_range_prune GROUP BY id HAVING count() > 1 ORDER BY id;
SELECT id, v FROM uk_range_prune WHERE v != 'init' ORDER BY id;

-- 5. String keys compare as unsigned bytes: 'ab' sorts before its extension 'abc', and 'é' (0xC3 0xA9) between 'z' and 0xFF.
DROP TABLE IF EXISTS uk_range_prune_str;
CREATE TABLE uk_range_prune_str (k String, v String)
ENGINE = MergeTree ORDER BY k UNIQUE KEY (k);
SYSTEM STOP MERGES uk_range_prune_str;

INSERT INTO uk_range_prune_str VALUES ('a', 'init'), ('ab', 'init');
INSERT INTO uk_range_prune_str VALUES ('abc', 'init'), ('b', 'init');
INSERT INTO uk_range_prune_str VALUES ('z', 'init'), ('é', 'init'), (unhex('FF'), 'init');

INSERT INTO uk_range_prune_str SETTINGS log_comment = 'uk_range_prune_str_prefix_max_edge' VALUES ('ab', 'edge');
INSERT INTO uk_range_prune_str SETTINGS log_comment = 'uk_range_prune_str_extension_min_edge' VALUES ('abc', 'edge');
INSERT INTO uk_range_prune_str SETTINGS log_comment = 'uk_range_prune_str_high_byte' VALUES ('é', 'high');

SELECT 'str_rows', count(), uniqExact(k) FROM uk_range_prune_str;
SELECT 'str_duplicated', hex(k) FROM uk_range_prune_str GROUP BY k HAVING count() > 1 ORDER BY k;
SELECT hex(k), v FROM uk_range_prune_str WHERE v != 'init' ORDER BY k;

SYSTEM FLUSH LOGS query_log;

SELECT 'out_of_range', replaceOne(log_comment, 'uk_range_prune_', ''), ProfileEvents['UniqueKeyProbeKeysOutOfRange']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND log_comment IN ('uk_range_prune_reinsert_1', 'uk_range_prune_max_edge', 'uk_range_prune_min_edge', 'uk_range_prune_all', 'uk_range_prune_above_all',
                        'uk_range_prune_str_prefix_max_edge', 'uk_range_prune_str_extension_min_edge', 'uk_range_prune_str_high_byte')
ORDER BY event_time_microseconds;

DROP TABLE uk_range_prune;
DROP TABLE uk_range_prune_str;
