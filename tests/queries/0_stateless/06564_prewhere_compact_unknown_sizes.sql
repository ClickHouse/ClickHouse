SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, move_all_conditions_to_prewhere = 1;
SET enable_multiple_prewhere_read_steps = 1;
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1, min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS compact_filters;
CREATE TABLE compact_filters
(
    activity_id Int64 STATISTICS(uniq),
    event JSON(typed String),
    payload String,
    t Tuple(flag UInt8, unused FixedString(256))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000,
    write_marks_for_substreams_in_compact_parts = 1;

INSERT INTO compact_filters
SELECT 1 + 2 * (number % 10), '{"code":"abc","typed":"abc"}', repeat('x', 256), tuple(1, toFixedString('x', 256))
FROM numbers(1000);

-- Statistics put `activity_id = 12` at 10%, while both `JSON` paths get the default 1%.
-- The narrow filter rejects every row, so reading either path first is wasteful.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE event.code = 'missing' AND activity_id = 12)
WHERE explain LIKE '%Prewhere filter column:%activity_id%event.code%';

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE event.typed = 'missing' AND activity_id = 12)
WHERE explain LIKE '%Prewhere filter column:%activity_id%event.typed%';

SELECT count() FROM compact_filters WHERE event.code = 'abc' AND activity_id = 3;

-- The wider predicate still wins when the narrow filter rejects only 10% of rows.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE activity_id != 3 AND event.typed = 'missing')
WHERE explain LIKE '%Prewhere filter column:%event.typed%activity_id%';

-- `t.flag` reads one byte independently of the rest of the tuple.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE activity_id = 3 AND t.flag = 2)
WHERE explain LIKE '%Prewhere filter column:%t.flag%activity_id%';

-- Without measured sizes the movement limit still counts columns.
SET move_all_conditions_to_prewhere = 0;
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE payload = 'missing' AND activity_id = 12)
WHERE explain LIKE '%Prewhere filter column:%activity_id%' AND explain NOT LIKE '%payload%';

-- Without statistics an unknown string size must not make it cheaper than the numeric column.
SET move_all_conditions_to_prewhere = 1, use_statistics = 0;
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM compact_filters WHERE activity_id > 100 AND payload > '100')
WHERE explain LIKE '%Prewhere filter column:%activity_id%payload%';

DROP TABLE compact_filters;

-- An added column in an existing `Wide` part has no stored bytes.
DROP TABLE IF EXISTS wide_filters;
CREATE TABLE wide_filters (marker UInt8, payload String CODEC(LZ4))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO wide_filters SELECT 1, repeat('x', 256) FROM numbers(1000);
ALTER TABLE wide_filters ADD COLUMN added UInt64 DEFAULT 0;

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM wide_filters WHERE added > 100 AND payload > '100')
WHERE explain LIKE '%Prewhere filter column:%added%payload%';

DROP TABLE wide_filters;
