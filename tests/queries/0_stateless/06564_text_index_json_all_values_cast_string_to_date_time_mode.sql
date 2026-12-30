-- `equals` reads a string constant compared with a `DateTime` with `cast_string_to_date_time_mode`. A `JSONAllValues` text index
-- must read it in the same way, whatever `date_time_input_format` is, otherwise it skips granules with matching rows.

SET session_timezone = 'UTC';
SET use_skip_indexes = 1;
SET cast_string_to_date_time_mode = 'best_effort';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    j JSON(v Variant(DateTime, String)),
    INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO tab VALUES
    (1, '{"ts": "2024-05-06 07:08:09"}'),
    (2, '{"v": "2024-05-06 07:08:09"}'),
    (3, '{"ts": "2025-01-01 00:00:00", "v": "2025-01-01 00:00:00"}');

SELECT id, dynamicType(j.ts), variantType(j.v) FROM tab ORDER BY id;

SELECT 'date_time_input_format = basic';
SELECT id FROM tab WHERE j.ts = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'basic';
SELECT id FROM tab WHERE j.v = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'basic';
SELECT id FROM tab WHERE j.ts = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'basic', use_skip_indexes = 0;
SELECT id FROM tab WHERE j.v = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'basic', use_skip_indexes = 0;

SELECT 'date_time_input_format = best_effort';
SELECT id FROM tab WHERE j.ts = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'best_effort';
SELECT id FROM tab WHERE j.v = '2024-05-06T07:08:09Z' SETTINGS date_time_input_format = 'best_effort';

DROP TABLE tab;
