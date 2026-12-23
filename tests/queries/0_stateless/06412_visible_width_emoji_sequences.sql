-- `visibleWidth`, the `Pretty` and `Vertical` formats, `EXPLAIN PLAN tree = 1` and `FORMAT Chart` count a
-- character as a terminal draws it: an emoji with its modifiers, variation selectors and the pictographs joined
-- to it by ZERO WIDTH JOINERs, a letter with its combining marks, a pair of regional indicators (a flag).
-- They never cut a character apart either. See https://github.com/ClickHouse/ClickHouse/issues/50458

-- `name` lists the code points of `s`; `code_points` checks that none of the invisible ones got lost.
CREATE TABLE strings (n UInt8, name String, s String) ENGINE = Memory;
INSERT INTO strings VALUES
    (1, '1F926 1F3FC 200D 2642 FE0F', '🤦🏼‍♂️'),
    (2, '1F468 200D 1F469 200D 1F467 200D 1F466', '👨‍👩‍👧‍👦'),
    (3, '1F9D1 1F3FD 200D 1F91D 200D 1F9D1 1F3FB', '🧑🏽‍🤝‍🧑🏻'),
    (4, '1F44D 1F3FD', '👍🏽'),
    (5, '270C 1F3FD', '✌🏽'),
    (6, '1F9D1 200D 1F4BB', '🧑‍💻'),
    (7, '1F3F3 FE0F 200D 1F308', '🏳️‍🌈'),
    (8, '2764 FE0F 200D 1F525', '❤️‍🔥'),
    (9, '1F43B 200D 2744 FE0F', '🐻‍❄️'),
    (10, '2764 FE0F', '❤️'),
    (11, '2642 FE0F', '♂️'),
    (12, '270C FE0F', '✌️'),
    (13, '31 FE0F 20E3', '1️⃣'),
    (14, '23 FE0F 20E3', '#️⃣'),
    (15, '1F1FA 1F1F8', '🇺🇸'),
    (16, '1F3F4 E0067 E0062 E0065 E006E E0067 E007F', '🏴󠁧󠁢󠁥󠁮󠁧󠁿'),
    (17, '1F600', '😀'),
    (18, '1F3FC', '🏼'),
    (19, '61 200D 62', 'a‍b'),
    (20, '915 94D 200D 937', 'क्‍ष'),
    (21, '4E2D 200D 1F600', '中‍😀'),
    (22, '1F600 200D 61', '😀‍a'),
    (23, '61 1F3FC', 'a🏼'),
    (24, '1F600 200B 1F3FC', '😀​🏼'),
    (25, '1F600 A 1F3FC', '😀\n🏼'),
    (26, '78 FE0F', 'x️'),
    (27, '263A FE0E', '☺︎'),
    (28, '2764', '❤'),
    (29, '231A FE0E', '⌚︎'),
    (30, '31 20E3', '1⃣'),
    (31, '1F1FA 1F1F8 1F1F7 1F1FA 1F1F8', '🇺🇸🇷🇺🇸'),
    (32, '1F469 200D 200D 1F4BB', '👩‍‍💻'),
    (33, '1F600 93E 200D 1F600', '😀ा‍😀'),
    (34, '1F1E6 308 1F1E6', '🇦̈🇦'),
    (35, '31 301 FE0F', '1́️'),
    (36, '2665 308 FE0F', '♥̈️'),
    (37, '1F600 BBE 200D 1F600', '😀ா‍😀'),
    (38, '1F600 1161 200D 1F600', '😀ᅡ‍😀'),
    (39, 'A9 200D 2665 FE0F', '©‍♥️'),
    (40, '1F6D1 FF9E 200D 1F6D1', '🛑ﾞ‍🛑'),
    (41, '1F6D1 200C 200D 1F6D1', '🛑‌‍🛑'),
    (42, '2764 FE0E 200D 1F525', '❤︎‍🔥'),
    (43, '26FD 1F3FD', '⛽🏽'),
    (44, '1F44D 301 1F3FD', '👍́🏽'),
    (45, '1F469 200D 2695 FE0E', '👩‍⚕︎'),
    (46, '00A9 200D 231A FE0E', '©‍⌚︎'),
    (47, '270C FE0F 1F3FD', '✌️🏽');

SELECT n, name, lengthUTF8(s) = length(splitByChar(' ', name)) AS code_points, visibleWidth(s) FROM strings ORDER BY n;

-- The same widths through the serialization of the other types.
SELECT
    countIf(visibleWidth(s) != visibleWidth(toNullable(s))),
    countIf(visibleWidth(s) != visibleWidth(toLowCardinality(s))),
    countIf(visibleWidth(s) != visibleWidth(toFixedString(s, 64)))
FROM strings;

-- A color change inside an emoji does not change its width.
SELECT visibleWidth(concat('❤', '\x1b[31m', unhex('EFB88F'), '\x1b[0m'));

-- Alignment, and a value cut to 3 columns: `❤️1️⃣` keeps `❤️` whole and drops the keycap whole.
SELECT * FROM values('s String', ('🤦🏼‍♂️🤦🏼‍♂️'), ('abcd'), ('❤️1️⃣')) FORMAT PrettyCompactMonoBlock;
SELECT * FROM values('s String', ('🤦🏼‍♂️🤦🏼‍♂️'), ('abcd'), ('❤️1️⃣')) FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 3;
-- A value is measured on its first bytes when it is long; a character of many bytes is still measured whole.
SELECT * FROM values('s String', ('🤦🏼‍♂️🤦🏼‍♂️'), ('abcd'), ('❤️1️⃣')) FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 3, output_format_pretty_multiline_fields = 0;
SELECT repeat('👨‍👩‍👧‍👦', 8) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 10;
SELECT repeat('👨‍👩‍👧‍👦', 8) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 10, output_format_pretty_multiline_fields = 0;
-- A single-line value is cut to `output_format_pretty_max_value_width` when the column is padded to fewer columns.
SELECT repeat('👍🏽', 5) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_column_pad_width = 3, output_format_pretty_max_value_width = 4, output_format_pretty_multiline_fields = 0;
SELECT repeat('a', 200) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_column_pad_width = 3, output_format_pretty_max_value_width = 20, output_format_pretty_multiline_fields = 0;
SELECT repeat('👩🏻‍❤️‍💋‍👩🏼', 9) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 16, output_format_pretty_multiline_fields = 0;
-- A color change that the measured prefix of a long value splits is not measured as text.
SELECT concat(repeat('\x1b[31m', 4), 'a', repeat('\x1b[38;2;255;127;0m', 6), '\x1b[0m') AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 5, output_format_pretty_multiline_fields = 0;
-- A first line wider than the limit still makes the value multi-line, so the table falls back to `Vertical`.
SELECT 'abcdef\nx' AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_fallback_to_vertical = 1, output_format_pretty_fallback_to_vertical_min_columns = 1, output_format_pretty_fallback_to_vertical_min_table_width = 100, output_format_pretty_multiline_fields = 1, output_format_pretty_max_value_width = 4, output_format_pretty_row_numbers = 0, output_format_pretty_color = 0;
-- A line feed beyond the measured bytes also makes the table fall back to `Vertical`.
SELECT concat(repeat('a', 65), '\nx') AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_fallback_to_vertical = 1, output_format_pretty_fallback_to_vertical_min_columns = 1, output_format_pretty_fallback_to_vertical_min_table_width = 100, output_format_pretty_multiline_fields = 1, output_format_pretty_max_value_width = 1, output_format_pretty_color = 0, output_format_pretty_row_numbers = 0;
-- A pictograph in text presentation is not joined, so the cut keeps the emoji before it.
SELECT '👩‍⚕︎' AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 2, output_format_pretty_color = 0, output_format_pretty_row_numbers = 0, output_format_pretty_fallback_to_vertical = 0;
-- An escape that does not start a color change is displayed as a Control Picture of one column, and the value is cut.
SELECT concat('abcde', repeat('\x1b', 8)) AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_column_pad_width = 3, output_format_pretty_max_value_width = 7, output_format_pretty_multiline_fields = 0, output_format_pretty_display_control_characters = 1, output_format_pretty_color = 0, output_format_pretty_row_numbers = 0, output_format_pretty_fallback_to_vertical = 0;
-- Color changes do not count to the bytes that are measured, so a value after many of them is still cut.
SELECT concat(repeat('\x1b[00m', 26), 'abc') AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 2, output_format_pretty_multiline_fields = 0, output_format_pretty_fallback_to_vertical = 0, output_format_pretty_row_numbers = 0, output_format_pretty_color = 0;
-- A color change between a pictograph and its text presentation selector does not join the pictograph.
SELECT visibleWidth(concat('👩‍⚕', '\x1b[31m', unhex('EFB88E'), '\x1b[0m'));
SELECT concat('👩‍⚕', '\x1b[31m', unhex('EFB88E'), '\x1b[0m') AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 2, output_format_pretty_color = 0, output_format_pretty_row_numbers = 0, output_format_pretty_fallback_to_vertical = 0;
-- A stray continuation byte after the measured bytes does not cut the color change before it.
SELECT concat('a', repeat(unhex('E2808B'), 53), '\x1b[00000000m', unhex('80')) AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 4, output_format_pretty_multiline_fields = 0, output_format_pretty_display_control_characters = 1, output_format_pretty_fallback_to_vertical = 0, output_format_pretty_row_numbers = 0, output_format_pretty_color = 0;
-- Combining marks beyond the measured bytes are not cut, and the measured bytes end on a whole code point.
SELECT concat('a', repeat('\xE2\x83\x9D', 2), repeat('\xCC\x81', 30)) AS s, 1 AS n FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_color = 0, output_format_pretty_row_numbers = 0, output_format_pretty_display_control_characters = 1, output_format_pretty_max_value_width = 1, output_format_pretty_multiline_fields = 0;
-- An escape that does not start a color change is text, and it is cut.
SELECT concat('\x1b[', repeat('0', 160), 'x') AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 4, output_format_pretty_multiline_fields = 0;
-- The same in a later line of a value with many lines: the lines are measured separately.
SELECT concat('abcd\n', repeat('👨‍👩‍👧‍👦', 8)) AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 10;
-- A later line is measured too when an earlier one is short in columns but long in bytes.
SELECT concat(repeat('👨‍👩‍👧‍👦', 2), '\nabcdefghij') AS s, 1 AS x FORMAT PrettyCompactMonoBlock SETTINGS output_format_pretty_max_value_width = 10;

-- A long column name is cut in the middle between two characters.
SELECT 1 AS `👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽` FORMAT PrettyCompactMonoBlock;
SELECT 1 AS `👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽👍🏽` FORMAT Vertical;

-- `EXPLAIN PLAN tree = 1`: every line of a box is as wide as its border. A distributed plan and parallel replicas
-- change the boxes.
SET make_distributed_plan = 0, enable_parallel_replicas = 0;
SELECT min(w) = max(w) FROM
(
    SELECT visibleWidth(explain) AS w
    FROM (EXPLAIN PLAN tree = 1 SELECT sum(number) OVER (ORDER BY `👍🏽`) FROM (SELECT number, number AS `👍🏽` FROM numbers(3)))
    WHERE match(explain, '^[┌│├└]')
);
EXPLAIN PLAN tree = 1 SELECT sum(number) OVER (ORDER BY `👍🏽`) FROM (SELECT number, number AS `👍🏽` FROM numbers(3)) FORMAT TSVRaw;

-- The labels of a chart are right-aligned to the axis. A label loses its ZERO WIDTH JOINERs before it is drawn.
SELECT arrayJoin(['👍🏽', '✌🏽', '🤦🏼‍♂️', 'ab']) AS x, 1 AS y
FORMAT Chart SETTINGS chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 30, chart_text_height = 6;

DROP TABLE strings;
