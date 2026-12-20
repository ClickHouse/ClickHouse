-- `EXPLAIN PLAN tree = 1` wraps the text of a step box to 40 display columns: a line is broken after the
-- last space that fits, and the spaces at a break are dropped, so a continued line never starts with one.
-- See the section "Query fragment tree" of docs/reference/statements/explain.mdx and the comment on
-- `TextCanvas::wrapToWidth` in src/Processors/QueryPlan/Fragments/TextCanvas.h.
--
-- The description of the `Window` and of the `Sorting` step quotes the window as it was written, so
-- `identifier_of_exactly_forty_columns_wide` is a token of exactly 40 columns in both texts: the line
-- before it is broken after `BY`, the token then fills a line of its own, and the next line starts with
-- `ASC')`, without the space at which the text was broken.
--
-- The query is only explained, never executed.

-- A distributed plan is drawn with a frame and with exchange edges, and parallel replicas replace the read
-- step: both change the boxes. `enable_parallel_replicas` is 1 in the configuration of the test server, and
-- the test harness randomizes it.
SET make_distributed_plan = 0, enable_parallel_replicas = 0;
-- The step description, which carries the window name, is truncated to this many bytes.
SET query_plan_max_step_description_length = 500;

-- `TSVRaw`: the escaping of `TabSeparated` would print the quotes of the window name as `\'`, which adds a
-- column to every line of the drawing that holds one.
EXPLAIN PLAN tree = 1
SELECT sum(number) OVER (ORDER BY identifier_of_exactly_forty_columns_wide)
FROM (SELECT number, number AS identifier_of_exactly_forty_columns_wide FROM numbers(3))
FORMAT TSVRaw;
