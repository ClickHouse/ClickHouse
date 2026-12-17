SET enable_materialized_cte = 1;
SET analyzer_inline_views = 0;
-- Keep the sets on the runtime path. A `PREWHERE` on `Memory` builds them in place.
SET rewrite_in_to_join = 0;
SET optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_view_set_gate;
CREATE TABLE t_view_set_gate (x UInt64) ENGINE = Memory;
INSERT INTO t_view_set_gate SELECT number FROM numbers(5);

-- Only the separately planned `view` can materialize `m`. Both readers need the same UUIDs.
SELECT count(), sum(x)
FROM (SELECT x FROM t_view_set_gate)
WHERE x IN
(
    SELECT x FROM view(
        WITH m AS MATERIALIZED (SELECT number AS x, generateUUIDv4() AS u FROM numbers(3))
        SELECT a.x AS x FROM m AS a INNER JOIN m AS b ON a.u = b.u
    )
);

-- The outer `m` gates the main query, both `UNION ALL` branches and the nested `IN`.
-- The unrelated `m` inside `view` still needs its own gate.
WITH m AS MATERIALIZED (SELECT x FROM t_view_set_gate)
SELECT count(), sum(x) FROM m
WHERE x IN
(
    SELECT x FROM view(
        WITH m AS MATERIALIZED (SELECT number AS x FROM numbers(3))
        SELECT x FROM m WHERE x IN (SELECT x FROM m)
    )
    WHERE x IN (SELECT x FROM m WHERE x > 0)
    UNION ALL
    SELECT x FROM m WHERE x = 4
);

-- Both writers depend on `base`. Neither writer's runtime set may take its gate.
SELECT count(), sum(x) FROM t_view_set_gate
WHERE x IN
(
    SELECT x FROM view(
        WITH
            base AS MATERIALIZED (SELECT x FROM t_view_set_gate WHERE x < 3),
            lo AS MATERIALIZED (SELECT x FROM t_view_set_gate WHERE x IN (SELECT x FROM base WHERE x < 2)),
            hi AS MATERIALIZED (SELECT x FROM t_view_set_gate WHERE x IN (SELECT x FROM base WHERE x > 0))
        SELECT a.x + b.x AS x FROM lo AS a CROSS JOIN hi AS b
        WHERE a.x IN (SELECT x FROM lo) AND b.x IN (SELECT x FROM hi)
    )
);

DROP TABLE t_view_set_gate;
