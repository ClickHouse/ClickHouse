-- A view keeps the `USING KEY` semantics of a recursive CTE, and `<cte_name>_settled` is not
-- qualified with the current database when the view is created.

SET allow_experimental_keyed_recursive_cte = 1;

DROP VIEW IF EXISTS keyed_view_latest;
DROP VIEW IF EXISTS keyed_view_settled;

-- Every step replaces the row of the single key, so only the last one is left.
CREATE VIEW keyed_view_latest AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k, toUInt64(0) AS c
    UNION ALL
    SELECT k, c + 1 FROM t WHERE c < 3
)
SELECT * FROM t;

SELECT * FROM keyed_view_latest ORDER BY ALL;

CREATE VIEW keyed_view_settled AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k) FROM t;

SELECT * FROM keyed_view_settled;

DROP VIEW keyed_view_latest;
DROP VIEW keyed_view_settled;
