-- A field of a lambda argument (`z.v` in `arrayExists(z -> z.v = 'a', arr)`) is resolved through the argument,
-- even when the table has an `ALIAS` column literally named `z.v`. The expansion of `ALIAS` columns in a row
-- policy applied at the read of a `Merge` child must keep that binding: otherwise the policy compares the
-- `ALIAS` column instead and admits rows it forbids.

DROP TABLE IF EXISTS m_05961;
DROP TABLE IF EXISTS t_05961;

CREATE TABLE t_05961
(
    tenant String,
    arr Array(Tuple(v String)),
    `z.v` String ALIAS tenant
) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05961 (tenant, arr) VALUES ('a', [tuple('b')]), ('c', [tuple('a')]);

CREATE TABLE m_05961 (tenant String, arr Array(Tuple(v String)))
ENGINE = Merge(currentDatabase(), '^t_05961$');

CREATE ROW POLICY p_05961 ON t_05961 USING arrayExists(z -> z.v = 'a', arr) TO ALL;

SELECT 'direct', tenant FROM t_05961 ORDER BY tenant;
SELECT 'merge', tenant FROM m_05961 ORDER BY tenant;

DROP ROW POLICY p_05961 ON t_05961;
DROP TABLE m_05961;
DROP TABLE t_05961;
