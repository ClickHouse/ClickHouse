-- https://github.com/ClickHouse/ClickHouse/issues/143569
-- A CTE in the subquery of a table `TTL` is not a dependency on a table with the same name.

SET check_referential_table_dependencies = 1;

DROP TABLE IF EXISTS t_ttl_cte;
DROP TABLE IF EXISTS t_ttl_cte_dep;

CREATE TABLE t_ttl_cte_dep (v UInt64) ENGINE = Memory;
CREATE TABLE t_ttl_cte (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
TTL d WHERE v IN (WITH t_ttl_cte_dep AS (SELECT toUInt64(100) AS v) SELECT v FROM t_ttl_cte_dep);

DROP TABLE t_ttl_cte_dep;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_ttl_cte_dep';

DROP TABLE t_ttl_cte;

-- The body of a CTE named like a table reads the table, which stays a dependency.
CREATE TABLE t_ttl_cte_dep (v UInt64) ENGINE = Memory;
CREATE TABLE t_ttl_cte (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
TTL d WHERE v IN (WITH t_ttl_cte_dep AS (SELECT v FROM t_ttl_cte_dep) SELECT v FROM t_ttl_cte_dep);

DROP TABLE t_ttl_cte_dep; -- { serverError HAVE_DEPENDENT_OBJECTS }

DROP TABLE t_ttl_cte;
DROP TABLE t_ttl_cte_dep;
