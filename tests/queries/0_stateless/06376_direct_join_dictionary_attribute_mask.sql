SET join_algorithm = 'direct', enable_parallel_replicas = 0, join_use_nulls = 0;
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0;

CREATE TABLE src (k String, v String, n Nullable(Int32)) ENGINE = Memory;
INSERT INTO src VALUES ('', 'empty', 1), ('a', 'present', NULL);
CREATE DICTIONARY by_key (k String, v String DEFAULT 'custom', n Nullable(Int32) DEFAULT 42)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE DICTIONARY by_index (k String, v String DEFAULT 'custom', n Nullable(Int32) DEFAULT 42)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(COMPLEX_KEY_HASHED_ARRAY()) LIFETIME(0);

-- A stored `NULL` is a match. Missing and `NULL` keys get type defaults even though the
-- unwrapped `NULL` key is the empty string and the dictionary has its own defaults.
CREATE TABLE probe (k Nullable(String)) ENGINE = Memory;
INSERT INTO probe VALUES (''), ('a'), ('b'), (NULL);
SELECT p.k, d.v, d.n, count()
FROM (SELECT k FROM probe ARRAY JOIN range(3) AS r) AS p LEFT ANY JOIN by_key AS d ON p.k = d.k
GROUP BY p.k, d.v, d.n ORDER BY p.k NULLS LAST;

SELECT p.k, d.v, d.n FROM probe AS p LEFT ANY JOIN by_index AS d ON p.k = d.k
ORDER BY p.k NULLS LAST SETTINGS join_use_nulls = 1;

-- A projection of just the dictionary key still needs to distinguish matches from misses.
SELECT arraySort(groupArray(d.k)) FROM probe AS p INNER ALL JOIN by_index AS d ON p.k = d.k;

DROP TABLE probe;
DROP DICTIONARY by_index;
DROP DICTIONARY by_key;
DROP TABLE src;
