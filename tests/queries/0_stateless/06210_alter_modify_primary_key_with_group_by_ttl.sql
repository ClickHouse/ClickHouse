-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- The `GROUP BY` of a TTL must be a prefix of the primary key. When one ALTER changes the keys and the TTL together,
-- the TTL is checked against the resulting primary key, not against the one the table had before.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_group_by_ttl;

CREATE TABLE t_group_by_ttl (a UInt64, b UInt64, d DateTime)
ENGINE = MergeTree ORDER BY (a, b)
TTL d GROUP BY a SET b = sum(b);

INSERT INTO t_group_by_ttl VALUES (1, 2, '2100-01-01 00:00:00');

ALTER TABLE t_group_by_ttl
    MODIFY PRIMARY KEY b,
    MODIFY ORDER BY b,
    MODIFY TTL d GROUP BY b SET a = sum(a);

SELECT extract(create_table_query, '(PRIMARY KEY.*?)(?: SETTINGS|$)') FROM system.tables WHERE database = currentDatabase() AND name = 't_group_by_ttl';

-- Another order of the commands that change the keys.
ALTER TABLE t_group_by_ttl
    MODIFY ORDER BY (a, b),
    MODIFY PRIMARY KEY a,
    MODIFY TTL d GROUP BY a SET b = sum(b);

SELECT extract(create_table_query, '(PRIMARY KEY.*?)(?: SETTINGS|$)') FROM system.tables WHERE database = currentDatabase() AND name = 't_group_by_ttl';

-- A `GROUP BY` that is not a prefix of the resulting primary key is still rejected.
ALTER TABLE t_group_by_ttl
    MODIFY PRIMARY KEY b,
    MODIFY ORDER BY b,
    MODIFY TTL d GROUP BY a SET b = sum(b); -- { serverError BAD_TTL_EXPRESSION }

-- Also when only the sorting key, and with it the implicit primary key, changes.
DROP TABLE t_group_by_ttl;
CREATE TABLE t_group_by_ttl (a UInt64, b UInt64, d DateTime)
ENGINE = MergeTree ORDER BY (a, b)
TTL d GROUP BY a SET b = sum(b);

INSERT INTO t_group_by_ttl VALUES (1, 2, '2100-01-01 00:00:00');

ALTER TABLE t_group_by_ttl
    MODIFY ORDER BY b,
    MODIFY TTL d GROUP BY b SET a = sum(a);

SELECT extract(create_table_query, '(ORDER BY.*?)(?: SETTINGS|$)') FROM system.tables WHERE database = currentDatabase() AND name = 't_group_by_ttl';
SELECT * FROM t_group_by_ttl;

DROP TABLE t_group_by_ttl;
