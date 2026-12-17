-- A previous primary key must be a prefix of its sorting key, as the current one.
SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_previous_pk_prefix;

CREATE TABLE t_previous_pk_prefix (a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY a
PREVIOUS PRIMARY KEY b ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_previous_pk_prefix (a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY a
PREVIOUS PRIMARY KEY (a, b) ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0; -- { serverError BAD_ARGUMENTS }

-- A prefix is fine, and dropping a column of the previous key retires it, so the table is loadable again.
CREATE TABLE t_previous_pk_prefix (a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY a
PREVIOUS PRIMARY KEY b ORDER BY (b, a)
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_previous_pk_prefix VALUES (1, 2);
ALTER TABLE t_previous_pk_prefix DROP COLUMN b;
DETACH TABLE t_previous_pk_prefix;
ATTACH TABLE t_previous_pk_prefix;
SELECT * FROM t_previous_pk_prefix;

DROP TABLE t_previous_pk_prefix;
