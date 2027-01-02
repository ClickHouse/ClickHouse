-- An alias in the body of a lambda is visible only in the lambda, so it does not make `k IN lookup` outside of it
-- an alias: the table `lookup` is read, and it is another source of an incremental refresh.

CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = Memory;

CREATE MATERIALIZED VIEW mv_lambda_alias REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src
    WHERE arrayMap(x -> (x AS lookup), [1]) = [1] AND k IN lookup; -- { serverError BAD_ARGUMENTS }

-- An alias of the outer query used in a lambda and in `IN` is still not a table.
CREATE MATERIALIZED VIEW mv_outer_alias REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src
    WHERE arrayMap(x -> x, [1, 2] AS lookup) = [1, 2] AND k IN lookup;

INSERT INTO src VALUES (1), (3);
SYSTEM REFRESH VIEW mv_outer_alias;
SYSTEM WAIT VIEW mv_outer_alias;
SELECT k FROM tgt ORDER BY k;

DROP TABLE mv_outer_alias;
DROP TABLE tgt;
DROP TABLE lookup;
DROP TABLE src;
