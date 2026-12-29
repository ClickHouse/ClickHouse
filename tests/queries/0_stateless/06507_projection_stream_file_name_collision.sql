-- A projection whose columns have two streams with the same file name is refused, as such a table is.

-- One column: the element `a.b` and the element `b` of `a`.
CREATE TABLE t (k UInt64,
    PROJECTION p (SELECT CAST((k, tuple(k)), 'Tuple(`a.b` UInt64, a Tuple(b UInt64))'), count() GROUP BY CAST((k, tuple(k)), 'Tuple(`a.b` UInt64, a Tuple(b UInt64))')))
ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }

-- Two columns: a column of the table and an element of an expression.
CREATE TABLE t (k UInt64, t Tuple(Int64, Int64), `tupleNegate(t).1` Int64,
    PROJECTION p (SELECT `tupleNegate(t).1`, tupleNegate(t), count() GROUP BY `tupleNegate(t).1`, tupleNegate(t)))
ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t (k UInt64, t Tuple(Int64, Int64), `tupleNegate(t).1` Int64) ENGINE = MergeTree ORDER BY k;

ALTER TABLE t ADD PROJECTION p (SELECT CAST((k, tuple(k)), 'Tuple(`a.b` UInt64, a Tuple(b UInt64))'), count() GROUP BY CAST((k, tuple(k)), 'Tuple(`a.b` UInt64, a Tuple(b UInt64))')); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ADD PROJECTION p (SELECT `tupleNegate(t).1`, tupleNegate(t), count() GROUP BY `tupleNegate(t).1`, tupleNegate(t)); -- { serverError BAD_ARGUMENTS }

ALTER TABLE t ADD PROJECTION p (SELECT CAST((k, tuple(k)), 'Tuple(`a.c` UInt64, a Tuple(b UInt64))'), count() GROUP BY CAST((k, tuple(k)), 'Tuple(`a.c` UInt64, a Tuple(b UInt64))'));
SELECT name FROM system.projections WHERE database = currentDatabase() AND table = 't';

DROP TABLE t;
