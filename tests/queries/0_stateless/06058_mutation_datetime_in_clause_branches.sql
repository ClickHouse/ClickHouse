-- MutationsDateTimeLiteralVisitor: the IN shapes that tryWrapInLiterals leaves
-- alone, and the walk over a tuple() whose children are not string literals.
--
-- With session_timezone set, ALTER ... DELETE/UPDATE wraps a string literal that
-- is compared to a DateTime/DateTime64 column into toDateTime('...', '<session
-- timezone>'), because the background mutation thread has no session context
-- (src/Interpreters/MutationsDateTimeLiteralVisitor.h; setting session_timezone,
-- src/Core/Settings.cpp). Test 05217 covers the shape that is rewritten:
-- time IN tuple('dt', 'dt').
--
-- Here every ALTER takes one of the other decisions of tryWrapInLiterals
-- (MutationsDateTimeLiteralVisitor.cpp lines 101-138):
--   * the left argument of IN is an expression, not a column  (line 109)
--   * the left argument is a column that is not DateTime      (line 113)
--   * a tuple() child is not a string literal                 (line 124)
--   * the right argument of IN is not a tuple() call          (line 132)
-- In each case the mutation must still delete exactly the rows the predicate
-- selects, which is what the surviving id list after every step asserts.

SET session_timezone = 'America/Denver'; -- UTC-7 in winter, not the server timezone
SET mutations_sync = 1; -- read the table only after the mutation has finished
SET transform_null_in = 0; -- default IN semantics for the NULL element in step 3

DROP TABLE IF EXISTS t_mut_in_branches SYNC;
CREATE TABLE t_mut_in_branches (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_mut_in_branches VALUES (1, '2000-01-01 01:00:00'), (2, '2000-01-01 03:00:00'), (3, '2000-01-01 05:00:00'), (4, '2000-01-01 07:00:00'), (5, '2000-01-01 09:00:00');

-- 1. The left argument of IN is a function, not a column identifier, so the
-- visitor returns without looking at the right side. id + 1 = 2 holds for id 1.
ALTER TABLE t_mut_in_branches DELETE WHERE id + 1 IN tuple(2);
SELECT '1 left not a column', arraySort(groupArray(id)) FROM t_mut_in_branches;

-- 2. The left argument is a column, but UInt32, so there is no timezone to make
-- explicit and the visitor returns.
ALTER TABLE t_mut_in_branches DELETE WHERE id IN tuple(2);
SELECT '2 left not a datetime column', arraySort(groupArray(id)) FROM t_mut_in_branches;

-- 3. The right side is a tuple() call, so its children are walked, but neither
-- child is a string literal: NULL is a literal of another type and toDateTime()
-- is a function. Nothing is wrapped and the already explicit timezone decides,
-- so the row at 05:00:00 America/Denver is the one that is deleted.
ALTER TABLE t_mut_in_branches DELETE WHERE time IN tuple(NULL, toDateTime('2000-01-01 05:00:00', 'America/Denver'));
SELECT '3 tuple child not a string literal', arraySort(groupArray(id)) FROM t_mut_in_branches;

-- 4. `IN (expr)` with a single parenthesized expression keeps that expression as
-- the right argument, here the toDateTime() call, so neither the tuple() branch
-- nor the expression-list branch applies. The explicit timezone decides again.
ALTER TABLE t_mut_in_branches DELETE WHERE time IN (toDateTime('2000-01-01 07:00:00', 'America/Denver'));
SELECT '4 right not a tuple call', arraySort(groupArray(id)) FROM t_mut_in_branches;

-- 5. The right argument is a bare literal, not a function and not an expression
-- list, so the visitor wraps nothing. The value is in 2030 and the table holds
-- only rows from 2000, so no row matches in any timezone and the table is left
-- as it is.
ALTER TABLE t_mut_in_branches DELETE WHERE time IN '2030-06-15 12:00:00';
SELECT '5 right not a function', arraySort(groupArray(id)) FROM t_mut_in_branches;

DROP TABLE t_mut_in_branches SYNC;
