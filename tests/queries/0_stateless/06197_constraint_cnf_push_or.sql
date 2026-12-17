-- `ASSUME` constraints are normalized to conjunctive normal form while the table metadata
-- is built (ConstraintsDescription::update -> TreeCNFConverter::toCNF), which applies
-- the distributive law `a OR (b AND c)` -> `(a OR b) AND (a OR c)` in traversePushOr,
-- src/Interpreters/TreeCNFConverter.cpp.
-- That conversion is bounded, per the contract documented on TreeCNFConverter in
-- src/Interpreters/TreeCNFConverter.h: "it's allowed to grow size of formula only in
-- that amount of times ... CNF of boolean formula with N clauses can have 2^N clauses.
-- If amount of atomic formulas will be exceeded nullopt will be returned". The throwing
-- entry point reports the exceeded bound as TOO_MANY_TEMPORARY_COLUMNS.

DROP TABLE IF EXISTS t_cnf_push_or;

-- An OR over an AND is accepted, and the constraint keeps the meaning of the written
-- expression: a row passes iff `a = 1`, or both `b = 2` and `c = 3` hold.
CREATE TABLE t_cnf_push_or
(
    a UInt32,
    b UInt32,
    c UInt32,
    CONSTRAINT or_over_and CHECK (a = 1) OR (b = 2 AND c = 3)
)
ENGINE = Memory;

INSERT INTO t_cnf_push_or VALUES (1, 0, 0);
INSERT INTO t_cnf_push_or VALUES (5, 2, 3);
INSERT INTO t_cnf_push_or VALUES (1, 2, 3);
INSERT INTO t_cnf_push_or VALUES (5, 2, 0); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO t_cnf_push_or VALUES (5, 0, 3); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM t_cnf_push_or;

DROP TABLE t_cnf_push_or;

-- The clauses of the converted form are observable: ConstraintsDescription::buildGraph
-- feeds the one-atom clauses of the CNF (getAtomicConstraintData) into the comparison
-- graph, and a strict `>` between two expressions that the graph holds equal is refused
-- while the table metadata is built.
-- Distributing `(x = y) OR (x = y AND z = 1)` gives the clauses `(x = y)` - the two
-- copies of the same atom collapse inside one clause - and `(x = y OR z = 1)`. Only the
-- distributed form has a one-atom clause, so only then does the graph hold `x = y`, which
-- contradicts `x > y`: no row could satisfy both constraints, and the table is refused.
DROP TABLE IF EXISTS t_cnf_unit_clause;

CREATE TABLE t_cnf_unit_clause
(
    x UInt32,
    y UInt32,
    z UInt32,
    CONSTRAINT c_or_over_and ASSUME (x = y) OR (x = y AND z = 1),
    CONSTRAINT c_greater ASSUME x > y
)
ENGINE = Memory; -- { serverError VIOLATED_CONSTRAINT }

DROP TABLE IF EXISTS t_cnf_unit_clause;

-- The same shape without the repeated atom distributes to the two-atom clauses
-- `(x = y OR z = 1)` and `(x = y OR w = 2)`. No clause has a single atom, the graph
-- learns nothing about `x` and `y`, and the two constraints are satisfiable together, so
-- the table is created and enforces both of them row by row. Losing a distributed term
-- here would leave `(x = y)` alone in a clause and refuse this table as well.
-- The `ASSUME` copies go through the conversion; the `CHECK`s enforce the rows.
DROP TABLE IF EXISTS t_cnf_wide_clause;

CREATE TABLE t_cnf_wide_clause
(
    x UInt32,
    y UInt32,
    z UInt32,
    w UInt32,
    CONSTRAINT c_or_over_and CHECK (x = y) OR (z = 1 AND w = 2),
    CONSTRAINT c_greater CHECK x > y,
    CONSTRAINT a_or_over_and ASSUME (x = y) OR (z = 1 AND w = 2),
    CONSTRAINT a_greater ASSUME x > y
)
ENGINE = Memory;

INSERT INTO t_cnf_wide_clause VALUES (5, 3, 1, 2);
INSERT INTO t_cnf_wide_clause VALUES (5, 3, 9, 9); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO t_cnf_wide_clause VALUES (3, 5, 1, 2); -- { serverError VIOLATED_CONSTRAINT }
SELECT count() FROM t_cnf_wide_clause;

DROP TABLE t_cnf_wide_clause;

DROP TABLE IF EXISTS t_cnf_too_many_clauses;

-- The CNF of a disjunction of twelve conjunctions has 2^12 clauses, far above the bound,
-- so the table is refused instead of expanding the formula.
CREATE TABLE t_cnf_too_many_clauses
(
    a UInt32,
    b UInt32,
    CONSTRAINT disjunction ASSUME
        (a = 1 AND b = 1)
        OR (a = 2 AND b = 2)
        OR (a = 3 AND b = 3)
        OR (a = 4 AND b = 4)
        OR (a = 5 AND b = 5)
        OR (a = 6 AND b = 6)
        OR (a = 7 AND b = 7)
        OR (a = 8 AND b = 8)
        OR (a = 9 AND b = 9)
        OR (a = 10 AND b = 10)
        OR (a = 11 AND b = 11)
        OR (a = 12 AND b = 12)
)
ENGINE = Memory; -- { serverError TOO_MANY_TEMPORARY_COLUMNS }

SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_cnf_too_many_clauses';

DROP TABLE IF EXISTS t_cnf_too_many_clauses;
