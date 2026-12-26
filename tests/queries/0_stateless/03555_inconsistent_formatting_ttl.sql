DROP TABLE IF EXISTS t0;
CREATE TABLE t0 (c0 Date) ENGINE = MergeTree() ORDER BY () TTL (materialize(c0));
DROP TABLE t0;

-- `ALTER ... MODIFY TTL` rejects a first TTL expression that starts with MATERIALIZE, REMOVE or MODIFY:
-- the formatter must put such an expression in parentheses.
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY TTL +materialize(d) <=> c');
SELECT formatQuerySingleLine(formatQuerySingleLine('ALTER TABLE t MODIFY TTL +materialize(d) <=> c'));
SELECT formatQuerySingleLine(formatQuerySingleLine('ALTER TABLE t MODIFY TTL `modify` + INTERVAL 1 DAY TO DISK \'d\', `remove` + INTERVAL 2 DAY'));
SELECT formatQuerySingleLine(formatQuerySingleLine('ALTER TABLE t MODIFY TTL +MATERIALIZE(d) + INTERVAL 1 DAY DELETE WHERE c = 1'));
SELECT formatQuery(formatQuery('ALTER TABLE t MODIFY TTL `Remove`'));
-- Unchanged: the user's parentheses, a later element, a longer word, the CREATE TTL.
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY TTL (materialize(d))');
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY, materialize(d) + INTERVAL 2 DAY');
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY TTL modify_time + INTERVAL 1 DAY');
SELECT formatQuerySingleLine('CREATE TABLE t (`modify` DateTime) ENGINE = MergeTree ORDER BY tuple() TTL `modify` + INTERVAL 1 DAY');
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (`modify` DateTime) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t1 MODIFY TTL `modify` + INTERVAL 1 DAY;
DROP TABLE t1;
