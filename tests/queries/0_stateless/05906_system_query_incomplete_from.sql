-- A `FROM` clause of a `SYSTEM` query without its target must be a syntax error,
-- not be silently dropped: `DROP REPLICA 'r1' FROM TABLE` would otherwise turn into a whole-replica drop.
-- The same holds for the other narrowing clauses (`TAG`, `KEY`, `OFFSET`) of the cache-clearing queries.
-- The statements are only parsed and formatted, never executed; `concat` keeps the text out of the
-- style check for executed `DROP` statements of `SYSTEM` queries.

SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'' FROM TABLE'));
SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'' FROM SHARD ''s1'' FROM TABLE'));
SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'' FROM TABLE t'));
SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'' FROM TABLE db.t'));
SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'' FROM TABLE db.'));
SELECT formatQueryOrNull(concat('SYSTEM ', 'DROP REPLICA ''r1'''));

SELECT formatQueryOrNull('SYSTEM UNLOCK SNAPSHOT ''snap'' FROM');
SELECT formatQueryOrNull('SYSTEM UNLOCK SNAPSHOT ''snap'' FROM 1');
SELECT formatQueryOrNull('SYSTEM UNLOCK SNAPSHOT ''snap''');
SELECT formatQueryOrNull('SYSTEM UNLOCK SNAPSHOT ''snap'' FROM Disk(''backup'')');

SELECT formatQueryOrNull('SYSTEM CLEAR QUERY CACHE TAG');
SELECT formatQueryOrNull('SYSTEM CLEAR QUERY CACHE TAG ''t''');

SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE ''c'' KEY');
SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE ''c'' KEY k');
SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE ''c'' KEY k OFFSET');
SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE ''c'' KEY k OFFSET 10');
SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE '''' KEY k');
SELECT formatQueryOrNull('SYSTEM CLEAR FILESYSTEM CACHE '''' KEY k OFFSET 0');
