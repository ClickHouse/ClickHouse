-- A `FROM` clause of a `SYSTEM` query without its target must be a syntax error,
-- not be silently dropped: `DROP REPLICA 'r1' FROM TABLE` would otherwise turn into a whole-replica drop.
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
