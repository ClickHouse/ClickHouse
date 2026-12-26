-- `WITH TABLES` is a clause of `SYSTEM DROP DATABASE REPLICA` only: the parser accepts it in every form of that
-- query (`FROM DATABASE`, `FROM ZKPATH`, whole replica), and only that query reads the `with_tables` flag.
-- `SYSTEM DROP REPLICA` and `SYSTEM DROP CATALOG REPLICA` share the formatting code and the field of the AST,
-- so the AST JSON boundary must not let the flag in for them: such a query would be displayed with a clause
-- that the parser refuses, while nothing of the kind is executed.
-- The `SYSTEM DROP` texts below are only arguments of `parseQueryToJSON` and `formatQuery`: nothing is executed.

-- The clause survives the AST JSON round trip in every form of `SYSTEM DROP DATABASE REPLICA`:
SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' FROM DATABASE db WITH TABLES'));
SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' FROM SHARD \'s\' FROM ZKPATH \'/clickhouse/zkpath\' WITH TABLES'));
SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' WITH TABLES'));

-- A payload that sets the flag for this query is displayed with the clause, and the displayed text parses back:
SELECT formatQuery(formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' FROM DATABASE db'), '"replica":"r"', '"replica":"r","with_tables":true')));
SELECT formatQuery(formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' FROM ZKPATH \'/clickhouse/zkpath\''), '"replica":"r"', '"replica":"r","with_tables":true')));
SELECT formatQuery(formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\''), '"replica":"r"', '"replica":"r","with_tables":true')));

-- The parser refuses the clause for the other queries:
SELECT formatQuery('SYSTEM DROP REPLICA \'r\' FROM DATABASE db WITH TABLES'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM DROP REPLICA \'r\' WITH TABLES'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM DROP CATALOG REPLICA \'r\' WITH TABLES'); -- { serverError SYNTAX_ERROR }

-- So does the AST JSON boundary, for every target of `SYSTEM DROP REPLICA` and for unrelated `SYSTEM` queries:
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM DATABASE db'), '"replica":"r"', '"replica":"r","with_tables":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM TABLE db.t'), '"replica":"r"', '"replica":"r","with_tables":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM ZKPATH \'/clickhouse/zkpath\''), '"replica":"r"', '"replica":"r","with_tables":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP REPLICA \'r\''), '"replica":"r"', '"replica":"r","with_tables":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP CATALOG REPLICA \'r\''), '"replica":"r"', '"replica":"r","with_tables":true')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM RELOAD CONFIG'), '"query_type":"RELOAD_CONFIG"', '"query_type":"RELOAD_CONFIG","with_tables":true')); -- { serverError BAD_ARGUMENTS }

-- An explicit `false` is the default value of the field and stays accepted:
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM DATABASE db'), '"replica":"r"', '"replica":"r","with_tables":false'));
