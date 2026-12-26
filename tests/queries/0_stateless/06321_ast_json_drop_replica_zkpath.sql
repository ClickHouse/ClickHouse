SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM ZKPATH \'/tables/01//\''));
SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM DROP DATABASE REPLICA \'r\' FROM ZKPATH \'/databases/db//\''));

-- The original literal keeps all three slashes, the path used by the interpreter keeps one.
WITH parseQueryToJSON('SYSTEM DROP REPLICA \'r\' FROM ZKPATH \'aux:/tables/01///\'') AS ast
SELECT formatQueryFromJSON(ast), JSONExtractString(ast, 'replica_zk_path');

-- Reject a derived path that only had one slash removed.
SELECT formatQueryFromJSON('{"type":"SystemQuery","query_type":"DROP_REPLICA","replica":"r","zk_name":"default","full_replica_zk_path":"/tables/01//","replica_zk_path":"/tables/01/"}'); -- { serverError BAD_ARGUMENTS }
