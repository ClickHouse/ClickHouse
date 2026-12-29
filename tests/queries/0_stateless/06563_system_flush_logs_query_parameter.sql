-- A query parameter in the table list of `SYSTEM FLUSH LOGS` and `SYSTEM FLUSH ASYNC INSERT QUEUE`
-- was accepted, but only the empty name of the identifier was stored, so it was formatted as ``.
-- It is rejected now.

SELECT formatQuery('SYSTEM FLUSH LOGS');
SELECT formatQuery('SYSTEM FLUSH LOGS query_log');
SELECT formatQuery('SYSTEM FLUSH LOGS system.query_log, part_log');
SELECT formatQuery('SYSTEM FLUSH ASYNC INSERT QUEUE');
SELECT formatQuery('SYSTEM FLUSH ASYNC INSERT QUEUE db.t, t2');

SELECT formatQuery('SYSTEM FLUSH LOGS {t:Identifier}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH LOGS query_log, {t:Identifier}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH LOGS {d:Identifier}.query_log'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH LOGS system.{t:Identifier}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH ASYNC INSERT QUEUE {t:Identifier}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH ASYNC INSERT QUEUE db.{t:Identifier}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH LOGS db.'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH LOGS query_log,'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SYSTEM FLUSH ASYNC INSERT QUEUE db.'); -- { serverError SYNTAX_ERROR }

SET param_t = 'query_log';
SYSTEM FLUSH LOGS {t:Identifier}; -- { clientError SYNTAX_ERROR }
