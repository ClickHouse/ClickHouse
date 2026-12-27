-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- The tree hash of `CREATE ROW POLICY` folds in the formatted conditions, so a typed query parameter
-- inside the condition must be seen through before the node itself is compared: a rule written for the
-- literal must also match the same value supplied through a parameter.

CREATE RULE rule_06502_policy AS
    (CREATE ROW POLICY rr_06502_p ON system.one FOR SELECT USING dummy = 1)
    REWRITE TO (SELECT 'rewritten');

SET query_rules = 'rule_06502_policy', param_p = 1, param_q = 2;
CREATE ROW POLICY rr_06502_p ON system.one FOR SELECT USING dummy = 1;
CREATE ROW POLICY rr_06502_p ON system.one FOR SELECT USING dummy = {p:UInt64};
CREATE ROW POLICY rr_06502_p ON system.one FOR SELECT USING dummy = {p:Int64};
SET query_rules = '';
SELECT count() FROM system.row_policies WHERE short_name = 'rr_06502_p';

-- Another value is not rewritten.
SET query_rules = 'rule_06502_policy';
CREATE ROW POLICY rr_06502_p ON system.one FOR SELECT USING dummy = {q:UInt64} TO NONE;
SET query_rules = '';
SELECT count() FROM system.row_policies WHERE short_name = 'rr_06502_p';
DROP ROW POLICY rr_06502_p ON system.one;

DROP RULE rule_06502_policy;

-- The formatter writes only `ANY` for a set of hosts that contains any host, and only `ALL` for a set of users that
-- contains all of them, so the tree hash must not depend on the rest: these statements are formatted and parsed back
-- in debug builds, and the hashes are compared.
SELECT formatQuerySingleLine('CREATE USER rr_06502_u HOST ANY HOST LOCAL');
SELECT formatQuerySingleLine('SHOW GRANTS FOR ALL, CURRENT_USER');
EXPLAIN AST CREATE USER rr_06502_u HOST ANY HOST LOCAL;
EXPLAIN AST SHOW GRANTS FOR ALL, CURRENT_USER;
