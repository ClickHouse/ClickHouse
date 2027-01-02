-- Tags: no-fasttest, no-parallel
-- Regression test for issue #111402.
-- makeBackwardCompatible must only collapse bidirectional READ|WRITE to the deprecated
-- source-access form, not unidirectional READ or WRITE. Collapsing a one-direction grant
-- causes replaceDeprecated to widen it back to READ|WRITE on the next deserialization,
-- silently escalating the privilege.

DROP USER IF EXISTS test_u_03728;
CREATE USER test_u_03728;

-- A unidirectional WRITE grant must NOT be collapsed to the deprecated FILE form
-- (which implies both READ and WRITE). SHOW GRANTS should preserve WRITE ON FILE.
GRANT WRITE ON FILE TO test_u_03728;
SHOW GRANTS FOR test_u_03728;
REVOKE WRITE ON FILE FROM test_u_03728;

-- A deprecated full-source grant (POSTGRES) must still collapse for backward compatibility:
-- it round-trips through replaceDeprecated as READ|WRITE ON POSTGRES and
-- makeBackwardCompatible collapses READ|WRITE back to POSTGRES.
GRANT POSTGRES ON *.* TO test_u_03728;
SHOW GRANTS FOR test_u_03728;

DROP USER IF EXISTS test_u_03728;

-- Complementary READ and WRITE elements on the same source are merged into the backward-compatible form
-- even when other privileges are interleaved between them, so that older replicas can parse the query.
SELECT formatQuery('GRANT READ ON FILE, SELECT ON db.t, WRITE ON FILE TO x');
SELECT formatQuery('GRANT WRITE ON S3, READ ON URL, READ ON S3 TO x');
-- A unidirectional source grant stays precise.
SELECT formatQuery('GRANT READ ON FILE, SELECT ON db.t TO x');

-- A filtered bidirectional grant keeps its filter instead of collapsing to the deprecated unrestricted form,
-- also when the two directions are granted separately.
SELECT formatQuery('GRANT READ, WRITE ON FILE(\'allowed/.*\') TO x');
SELECT formatQuery('GRANT READ ON FILE(\'allowed/.*\'), SELECT ON db.t, WRITE ON FILE(\'allowed/.*\') TO x');

DROP USER IF EXISTS test_u_03728_filter;
CREATE USER test_u_03728_filter;
GRANT READ ON FILE('allowed/.*') TO test_u_03728_filter;
GRANT WRITE ON FILE('allowed/.*') TO test_u_03728_filter;
SHOW GRANTS FOR test_u_03728_filter;
DROP USER test_u_03728_filter;
