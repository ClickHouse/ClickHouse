-- Tags: no-parallel
-- Tag no-parallel: creates users with server-global names, so it cannot run in parallel with itself.

-- `access_control_improvements.functions_requiring_grant` is empty in this configuration. Then the `FUNCTION`
-- privilege cannot be granted or revoked: servers which do not support it cannot read users and roles which
-- have it.

DROP USER IF EXISTS test_user_04951, test_user_04951_token;

CREATE USER test_user_04951;

GRANT FUNCTION ON hex TO test_user_04951; -- { serverError SUPPORT_IS_DISABLED }
GRANT EXECUTE FUNCTION ON * TO test_user_04951; -- { serverError SUPPORT_IS_DISABLED }
REVOKE FUNCTION ON hex FROM test_user_04951; -- { serverError SUPPORT_IS_DISABLED }
CREATE USER test_user_04951_token IDENTIFIED WITH sha256_password BY 'p' GRANTS (FUNCTION ON hex); -- { serverError SUPPORT_IS_DISABLED }

SHOW GRANTS FOR test_user_04951;
SELECT count() FROM system.users WHERE name = 'test_user_04951_token';

DROP USER test_user_04951;
