-- JWT (bearer-token) users are provisioned dynamically from a <token> user directory, not
-- declared: the token lifecycle is the user lifecycle. CREATE/ALTER USER ... IDENTIFIED WITH
-- jwt must therefore raise.

DROP USER IF EXISTS test_jwt_user_04326;

CREATE USER test_jwt_user_04326 IDENTIFIED WITH jwt; -- { serverError SUPPORT_IS_DISABLED }

CREATE USER test_jwt_user_04326 IDENTIFIED WITH jwt VALID UNTIL '2999-01-01 00:00:00'; -- { serverError SUPPORT_IS_DISABLED }

-- A normally-created user cannot be switched to jwt either.
CREATE USER test_jwt_user_04326 IDENTIFIED WITH no_password;
ALTER USER test_jwt_user_04326 IDENTIFIED WITH jwt; -- { serverError SUPPORT_IS_DISABLED }

DROP USER test_jwt_user_04326;
