-- Tags: no-fasttest
-- Tag no-fasttest: needs SSL support, which the build of the fast test does not have.

-- The settings of TLS of the `oracle` table function, which are checked without a server.
-- Nothing listens on the port 1.

SET enable_oracle = 1;

SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS secure = 1, ssl_ca_pem = 'not a certificate'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS secure = 1, verify_certificate = 0); -- { serverError ALL_CONNECTION_TRIES_FAILED }
SELECT * FROM oracle('127.0.0.1:1', 'service', 'table', 'user', 'password', SETTINGS secure = 1); -- { serverError ALL_CONNECTION_TRIES_FAILED }

SELECT 'done';
