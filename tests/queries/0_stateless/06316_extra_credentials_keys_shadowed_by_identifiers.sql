-- Tags: no-fasttest
-- Tag no-fasttest: needs the `s3` and `azureBlobStorage` table functions, which the fast test build does not have

-- The keys of `extra_credentials(...)` name parameters of the table function. An alias or a column of
-- the same name elsewhere in the query must not change how the argument is read. Such a query used to
-- fail with UNKNOWN_FUNCTION when every key resolved to something, and to have a key replaced by what
-- it resolved to when only some of them did.
--
-- No query here reaches the network: all of them are only analyzed, and the structure is given.

DROP TABLE IF EXISTS t_06316;
CREATE TABLE t_06316
(
    role_arn String, role_session_name String, external_id String,
    client_id String, tenant_id String, unknown_key String
)
ENGINE = Memory;

SELECT 'every key is an alias', count() > 0 FROM
(
    EXPLAIN QUERY TREE
    WITH 'a' AS role_arn, 'b' AS role_session_name, 'c' AS external_id
    SELECT * FROM s3('http://127.0.0.1:1/bucket/file.csv', 'NOSIGN', 'CSV', 'x UInt8',
        extra_credentials(role_arn = '', role_session_name = 's', external_id = 'e'))
);

SELECT 'every key is a column of a joined table', count() > 0 FROM
(
    EXPLAIN QUERY TREE
    SELECT * FROM t_06316, s3('http://127.0.0.1:1/bucket/file.csv', 'NOSIGN', 'CSV', 'x UInt8',
        extra_credentials(role_arn = '', role_session_name = 's', external_id = 'e'))
);

SELECT 'one key is an alias', count() > 0 FROM
(
    EXPLAIN QUERY TREE
    WITH 'a' AS role_arn
    SELECT * FROM s3('http://127.0.0.1:1/bucket/file.csv', 'NOSIGN', 'CSV', 'x UInt8',
        extra_credentials(role_arn = '', role_session_name = 's', external_id = 'e'))
);

-- A key written as a string literal is the same key, as it is in `DESCRIBE` and in the table engine.
SELECT 'the key is a string literal', count() > 0 FROM
(
    EXPLAIN QUERY TREE
    SELECT * FROM s3('http://127.0.0.1:1/bucket/file.csv', 'NOSIGN', 'CSV', 'x UInt8',
        extra_credentials('role_arn' = '', 'external_id' = 'e'))
);

-- The key is read as it is written, not as the value of the alias: `unknown_key` stays a key that
-- the table function does not know, although the alias holds the name of a key that it does.
SELECT count() FROM
(
    EXPLAIN QUERY TREE
    WITH 'role_arn' AS unknown_key
    SELECT * FROM s3('http://127.0.0.1:1/bucket/file.csv', 'NOSIGN', 'CSV', 'x UInt8',
        extra_credentials(unknown_key = '', external_id = 'e'))
); -- { serverError BAD_ARGUMENTS }

-- `azureBlobStorage` takes `client_id` and `tenant_id`, which are ordinary names of columns. With these
-- two keys alone the server would go on to authenticate with its own identity, and what happens then
-- depends on the environment. So each argument below also has a key that the table function does not
-- know: it refuses the argument right after it has read the keys, which shows that they arrived as written.
SELECT count() FROM
(
    EXPLAIN QUERY TREE
    WITH 'a' AS client_id, 'b' AS tenant_id, 'c' AS unknown_key
    SELECT * FROM azureBlobStorage('https://127.0.0.1:1/account', 'cont', 'file.csv',
        extra_credentials(client_id = 'c', tenant_id = 't', unknown_key = 'u'), 'CSV', 'auto', 'x UInt8')
); -- { serverError BAD_ARGUMENTS }

SELECT count() FROM
(
    EXPLAIN QUERY TREE
    SELECT * FROM t_06316, azureBlobStorage('https://127.0.0.1:1/account', 'cont', 'file.csv',
        extra_credentials(client_id = 'c', tenant_id = 't', unknown_key = 'u'), 'CSV', 'auto', 'x UInt8')
); -- { serverError BAD_ARGUMENTS }

SELECT count() FROM
(
    EXPLAIN QUERY TREE
    WITH 'client_id' AS unknown_key
    SELECT * FROM azureBlobStorage('https://127.0.0.1:1/account', 'cont', 'file.csv',
        extra_credentials(unknown_key = 'c', tenant_id = 't'), 'CSV', 'auto', 'x UInt8')
); -- { serverError BAD_ARGUMENTS }

DROP TABLE t_06316;
