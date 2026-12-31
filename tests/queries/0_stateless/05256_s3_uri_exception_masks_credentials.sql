-- Tags: no-fasttest
-- no-fasttest: needs the `s3` table function

-- Exceptions thrown while validating an S3 URI must not reveal the credentials embedded in it:
-- the exception text is stored in `system.query_log`, which, unlike the query text, is not masked.

SET log_queries = 1;

-- Bucket name is too short.
SELECT count() FROM s3('http://s3user:SECRET_bucket@127.0.0.1:9/b/k.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
-- Key with consecutive slashes.
SELECT count() FROM s3('http://ku:SECRET_key@my-bucket-name.s3.amazonaws.com//a//b.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
-- Not a virtual-hosted-style URI. Without the user information, `127.0.0.1:9` would be one (bucket `127`), so the host has no dot.
SELECT count() FROM s3('http://vu:SECRET_virtual@localhost:9/bucketname/k.csv', 'CSV') SETTINGS s3_uri_style = 'virtual_hosted'; -- { serverError BAD_ARGUMENTS }
-- Not a path-style URI.
SELECT count() FROM s3('http://pu:SECRET_path@127.0.0.1:9', 'CSV') SETTINGS s3_uri_style = 'path'; -- { serverError BAD_ARGUMENTS }
-- The query parameters of a presigned URL.
SELECT count() FROM s3('http://127.0.0.1:9/b/k.csv?X-Amz-Signature=SECRET_signature', 'CSV'); -- { serverError BAD_ARGUMENTS }
-- A SigV2 presigned URL carries its session token as the lower-case `x-amz-security-token`.
SELECT count() FROM s3('http://127.0.0.1:9/b/k.csv?AWSAccessKeyId=SECRET_v2_key&Signature=SECRET_v2_signature&x-amz-security-token=SECRET_v2_token&Expires=1', 'CSV'); -- { serverError BAD_ARGUMENTS }
-- With `compatibility_s3_presigned_url_query_in_path` the query of a presigned URL is folded into the path...
SELECT count() FROM s3('http://127.0.0.1:9/b/k.csv?X-Amz-Signature=SECRET_compat_uri', 'CSV') SETTINGS compatibility_s3_presigned_url_query_in_path = 1; -- { serverError BAD_ARGUMENTS }
-- ... so it ends up in the key...
SELECT count() FROM s3('http://my-bucket-name.s3.amazonaws.com//a//b.csv?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=SECRET_compat_key', 'CSV') SETTINGS compatibility_s3_presigned_url_query_in_path = 1; -- { serverError BAD_ARGUMENTS }
-- ... or in the bucket.
SELECT count() FROM s3('http://127.0.0.1:9/bucketname?X-Amz-Signature=SECRET_compat_bucket_0123456789abcdef0123456789abcdef', 'CSV') SETTINGS compatibility_s3_presigned_url_query_in_path = 1; -- { serverError BAD_ARGUMENTS }
-- Any other query is folded into the key too, and a percent-encoded parameter name in it is masked like a plain one.
SELECT count() FROM s3('http://my-bucket-name.s3.amazonaws.com//a//b.csv?%73ig=SECRET_encoded_name', 'CSV'); -- { serverError BAD_ARGUMENTS }
-- The same through a table engine.
CREATE TABLE s3_engine (x UInt8) ENGINE = S3('http://duser:SECRET_engine@127.0.0.1:9/b/x.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }

SYSTEM FLUSH LOGS query_log;

SELECT type, position(exception, 'SECRET_') > 0 AS leaked, extract(exception, 'DB::Exception: (.*)\\. \\(BAD_ARGUMENTS\\)') AS message
FROM system.query_log
WHERE current_database = currentDatabase() AND is_initial_query AND type != 'QueryStart' AND exception_code = 36
ORDER BY event_time_microseconds;

-- In a `Replicated` database (the `DBReplicated` CI configuration) the DDL worker executes the `CREATE` again and logs non-initial rows,
-- which the listing above excludes because their number differs between configurations. They must not leak either.
SELECT countIf(position(exception, 'SECRET_') > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type != 'QueryStart' AND exception_code = 36;
