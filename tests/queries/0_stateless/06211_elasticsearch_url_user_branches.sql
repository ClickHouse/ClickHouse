-- Validation of the Elasticsearch `url` and `user` arguments.
-- Expected behaviour: docs/reference/functions/table-functions/elasticsearch.mdx, the
-- `url` row of the argument table -- the base URL of the cluster "must be an `http` or
-- `https` URL without credentials, query string or fragment", example `https://localhost:9200`.
-- 05345 covers the `http` scheme, credentials in the URL, a query string and a
-- leading-whitespace user; this test covers the other side of the same checks: the
-- `https` scheme without a host, a fragment without a query string, trailing slashes
-- and a trailing-whitespace user.
-- The storage opens no connection at creation time, so every check below runs without
-- an Elasticsearch server.

SET enable_elasticsearch = 1;

-- `https` is an allowed scheme, but this URL carries no host.
SELECT * FROM elasticsearch('https:/', 'idx'); -- { serverError BAD_ARGUMENTS }

-- No query string, but a fragment.
SELECT * FROM elasticsearch('https://localhost:1/#frag', 'idx'); -- { serverError BAD_ARGUMENTS }

-- The trailing slash of the base URL is accepted; the user name is rejected for its
-- trailing whitespace, the mirror of the leading-whitespace case of 05345.
SELECT * FROM elasticsearch('http://localhost:1/', 'idx', 'u ', 'pw'); -- { serverError BAD_ARGUMENTS }

-- Accepted: an `https` base URL with trailing slashes. The definition keeps the URL
-- as the user wrote it.
DROP TABLE IF EXISTS es_url_slashes;
CREATE TABLE es_url_slashes (doc JSON) ENGINE = Elasticsearch('https://localhost:1//', 'idx');
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'es_url_slashes';
DROP TABLE es_url_slashes;
