-- The `storage_api_url` argument (the endpoint of the BigQuery Storage Read API) is validated with the other
-- arguments, so no network access happens.

SELECT * FROM bigquery('project', 'dataset', 'table', 'token', storage_api_url = 'ftp://example.com'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM bigquery('project', 'dataset', 'table', 'token', storage_api_url = 'https://example.com/path'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM bigquery('project', 'dataset', 'table', 'token', storage_api_url = 'example.com'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM bigquery('project', 'dataset', 'table', 'token', storage_api_url = 42); -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS t_bigquery_storage_api_url;
CREATE TABLE t_bigquery_storage_api_url (x Int64) ENGINE = BigQuery('project', 'dataset', 'table', 'token', storage_api_url = 'ftp://example.com'); -- { serverError BAD_ARGUMENTS }

-- A valid endpoint is accepted and kept in the definition of the table.
CREATE TABLE t_bigquery_storage_api_url (x Int64) ENGINE = BigQuery('project', 'dataset', 'table', 'token', storage_api_url = 'http://localhost:1');
SELECT extract(create_table_query, 'storage_api_url = \'[^\']*\'') FROM system.tables WHERE database = currentDatabase() AND name = 't_bigquery_storage_api_url';
DROP TABLE t_bigquery_storage_api_url;
