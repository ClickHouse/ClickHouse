-- Tags: no-fasttest, zookeeper
-- no-fasttest: the `S3Queue` and `AzureQueue` engines are not built in the fast test.

-- `system.s3_queue_settings` and `system.azure_queue_settings` show the values a queue table uses
-- for its format settings and for `use_hive_partitioning`, not the defaults.

DROP TABLE IF EXISTS t_s3queue;
DROP TABLE IF EXISTS t_azurequeue;

SET enable_object_storage_queue_hive_partitioning = 1;

CREATE TABLE t_s3queue (x UInt64)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t_s3queue/*', NOSIGN, 'CSV')
SETTINGS mode = 'unordered', polling_min_timeout_ms = 1234, use_hive_partitioning = 1,
    input_format_csv_use_default_on_bad_values = 1, input_format_csv_skip_first_lines = 3, format_csv_delimiter = ';';

CREATE TABLE t_azurequeue (x UInt64)
ENGINE = AzureQueue('http://localhost:11111', 'test', 't_azurequeue/*', 'devstoreaccount1',
    'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')
SETTINGS mode = 'unordered', polling_min_timeout_ms = 1234,
    input_format_csv_use_default_on_bad_values = 1, input_format_csv_skip_first_lines = 3, format_csv_delimiter = ';';

SELECT table, name, value, changed FROM system.s3_queue_settings
WHERE database = currentDatabase() AND name IN ('format_csv_delimiter', 'input_format_csv_allow_cr_end_of_line',
    'input_format_csv_skip_first_lines', 'input_format_csv_use_default_on_bad_values', 'polling_min_timeout_ms', 'use_hive_partitioning')
ORDER BY name;

SELECT table, name, value, changed FROM system.azure_queue_settings
WHERE database = currentDatabase() AND name IN ('format_csv_delimiter', 'input_format_csv_allow_cr_end_of_line',
    'input_format_csv_skip_first_lines', 'input_format_csv_use_default_on_bad_values', 'polling_min_timeout_ms', 'use_hive_partitioning')
ORDER BY name;

DROP TABLE t_s3queue;
DROP TABLE t_azurequeue;
