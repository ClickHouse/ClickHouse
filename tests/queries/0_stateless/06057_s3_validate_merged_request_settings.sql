-- Tags: no-fasttest, no-random-detach
-- Tag no-fasttest: needs S3
-- Tag no-random-detach: the reattach before a query attaches the table with the settings of that query, so the table
-- request settings are already merged with them and the query does not fail with `INVALID_SETTING_VALUE`.

DROP TABLE IF EXISTS s3_merged_request_settings;
DROP TABLE IF EXISTS s3_merged_request_settings_missing;

CREATE TABLE s3_merged_request_settings (value UInt64)
ENGINE = S3('http://localhost:11111/test/06057_merged_request_settings.csv', 'test', 'testtest', 'CSV')
SETTINGS s3_min_upload_part_size = 67108864, s3_max_upload_part_size = 134217728;

INSERT INTO s3_merged_request_settings SETTINGS s3_truncate_on_insert = 1 VALUES (42);
SELECT * FROM s3_merged_request_settings;

CREATE TABLE s3_merged_request_settings_missing (value UInt64)
ENGINE = S3('http://localhost:11111/test/06057_merged_request_settings_missing.csv', 'test', 'testtest', 'CSV')
SETTINGS s3_min_upload_part_size = 67108864, s3_max_upload_part_size = 134217728;

-- Validate before requesting metadata, even when the object does not exist.
SELECT * FROM s3_merged_request_settings_missing SETTINGS s3_max_upload_part_size = 33554432; -- { serverError INVALID_SETTING_VALUE }
DROP TABLE s3_merged_request_settings_missing;

-- The query setting is valid on its own, but invalid when merged with the table setting.
SELECT * FROM s3_merged_request_settings SETTINGS s3_max_upload_part_size = 33554432; -- { serverError INVALID_SETTING_VALUE }

-- A failed refresh must not replace the previous valid settings.
SELECT * FROM s3_merged_request_settings;

-- Validation can still be disabled explicitly.
SELECT * FROM s3_merged_request_settings
SETTINGS s3_max_upload_part_size = 33554432, s3_validate_request_settings = 0;

DROP TABLE s3_merged_request_settings;
