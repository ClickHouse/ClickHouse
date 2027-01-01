-- New inner samples and recent samples tables get merge settings for a stream of small inserts.
-- The settings of the user win, and the tables of earlier versions don't get them.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_default;
DROP TABLE IF EXISTS ts_user;
DROP TABLE IF EXISTS ts_no_recent;
DROP TABLE IF EXISTS ts_pair;
DROP TABLE IF EXISTS ts_16;
DROP TABLE IF EXISTS ts_16_user;
DROP TABLE IF EXISTS ts_copy;
DROP TABLE IF EXISTS ts_copy_as_16;
DROP TABLE IF EXISTS ts_copy_no_recent;
DROP TABLE IF EXISTS ts_copy_of_16;
DROP TABLE IF EXISTS ts_copy_of_16_user;
DROP TABLE IF EXISTS ts_copy_of_16_user_as_16;

CREATE TABLE ts_default ENGINE = TimeSeries;
CREATE TABLE ts_user ENGINE = TimeSeries
    SAMPLES INNER SETTINGS merge_selector_base = 5
    RECENT SAMPLES INNER SETTINGS min_partition_age_to_force_merge_seconds = 0;
CREATE TABLE ts_no_recent ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
-- MergeTree rejects `min_partition_age_to_force_merge_seconds` together with this pair of settings.
CREATE TABLE ts_pair ENGINE = TimeSeries
    RECENT SAMPLES INNER SETTINGS min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1;
CREATE TABLE ts_16 ENGINE = TimeSeries SETTINGS version = 16;
CREATE TABLE ts_16_user ENGINE = TimeSeries SETTINGS version = 16 SAMPLES INNER SETTINGS merge_selector_base = 10;
CREATE TABLE ts_copy AS ts_default;
CREATE TABLE ts_copy_as_16 AS ts_default SETTINGS version = 16;
CREATE TABLE ts_copy_no_recent AS ts_default SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_copy_of_16 AS ts_16 SETTINGS version = 17;
CREATE TABLE ts_copy_of_16_user AS ts_16_user SETTINGS version = 17;
CREATE TABLE ts_copy_of_16_user_as_16 AS ts_16_user SETTINGS version = 16;

CREATE VIEW merge_settings AS
SELECT t.name AS name, extract(i.name, '^\.inner_id\.(\w+)\.') AS inner_table,
       arrayStringConcat(extractAll(i.engine_full, '(\w*merge\w* = \d+)'), ', ') AS settings
FROM system.tables AS t INNER JOIN system.tables AS i ON i.database = t.database AND endsWith(i.name, toString(t.uuid))
WHERE t.database = currentDatabase() AND t.engine = 'TimeSeries' AND i.name LIKE '.inner\_id.%samples.%';

SELECT * FROM merge_settings ORDER BY name, inner_table;

DROP VIEW merge_settings;
DROP TABLE ts_default;
DROP TABLE ts_user;
DROP TABLE ts_no_recent;
DROP TABLE ts_pair;
DROP TABLE ts_16;
DROP TABLE ts_16_user;
DROP TABLE ts_copy;
DROP TABLE ts_copy_as_16;
DROP TABLE ts_copy_no_recent;
DROP TABLE ts_copy_of_16;
DROP TABLE ts_copy_of_16_user;
DROP TABLE ts_copy_of_16_user_as_16;
