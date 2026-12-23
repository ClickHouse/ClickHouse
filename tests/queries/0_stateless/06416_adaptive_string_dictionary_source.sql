SET enable_parallel_replicas = 0, use_columns_cache = 0;
DROP TABLE IF EXISTS city_source;

-- Each part supplies a different constant `String` column.
CREATE TABLE city_source (id UInt64, city String, modified DateTime, count UInt64 DEFAULT 1)
ENGINE = MergeTree PARTITION BY id ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types', string_serialization_version = 'adaptive';
INSERT INTO city_source (id, city, modified) VALUES (1, 'paris', 0);

CREATE DICTIONARY direct_city (id UInt64, city String) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'city_source' DB currentDatabase())) LAYOUT(DIRECT());
CREATE DICTIONARY cached_city (id UInt64, city String) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'city_source' DB currentDatabase())) LAYOUT(CACHE(SIZE_IN_CELLS 128)) LIFETIME(60);
SELECT dictGet('direct_city', 'city', toUInt64(1)), dictGet('cached_city', 'city', toUInt64(1));
DROP DICTIONARY direct_city;
DROP DICTIONARY cached_city;

-- An incremental reload appends the second city to the saved first block.
CREATE DICTIONARY updated_city (id UInt64, city String) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'city_source' DB currentDatabase() UPDATE_FIELD 'modified')) LAYOUT(HASHED()) LIFETIME(0);
SYSTEM RELOAD DICTIONARY updated_city;
INSERT INTO city_source (id, city, modified) VALUES (2, 'london', now() + INTERVAL 1 DAY);
SYSTEM RELOAD DICTIONARY updated_city;
SELECT id, city FROM updated_city ORDER BY id;
DROP DICTIONARY updated_city;

-- The retained training rows must preserve the original n-gram from each block.
CREATE DICTIONARY city_model (city String, id UInt64, count UInt64) PRIMARY KEY city
SOURCE(CLICKHOUSE(TABLE 'city_source' DB currentDatabase()))
LAYOUT(NAIVE_BAYES(class_attribute 'id' n 1 mode 'token' store_source 1)) LIFETIME(0);
SELECT id, city FROM city_model ORDER BY id;
DROP DICTIONARY city_model;
DROP TABLE city_source;
