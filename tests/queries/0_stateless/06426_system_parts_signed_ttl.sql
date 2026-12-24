DROP TABLE IF EXISTS ttl_signed;

CREATE TABLE ttl_signed (k UInt8, d DateTime64(0, 'UTC'), v UInt64)
ENGINE = MergeTree ORDER BY (k, d)
TTL d GROUP BY k SET v = sum(v)
SETTINGS max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO ttl_signed VALUES (1, '1960-01-01 00:00:00', 1), (2, '2150-01-01 00:00:00', 2);

SELECT arrayMap(x -> toInt64(x), group_by_ttl_info.min),
       arrayMap(x -> toInt64(x), group_by_ttl_info.max)
FROM system.parts
WHERE database = currentDatabase() AND table = 'ttl_signed' AND active;

DROP TABLE ttl_signed;

CREATE TABLE ttl_signed (d DateTime64(0, 'UTC'))
ENGINE = MergeTree ORDER BY d TTL d DELETE
SETTINGS max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO ttl_signed VALUES ('1960-01-01 00:00:00'), ('2150-01-01 00:00:00');

SELECT toInt64(delete_ttl_info_min), toInt64(delete_ttl_info_max)
FROM system.parts
WHERE database = currentDatabase() AND table = 'ttl_signed' AND active;

DROP TABLE ttl_signed;
