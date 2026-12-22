DROP TABLE IF EXISTS map_key_time_zone;

CREATE TABLE map_key_time_zone
(
    m Map(DateTime('UTC'), UInt64),
    n Map(DateTime64(3, 'UTC'), UInt64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO map_key_time_zone VALUES ({'2026-01-01 00:00:00': 7}, {'2026-01-01 00:00:00.123': 8});

ALTER TABLE map_key_time_zone
    MODIFY COLUMN m Map(DateTime('Asia/Tokyo'), UInt64),
    MODIFY COLUMN n Map(DateTime64(3, 'Asia/Tokyo'), UInt64);

-- The old part stores midnight UTC. The same instant is 09:00 in the new time zone.
SELECT
    m.`key_2026-01-01 00:00:00`,
    m.`key_2026-01-01 09:00:00`,
    m[toDateTime('2026-01-01 09:00:00', 'Asia/Tokyo')],
    n.`key_2026-01-01 00:00:00.123`,
    n.`key_2026-01-01 09:00:00.123`
FROM map_key_time_zone
SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE map_key_time_zone;
