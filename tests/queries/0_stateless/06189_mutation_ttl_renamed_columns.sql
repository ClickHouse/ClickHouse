DROP TABLE IF EXISTS ttl_swap;

CREATE TABLE ttl_swap
(
    d1 DateTime('UTC'), d2 DateTime('UTC'), d3 DateTime('UTC'),
    w String TTL d1 + INTERVAL 1 SECOND,
    x String TTL d2 + INTERVAL 1 SECOND,
    y String TTL d3 + INTERVAL 1 SECOND
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP TTL MERGES ttl_swap;
INSERT INTO ttl_swap VALUES ('2090-01-01', '2090-01-01', '2020-01-01', 'trigger', 'keep', 'expire');
ALTER TABLE ttl_swap RENAME COLUMN x TO tmp SETTINGS mutations_sync = 2;
ALTER TABLE ttl_swap RENAME COLUMN y TO x SETTINGS mutations_sync = 2;
ALTER TABLE ttl_swap RENAME COLUMN tmp TO y SETTINGS mutations_sync = 2;
ALTER TABLE ttl_swap UPDATE d1 = toDateTime('2095-01-01', 'UTC') WHERE 1 SETTINGS mutations_sync = 2;
SYSTEM START TTL MERGES ttl_swap;
OPTIMIZE TABLE ttl_swap FINAL;
SELECT w, x, y FROM ttl_swap;
DROP TABLE ttl_swap;
