-- Both CTEs can use the scalar alias, regardless of their position in the `WITH` list.
CREATE TABLE ttl_forward (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (
        WITH a AS (SELECT toUInt64(100) IN vals AS yes),
             (100, 101) AS vals,
             b AS (SELECT toUInt64(101) IN vals AS yes)
        SELECT toUInt64(100) FROM a CROSS JOIN b WHERE a.yes AND b.yes);

INSERT INTO ttl_forward SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
OPTIMIZE TABLE ttl_forward FINAL;
SELECT v FROM ttl_forward ORDER BY v;
DROP TABLE ttl_forward;
