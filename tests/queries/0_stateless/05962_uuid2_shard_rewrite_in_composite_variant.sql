-- Tags: shard

-- `optimize_skip_unused_shards_rewrite_in` must not route an array of `UUID` values carried by a `Variant` by the
-- bits of its `Field`: the active alternative is lost there, so the historical `UUID` layout was taken for `UUID2`
-- and the element was kept only on a wrong shard. Such an element is kept on every shard instead.

DROP TABLE IF EXISTS data_05962;
CREATE TABLE data_05962 (id Array(UUID2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO data_05962 VALUES (['00000000-0000-0000-0000-000000000001']), (['00000000-0000-0001-0000-000000000002']);

SET enable_analyzer = 1;

SELECT 'rewrite_in = 0';
SELECT id[1], _shard_num FROM remote('127.{1,2}', currentDatabase(), data_05962, reinterpretAsUInt64(id[1]))
WHERE id IN (
    CAST([toUUID('00000000-0000-0000-0000-000000000001')] AS Variant(Array(UUID), String)),
    [toUUID2('00000000-0000-0001-0000-000000000002')])
ORDER BY id[1], _shard_num
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0, prefer_localhost_replica = 0;

-- Both shards hold every row. The `Variant` element is kept on both shards, while the plain `Array(UUID2)` element
-- is pruned on one of them.
SELECT 'rewrite_in = 1';
SELECT id[1], _shard_num FROM remote('127.{1,2}', currentDatabase(), data_05962, reinterpretAsUInt64(id[1]))
WHERE id IN (
    CAST([toUUID('00000000-0000-0000-0000-000000000001')] AS Variant(Array(UUID), String)),
    [toUUID2('00000000-0000-0001-0000-000000000002')])
ORDER BY id[1], _shard_num
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1, prefer_localhost_replica = 0;

DROP TABLE data_05962;
