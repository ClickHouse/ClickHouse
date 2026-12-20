import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
router = cluster.add_instance("router", main_configs=["configs/cluster.xml"])
keycols = cluster.add_instance("keycols")
pathdir = cluster.add_instance("pathdir")
schema = "id UInt64, attrs Map(String, LowCardinality(Nullable(String))), n Map(String, Int64)"
shard_sql = {"optimize_functions_to_subcolumns": 1, "enable_parallel_replicas": 0, "serialize_query_plan": 0, "log_queries": 1}


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        for shard, rows in (
            (keycols, "(1, {'a.b':'x'}, {'v':5}), (2, {'a.b':NULL}, {})"),
            (pathdir, "(3, {'a.b':'x'}, {'v':7}), (4, {}, {'v':0})"),
        ):
            shard.query(
                f"CREATE TABLE src ({schema}) ENGINE=MergeTree ORDER BY id "
                "SETTINGS map_normalize_keys=1, "
                "serialization_info_version='with_types'",
            )
            shard.query(f"INSERT INTO src VALUES {rows}")
        router.query(f"CREATE TABLE dist ({schema}) ENGINE=Distributed(map_shards, default, src)")
        assert router.query("EXISTS TABLE default.src") == "0\n"
        yield
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("source", ["dist", "cluster(map_shards, default, src)"])
def test_partial_header_and_physical_columns(source):
    query_id = str(uuid.uuid4())
    result = router.query(
        "SELECT attrs['a.b'] AS label, sum(n['v']) AS total, countIf(mapContains(attrs, 'a.b')) AS present "
        f"FROM {source} GROUP BY label ORDER BY label NULLS LAST FORMAT TSVWithNamesAndTypes",
        settings=shard_sql,
        query_id=query_id,
    )
    assert result == "label\ttotal\tpresent\nNullable(String)\tInt64\tUInt64\nx\t12\t2\n\\N\t0\t1\n"
    for shard in (keycols, pathdir):
        shard.query("SYSTEM FLUSH LOGS query_log")
        rows = shard.query(
            "SELECT arrayStringConcat(arrayMap(c -> replaceAll(c, char(96), ''), columns), ',') "
            "FROM system.query_log WHERE current_database = currentDatabase() AND type='QueryFinish' AND query_kind='Select' "
            f"AND NOT is_initial_query AND initial_query_id='{query_id}' AND has(tables, 'default.src')"
        ).splitlines()
        assert len(rows) == 1, rows
        assert set(rows[0].split(',')) == {f"default.src.{name}" for name in ("attrs.key_a.b", "n.key_v", "attrs.exists_a.b")}


def test_cluster_view_without_local_source():
    # The SQL inside view() names a table available on both shards, but not on the coordinator.
    assert router.query(
        "SELECT sum(total) FROM cluster(map_shards, view(SELECT sum(n['v']) AS total "
        "FROM default.src PREWHERE ifNull(attrs['a.b'], '') IN ('x', 'y')))",
        settings=shard_sql,
    ) == "12\n"


def test_heterogeneous_shard_map_order_merge():
    table = "hetero_order"
    dist = "hetero_order_dist"
    try:
        for shard, map_settings in (
            (keycols, "map_serialization_version='with_buckets', map_serialization_version_for_zero_level_parts='with_buckets', map_normalize_keys=0"),
            (pathdir, "map_normalize_keys=1"),
        ):
            shard.query(
                f"CREATE TABLE {table} (id UInt64, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id "
                f"SETTINGS {map_settings}, "
                "serialization_info_version='with_types', min_bytes_for_wide_part=0, min_rows_for_wide_part=0, "
                "max_buckets_in_map=4, map_buckets_min_avg_size=0, map_buckets_strategy='constant'",
            )
            shard.query(f"INSERT INTO {table} VALUES (1, {{'z':1,'a':2,'z':3}})")

        # The multi-bucket stream reconstructs the input order; only the key-index shard canonicalizes it.
        assert keycols.query(
            "SELECT has(substreams, 'm.bucket_indexes') FROM system.parts_columns "
            f"WHERE database='default' AND table='{table}' AND column='m' AND active"
        ) == "1\n"
        assert keycols.query(f"SELECT m FROM {table}") == "{'z':1,'a':2,'z':3}\n"
        assert pathdir.query(f"SELECT m FROM {table}") == "{'a':2,'z':1}\n"
        router.query(f"CREATE TABLE {dist} (id UInt64, m Map(String, Int64)) ENGINE=Distributed(map_shards, default, {table})")
        assert router.query(f"SELECT m, count() FROM {dist} GROUP BY m ORDER BY m") == (
            "{'a':2,'z':1}\t1\n"
            "{'z':1,'a':2,'z':3}\t1\n"
        )
        assert router.query(f"SELECT sum(m['z']), sum(length(m)) FROM {dist}") == "2\t5\n"
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for shard in (keycols, pathdir):
            shard.query(f"DROP TABLE IF EXISTS {table}")


def test_shard_row_policy_bailout():
    # Active SELECT row policy on a shard referencing the Map column must bail out of shard
    # key substitution cleanly instead of conflicting with logical_map_identifiers.
    try:
        keycols.query("CREATE ROW POLICY pol_src ON default.src FOR SELECT USING length(n) > 0 AND n['v'] >= 5 TO default")
        result = router.query(
            "SELECT id, attrs['a.b'], n['v'], mapContains(attrs, 'a.b') FROM dist ORDER BY id",
            settings=shard_sql,
        )
        assert result == "1\tx\t5\t1\n3\tx\t7\t1\n4\t\\N\t0\t0\n"
    finally:
        keycols.query("DROP ROW POLICY IF EXISTS pol_src ON default.src")


def test_shard_alias_column_grant():
    # StorageAlias re-checks TargetAccess on its physical `column_names`; it must not enable
    # planner subcolumn substitution on shards or column-level GRANT SELECT(attrs) breaks.
    try:
        keycols.query("CREATE TABLE default.alias_src ENGINE = Alias(default, src)")
        keycols.query("CREATE USER IF NOT EXISTS u_alias IDENTIFIED WITH no_password")
        keycols.query("GRANT SELECT(id, attrs) ON default.src TO u_alias")
        keycols.query("GRANT SELECT(id, attrs) ON default.alias_src TO u_alias")
        result = keycols.query(
            "SELECT id, attrs['a.b'], mapContains(attrs, 'a.b') "
            "FROM remote('127.0.0.1:9000', default, alias_src, 'u_alias', '') ORDER BY id",
            settings=shard_sql,
        )
        assert result == "1\tx\t1\n2\t\\N\t1\n"
    finally:
        keycols.query("DROP USER IF EXISTS u_alias")
        keycols.query("DROP TABLE IF EXISTS default.alias_src")


def test_heterogeneous_shards_mixed_parts_rewrite_and_exactness():
    # Shard 1 (`keycols`): starts `basic + map_normalize_keys=0` (unsorted 32-key part), then enables
    # `map_normalize_keys=1` and inserts a second normalized part (mixed parts on one shard).
    # Shard 2 (`pathdir`): `with_buckets + map_normalize_keys=0` (unsorted 32-key part).
    # Distributed query must return exact results across both shards AND rewrite subcolumns on Shard 1.
    table = "hetero_mix_shard"
    dist = "hetero_mix_shard_dist"
    try:
        keycols.query(
            f"CREATE TABLE {table} (id UInt64, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id "
            "SETTINGS serialization_info_version='with_types', map_serialization_version='basic', "
            "map_serialization_version_for_zero_level_parts='basic', map_normalize_keys=0, min_bytes_for_wide_part=0"
        )
        pathdir.query(
            f"CREATE TABLE {table} (id UInt64, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id "
            "SETTINGS serialization_info_version='with_types', map_serialization_version='with_buckets', "
            "map_serialization_version_for_zero_level_parts='with_buckets', map_normalize_keys=0, min_bytes_for_wide_part=0"
        )
        insert_reverse_sql = (
            f"INSERT INTO {table} SELECT number + {{base}}, "
            "mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(31 - i), 2, '0')), range(32)), "
            "arrayMap(i -> toInt64((number + {base}) * 100 + (31 - i)), range(32))) FROM numbers(4)"
        )
        keycols.query(insert_reverse_sql.format(base=0))
        keycols.query(f"ALTER TABLE {table} MODIFY SETTING map_normalize_keys=1")
        keycols.query(insert_reverse_sql.format(base=100))
        pathdir.query(insert_reverse_sql.format(base=200))

        router.query(f"CREATE TABLE {dist} (id UInt64, m Map(String, Int64)) ENGINE=Distributed(map_shards, default, {table})")

        q = (
            f"SELECT id, m['k_00'], m['k_15'], m['k_16'], m['k_31'], mapContains(m, 'k_00'), mapContains(m, 'absent') "
            f"FROM {dist} ORDER BY id"
        )
        qid_opt = str(uuid.uuid4())
        res_opt = router.query(q, settings=shard_sql, query_id=qid_opt)
        res_raw = router.query(q, settings={**shard_sql, "optimize_functions_to_subcolumns": 0})
        assert res_opt == res_raw
        assert len(res_opt.splitlines()) == 12

        # Both Shard 1 (`basic + map_normalize_keys=1`) AND Shard 2 (`with_buckets + map_normalize_keys=0`)
        # substitute physical `key_*` / `exists_*` subcolumns on the shard without reading full `m`.
        for shard in (keycols, pathdir):
            shard.query("SYSTEM FLUSH LOGS query_log")
            cols = shard.query(
                "SELECT arrayStringConcat(arrayMap(c -> replaceAll(c, char(96), ''), columns), ',') "
                "FROM system.query_log WHERE current_database = currentDatabase() AND type='QueryFinish' AND query_kind='Select' "
                f"AND NOT is_initial_query AND initial_query_id='{qid_opt}' AND has(tables, 'default.{table}')"
            ).splitlines()
            assert len(cols) == 1, cols
            col_set = set(cols[0].split(","))
            assert f"default.{table}.m.key_k_00" in col_set
            assert f"default.{table}.m.exists_k_00" in col_set
            assert f"default.{table}.m" not in col_set
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for shard in (keycols, pathdir):
            shard.query(f"DROP TABLE IF EXISTS {table}")


def test_non_string_comparable_keys_on_shard():
    table = "int_key_shard"
    dist = "int_key_shard_dist"
    try:
        for shard, rows in (
            (keycols, "(1, {20:'b', 5:'a', 20:'dup'}), (2, {-10:'neg', 5:'a2'})"),
            (pathdir, "(3, {100:'c', 5:'a3'}), (4, {})"),
        ):
            shard.query(
                f"CREATE TABLE {table} (id UInt64, mi Map(Int64, String)) ENGINE=MergeTree ORDER BY id "
                "SETTINGS serialization_info_version='with_types', map_normalize_keys=1, min_bytes_for_wide_part=0"
            )
            shard.query(f"INSERT INTO {table} VALUES {rows}")
        router.query(f"CREATE TABLE {dist} (id UInt64, mi Map(Int64, String)) ENGINE=Distributed(map_shards, default, {table})")

        qid = str(uuid.uuid4())
        res = router.query(
            f"SELECT id, mi[5], mi[-10], mi[20], mapContains(mi, 5), mapContains(mi, 999) FROM {dist} ORDER BY id",
            settings=shard_sql,
            query_id=qid,
        )
        assert res == "1\ta\t\tb\t1\t0\n2\ta2\tneg\t\t1\t0\n3\ta3\t\t\t1\t0\n4\t\t\t\t0\t0\n"
        for shard in (keycols, pathdir):
            shard.query("SYSTEM FLUSH LOGS query_log")
            cols = shard.query(
                "SELECT arrayStringConcat(arrayMap(c -> replaceAll(c, char(96), ''), columns), ',') "
                "FROM system.query_log WHERE current_database = currentDatabase() AND type='QueryFinish' AND query_kind='Select' "
                f"AND NOT is_initial_query AND initial_query_id='{qid}' AND has(tables, 'default.{table}')"
            ).splitlines()
            assert len(cols) == 1, cols
            col_set = set(cols[0].split(","))
            assert f"default.{table}.mi.key_5" in col_set
            assert f"default.{table}.mi.key_-10" in col_set
            assert f"default.{table}.mi.exists_5" in col_set
            assert f"default.{table}.mi" not in col_set
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for shard in (keycols, pathdir):
            shard.query(f"DROP TABLE IF EXISTS {table}")


def test_mutation_serialization_json_stamps():
    # Verify on-disk `serialization.json` stamps for MutateTask Path A (full rewrite upgrades)
    # and Path B (Wide hardlink safety, no false downgrade on ADD COLUMN, patch normalization).
    def active_part_has_stamp(node, table_name):
        paths = [
            p.strip()
            for p in node.query(
                f"SELECT path FROM system.parts WHERE database='default' AND table='{table_name}' AND active AND NOT startsWith(name, 'patch-')"
            ).splitlines()
            if p.strip()
        ]
        assert len(paths) == 1, paths
        out = node.exec_in_container(
            ["bash", "-c", f"test -f '{paths[0]}serialization.json' && cat '{paths[0]}serialization.json' || true"]
        )
        return '"map_normalize_keys":true' in out

    t_wide = "mut_stamp_wide"
    t_compact = "mut_stamp_compact"
    try:
        keycols.query(
            f"CREATE TABLE {t_wide} (id UInt64, tag String, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id "
            "SETTINGS serialization_info_version='basic', map_serialization_version='basic', "
            "map_serialization_version_for_zero_level_parts='basic', map_normalize_keys=0, "
            "min_bytes_for_wide_part=0, min_rows_for_wide_part=0, "
            "enable_block_number_column=1, enable_block_offset_column=1"
        )
        keycols.query(f"INSERT INTO {t_wide} VALUES (1, 'a', {{'z': 1, 'a': 2}}), (2, 'b', {{'y': 3, 'b': 4}})")
        assert not active_part_has_stamp(keycols, t_wide)

        keycols.query(f"ALTER TABLE {t_wide} MODIFY SETTING serialization_info_version='with_types', map_normalize_keys=1")
        # Path B hardlink on un-normalized Wide part: MUST NOT stamp `map_normalize_keys=true`.
        keycols.query(f"ALTER TABLE {t_wide} UPDATE tag = 'w1' WHERE id = 1 SETTINGS mutations_sync = 1")
        assert not active_part_has_stamp(keycols, t_wide)

        # Path A full rewrite (`REWRITE PARTS`) upgrades the single cold part in one step.
        keycols.query(f"ALTER TABLE {t_wide} REWRITE PARTS SETTINGS mutations_sync = 1")
        assert active_part_has_stamp(keycols, t_wide)
        assert keycols.query(f"SELECT mapKeys(m) FROM {t_wide} WHERE id = 1") == "['a','z']\n"

        # Path B on already-normalized Wide part after ADD COLUMN DEFAULT: MUST KEEP stamp `true`.
        keycols.query(f"ALTER TABLE {t_wide} ADD COLUMN m2 Map(String, Int64) DEFAULT map('z', toInt64(9), 'a', toInt64(1))")
        keycols.query(f"ALTER TABLE {t_wide} UPDATE tag = 'w2' WHERE id = 2 SETTINGS mutations_sync = 1")
        assert active_part_has_stamp(keycols, t_wide)

        # Un-normalized lightweight UPDATE patch + unrelated heavy UPDATE: normalizes patched `m` & keeps stamp `true`.
        keycols.query(f"ALTER TABLE {t_wide} MODIFY SETTING map_normalize_keys=0")
        keycols.query(
            f"UPDATE {t_wide} SET m = map('z', toInt64(99), 'a', toInt64(11), 'z', toInt64(55)) "
            "WHERE id = 1 SETTINGS enable_lightweight_update = 1"
        )
        keycols.query(f"ALTER TABLE {t_wide} MODIFY SETTING map_normalize_keys=1")
        keycols.query(f"ALTER TABLE {t_wide} UPDATE tag = 'w3' WHERE id = 2 SETTINGS mutations_sync = 1")
        assert active_part_has_stamp(keycols, t_wide)
        assert keycols.query(f"SELECT mapKeys(m), m['a'], m['z'] FROM {t_wide} WHERE id = 1") == "['a','z']\t11\t99\n"

        # Compact legacy part (`version=0`) + unrelated UPDATE (Path A): bumps version to WITH_TYPES & stamps `true`.
        keycols.query(
            f"CREATE TABLE {t_compact} (id UInt64, tag String, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id "
            "SETTINGS serialization_info_version='basic', map_serialization_version='basic', "
            "map_serialization_version_for_zero_level_parts='basic', map_normalize_keys=0, "
            "min_bytes_for_wide_part=1000000000, min_rows_for_wide_part=1000000000"
        )
        keycols.query(f"INSERT INTO {t_compact} VALUES (1, 'a', {{'z': 1, 'a': 2}})")
        assert not active_part_has_stamp(keycols, t_compact)
        keycols.query(f"ALTER TABLE {t_compact} MODIFY SETTING serialization_info_version='with_types', map_normalize_keys=1")
        keycols.query(f"ALTER TABLE {t_compact} UPDATE tag = 'c1' WHERE id = 1 SETTINGS mutations_sync = 1")
        assert active_part_has_stamp(keycols, t_compact)
        assert keycols.query(f"SELECT mapKeys(m), m['a'], m['z'] FROM {t_compact} WHERE id = 1") == "['a','z']\t2\t1\n"
    finally:
        keycols.query(f"DROP TABLE IF EXISTS {t_wide}")
        keycols.query(f"DROP TABLE IF EXISTS {t_compact}")
