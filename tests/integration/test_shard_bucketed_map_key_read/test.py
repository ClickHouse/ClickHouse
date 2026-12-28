import uuid
import pytest
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
router = cluster.add_instance("router", main_configs=["configs/cluster.xml"])
shard1 = cluster.add_instance("shard1", main_configs=["configs/cluster.xml"])
shard2 = cluster.add_instance("shard2", main_configs=["configs/cluster.xml"])

SHARD_SETTINGS = {
    "optimize_functions_to_subcolumns": 1,
    "query_plan_remove_unused_subcolumns": 1,
    "optimize_move_to_prewhere": 0,
    "optimize_read_in_order": 0,
    "query_plan_optimize_lazy_materialization": 0,
    "enable_parallel_replicas": 0,
    "parallel_replicas_plan_based": 0,
    "serialize_query_plan": 0,
    "make_distributed_plan": 0,
    "optimize_skip_unused_shards": 0,
    "use_query_condition_cache": 0,
    "use_uncompressed_cache": 0,
    "use_columns_cache": 0,
    "merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability": 0,
}

BUCKETED_TABLE_SETTINGS = (
    "SETTINGS serialization_info_version='with_types', "
    "map_serialization_version='with_buckets', "
    "map_serialization_version_for_zero_level_parts='with_buckets', "
    "max_buckets_in_map=16, map_buckets_strategy='constant', map_buckets_min_avg_size=0, "
    "min_bytes_for_wide_part=0"
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_shard_query_log(node, table, initial_qid):
    node.query("SYSTEM FLUSH LOGS query_log")
    rows = node.query(
        "SELECT read_bytes, ProfileEvents['FileOpen'], ProfileEvents['SelectedMarksTotal'], "
        "arrayStringConcat(arrayMap(c -> replaceAll(c, char(96), ''), columns), ',') "
        "FROM system.query_log "
        "WHERE type = 'QueryFinish' AND query_kind = 'Select' AND NOT is_initial_query "
        f"AND initial_query_id = '{initial_qid}' AND has(tables, 'default.{table}')"
    ).splitlines()
    assert len(rows) == 1, rows
    read_bytes_str, file_open_str, marks_str, cols_str = rows[0].split("\t")
    return int(read_bytes_str), int(file_open_str), int(marks_str), set(cols_str.split(","))


def test_bucketed_shards_read_single_bucket_and_reduce_io():
    table = "t_wide_bucketed"
    dist = "t_wide_bucketed_dist"
    try:
        for idx, node in enumerate((shard1, shard2)):
            node.query(f"DROP TABLE IF EXISTS {table}")
            node.query(
                f"CREATE TABLE {table} (id UInt64, m Map(String, String)) "
                f"ENGINE = MergeTree ORDER BY id {BUCKETED_TABLE_SETTINGS}"
            )
            offset = idx * 4000
            node.query(
                f"INSERT INTO {table} "
                f"SELECT number + {offset}, "
                "mapFromArrays("
                "  arrayMap(j -> concat('k_', leftPad(toString(j), 3, '0')), range(160)), "
                "  arrayMap(j -> concat('payload_', toString(j), '_', repeat('x', 32)), range(160))"
                ") FROM numbers(4000)"
            )

        router.query(f"DROP TABLE IF EXISTS {dist}")
        router.query(f"CREATE TABLE {dist} (id UInt64, m Map(String, String)) ENGINE = Distributed(map_shards, default, {table})")

        qid_opt = str(uuid.uuid4())
        res_opt = router.query(
            f"SELECT count(), any(m['k_042']) FROM {dist} WHERE m['k_042'] != ''",
            settings=SHARD_SETTINGS,
            query_id=qid_opt,
        )

        qid_raw = str(uuid.uuid4())
        res_raw = router.query(
            f"SELECT count(), any(m['k_042']) FROM {dist} WHERE m['k_042'] != ''",
            settings={**SHARD_SETTINGS, "optimize_functions_to_subcolumns": 0},
            query_id=qid_raw,
        )

        assert res_opt == res_raw == f"8000\tpayload_42_{'x' * 32}\n"

        for node in (shard1, shard2):
            opt_bytes, opt_files, _, _ = get_shard_query_log(node, table, qid_opt)
            raw_bytes, raw_files, _, _ = get_shard_query_log(node, table, qid_raw)
            assert opt_bytes * 4 < raw_bytes, f"{node.name}: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"
            assert opt_files < raw_files, f"{node.name}: opt_files={opt_files} raw_files={raw_files}"

        # Also verify `m['k']` combined with `length(m)` / `empty(m)` / `notEmpty(m)` does not fall back to whole `Map`,
        # and `length(m)` / `mapContainsKey(m, ...)` reduce shard I/O significantly.
        qid_len_opt = str(uuid.uuid4())
        res_len_opt = router.query(
            f"SELECT count(), sum(length(m)), countIf(empty(m)), countIf(notEmpty(m)), any(m['k_042']) FROM {dist}",
            settings=SHARD_SETTINGS,
            query_id=qid_len_opt,
        )
        qid_len_raw = str(uuid.uuid4())
        res_len_raw = router.query(
            f"SELECT count(), sum(length(m)), countIf(empty(m)), countIf(notEmpty(m)), any(m['k_042']) FROM {dist}",
            settings={**SHARD_SETTINGS, "optimize_functions_to_subcolumns": 0},
            query_id=qid_len_raw,
        )
        assert res_len_opt == res_len_raw == f"8000\t1280000\t0\t8000\tpayload_42_{'x' * 32}\n"
        for node in (shard1, shard2):
            opt_bytes, _, _, _ = get_shard_query_log(node, table, qid_len_opt)
            raw_bytes, _, _, _ = get_shard_query_log(node, table, qid_len_raw)
            assert opt_bytes * 4 < raw_bytes, f"{node.name} len+key: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"

        qid_keys_opt = str(uuid.uuid4())
        res_keys_opt = router.query(
            f"SELECT countIf(mapContainsKey(m, 'k_042')), countIf(has(m, 'k_042')), countIf(notHas(m, 'k_042')) FROM {dist}",
            settings=SHARD_SETTINGS,
            query_id=qid_keys_opt,
        )
        qid_keys_raw = str(uuid.uuid4())
        res_keys_raw = router.query(
            f"SELECT countIf(mapContainsKey(m, 'k_042')), countIf(has(m, 'k_042')), countIf(notHas(m, 'k_042')) FROM {dist}",
            settings={**SHARD_SETTINGS, "optimize_functions_to_subcolumns": 0},
            query_id=qid_keys_raw,
        )
        assert res_keys_opt == res_keys_raw == "8000\t8000\t0\n"
        for node in (shard1, shard2):
            opt_bytes, _, _, _ = get_shard_query_log(node, table, qid_keys_opt)
            raw_bytes, _, _, _ = get_shard_query_log(node, table, qid_keys_raw)
            assert opt_bytes * 3 < raw_bytes, f"{node.name} keys: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for node in (shard1, shard2):
            node.query(f"DROP TABLE IF EXISTS {table}")


def test_prewhere_and_row_policy_subcolumn_pushdown_on_shards():
    table = "t_wide_prewhere"
    dist = "t_wide_prewhere_dist"
    try:
        for idx, node in enumerate((shard1, shard2)):
            node.query(f"DROP ROW POLICY IF EXISTS rp_wide_map ON default.{table}")
            node.query("DROP USER IF EXISTS rls_wide_user")
            node.query(f"DROP TABLE IF EXISTS {table}")
            node.query(
                f"CREATE TABLE {table} (id UInt64, m Map(String, String)) "
                f"ENGINE = MergeTree ORDER BY id {BUCKETED_TABLE_SETTINGS}"
            )
            offset = idx * 4000
            node.query(
                f"INSERT INTO {table} "
                f"SELECT number + {offset}, "
                "mapFromArrays("
                "  arrayMap(j -> concat('k_', leftPad(toString(j), 3, '0')), range(160)), "
                "  arrayMap(j -> concat('payload_', toString(j), '_', repeat('x', 32)), range(160))"
                ") FROM numbers(4000)"
            )

        router.query(f"DROP TABLE IF EXISTS {dist}")
        router.query(f"CREATE TABLE {dist} (id UInt64, m Map(String, String)) ENGINE = Distributed(map_shards, default, {table})")

        # Exercise `removeUnusedSubcolumns` PREWHERE / row-policy pushdown directly (with the analyzer shard pass off).
        plan_only_settings = {**SHARD_SETTINGS, "optimize_functions_to_subcolumns_on_shards": 0}

        # 1. Explicit PREWHERE on Distributed table (Map only in PREWHERE, not in SELECT).
        qid_pw_opt = str(uuid.uuid4())
        res_pw_opt = router.query(
            f"SELECT count(), sum(id) FROM {dist} PREWHERE m['k_042'] != ''",
            settings=plan_only_settings,
            query_id=qid_pw_opt,
        )
        qid_pw_raw = str(uuid.uuid4())
        res_pw_raw = router.query(
            f"SELECT count(), sum(id) FROM {dist} PREWHERE m['k_042'] != ''",
            settings={**plan_only_settings, "optimize_functions_to_subcolumns": 0},
            query_id=qid_pw_raw,
        )
        assert res_pw_opt == res_pw_raw == f"8000\t{sum(range(8000))}\n"
        for node in (shard1, shard2):
            opt_bytes, opt_files, _, _ = get_shard_query_log(node, table, qid_pw_opt)
            raw_bytes, raw_files, _, _ = get_shard_query_log(node, table, qid_pw_raw)
            assert opt_bytes * 4 < raw_bytes, f"{node.name} prewhere: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"
            assert opt_files < raw_files, f"{node.name} prewhere: opt_files={opt_files} raw_files={raw_files}"

        # 2. Explicit PREWHERE on one key + SELECT on a different key of the same Map.
        qid_pw_sel_opt = str(uuid.uuid4())
        res_pw_sel_opt = router.query(
            f"SELECT count(), any(m['k_099']) FROM {dist} PREWHERE m['k_042'] != ''",
            settings=plan_only_settings,
            query_id=qid_pw_sel_opt,
        )
        qid_pw_sel_raw = str(uuid.uuid4())
        res_pw_sel_raw = router.query(
            f"SELECT count(), any(m['k_099']) FROM {dist} PREWHERE m['k_042'] != ''",
            settings={**plan_only_settings, "optimize_functions_to_subcolumns": 0},
            query_id=qid_pw_sel_raw,
        )
        assert res_pw_sel_opt == res_pw_sel_raw == f"8000\tpayload_99_{'x' * 32}\n"
        for node in (shard1, shard2):
            opt_bytes, _, _, _ = get_shard_query_log(node, table, qid_pw_sel_opt)
            raw_bytes, _, _, _ = get_shard_query_log(node, table, qid_pw_sel_raw)
            assert opt_bytes * 3 < raw_bytes, f"{node.name} prewhere+select: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"

        # 3. `cluster('map_shards', view(SELECT ... FROM default.t_wide_prewhere PREWHERE m['k_042'] != ''))`.
        qid_view_opt = str(uuid.uuid4())
        res_view_opt = router.query(
            f"SELECT count(), sum(id) FROM cluster('map_shards', view(SELECT id FROM default.{table} PREWHERE m['k_042'] != ''))",
            settings=plan_only_settings,
            query_id=qid_view_opt,
        )
        qid_view_raw = str(uuid.uuid4())
        res_view_raw = router.query(
            f"SELECT count(), sum(id) FROM cluster('map_shards', view(SELECT id FROM default.{table} PREWHERE m['k_042'] != ''))",
            settings={**plan_only_settings, "optimize_functions_to_subcolumns": 0},
            query_id=qid_view_raw,
        )
        assert res_view_opt == res_view_raw == f"8000\t{sum(range(8000))}\n"
        for node in (shard1, shard2):
            opt_bytes, opt_files, _, _ = get_shard_query_log(node, table, qid_view_opt)
            raw_bytes, raw_files, _, _ = get_shard_query_log(node, table, qid_view_raw)
            assert opt_bytes * 4 < raw_bytes, f"{node.name} cluster(view PREWHERE): opt_bytes={opt_bytes} raw_bytes={raw_bytes}"
            assert opt_files < raw_files, f"{node.name} cluster(view PREWHERE): opt_files={opt_files} raw_files={raw_files}"

        # 4. Row policy on `m['k_042']` + explicit PREWHERE on `m['k_099']` + SELECT `m['k_120']` all push down together.
        for node in (shard1, shard2):
            node.query("CREATE USER rls_wide_user IDENTIFIED WITH no_password")
            node.query(f"GRANT SELECT ON default.{table} TO rls_wide_user")
            node.query(f"CREATE ROW POLICY rp_wide_map ON default.{table} FOR SELECT USING m['k_042'] != '' TO rls_wide_user")

        qid_rls_opt = str(uuid.uuid4())
        res_rls_opt = router.query(
            f"SELECT count(), any(m['k_120']) FROM remote('shard1,shard2', default, {table}, 'rls_wide_user') PREWHERE m['k_099'] != ''",
            settings=plan_only_settings,
            query_id=qid_rls_opt,
        )
        qid_rls_raw = str(uuid.uuid4())
        res_rls_raw = router.query(
            f"SELECT count(), any(m['k_120']) FROM remote('shard1,shard2', default, {table}, 'rls_wide_user') PREWHERE m['k_099'] != ''",
            settings={**plan_only_settings, "optimize_functions_to_subcolumns": 0},
            query_id=qid_rls_raw,
        )
        assert res_rls_opt == res_rls_raw == f"8000\tpayload_120_{'x' * 32}\n"
        for node in (shard1, shard2):
            opt_bytes, _, _, _ = get_shard_query_log(node, table, qid_rls_opt)
            raw_bytes, _, _, _ = get_shard_query_log(node, table, qid_rls_raw)
            assert opt_bytes * 3 < raw_bytes, f"{node.name} rls+prewhere+select: opt_bytes={opt_bytes} raw_bytes={raw_bytes}"
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for node in (shard1, shard2):
            node.query(f"DROP ROW POLICY IF EXISTS rp_wide_map ON default.{table}")
            node.query("DROP USER IF EXISTS rls_wide_user")
            node.query(f"DROP TABLE IF EXISTS {table}")


def test_heterogeneous_shards_bucketed_and_basic_or_memory():
    table = "t_hetero"
    dist = "t_hetero_dist"
    try:
        shard1.query(f"DROP TABLE IF EXISTS {table}")
        shard1.query(
            f"CREATE TABLE {table} (id UInt64, m Map(String, LowCardinality(Nullable(String))), mi Map(Int64, String)) "
            f"ENGINE = MergeTree ORDER BY id {BUCKETED_TABLE_SETTINGS}"
        )
        shard1.query(
            f"INSERT INTO {table} VALUES "
            "(1, {'a': 's1_a', 'b': 's1_b'}, {-10: 'neg', 5: 'five'}), "
            "(2, {'b': 's1_b2'}, {5: 'five2'})"
        )

        for shard2_ddl in (
            f"CREATE TABLE {table} (id UInt64, m Map(String, LowCardinality(Nullable(String))), mi Map(Int64, String)) "
            "ENGINE = MergeTree ORDER BY id SETTINGS map_serialization_version='basic', map_serialization_version_for_zero_level_parts='basic'",
            f"CREATE TABLE {table} (id UInt64, m Map(String, LowCardinality(Nullable(String))), mi Map(Int64, String)) "
            "ENGINE = Memory",
        ):
            shard2.query(f"DROP TABLE IF EXISTS {table}")
            shard2.query(shard2_ddl)
            shard2.query(
                f"INSERT INTO {table} VALUES "
                "(3, {'a': 's2_a', 'c': 's2_c'}, {5: 'five3', 20: 'twenty'}), "
                "(4, {}, {})"
            )

            router.query(f"DROP TABLE IF EXISTS {dist}")
            router.query(
                f"CREATE TABLE {dist} (id UInt64, m Map(String, LowCardinality(Nullable(String))), mi Map(Int64, String)) "
                f"ENGINE = Distributed(map_shards, default, {table})"
            )

            qid = str(uuid.uuid4())
            res_opt = router.query(
                f"SELECT id, m['a'], mi[-10], mi[5] FROM {dist} ORDER BY id",
                settings=SHARD_SETTINGS,
                query_id=qid,
            )
            qid_raw = str(uuid.uuid4())
            res_raw = router.query(
                f"SELECT id, m['a'], mi[-10], mi[5] FROM {dist} ORDER BY id",
                settings={**SHARD_SETTINGS, "optimize_functions_to_subcolumns": 0},
                query_id=qid_raw,
            )
            assert res_opt == res_raw == "1\ts1_a\tneg\tfive\n2\t\\N\t\tfive2\n3\ts2_a\t\tfive3\n4\t\\N\t\t\n"

            s1_opt_bytes, _, _, _ = get_shard_query_log(shard1, table, qid)
            s1_raw_bytes, _, _, _ = get_shard_query_log(shard1, table, qid_raw)
            assert s1_opt_bytes <= s1_raw_bytes, f"shard1 opt={s1_opt_bytes} raw={s1_raw_bytes}"

            if "map_serialization_version='basic'" in shard2_ddl:
                # Verify per-shard bucketed gating directly in the physical plan:
                # bucketed shard1 rewrites to key subcolumns, basic shard2 keeps full Map columns.
                s1_plan = shard1.query(
                    f"EXPLAIN actions = 1 SELECT id, m['a'], mi[-10], mi[5] FROM (SELECT * FROM default.{table})",
                    settings=SHARD_SETTINGS,
                )
                s2_plan = shard2.query(
                    f"EXPLAIN actions = 1 SELECT id, m['a'], mi[-10], mi[5] FROM (SELECT * FROM default.{table})",
                    settings=SHARD_SETTINGS,
                )
                assert "m.key_a" in s1_plan and "mi.key_-10" in s1_plan and "mi.key_5" in s1_plan, s1_plan
                assert "m.key_a" not in s2_plan and "mi.key_-10" not in s2_plan and "mi.key_5" not in s2_plan, s2_plan
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for node in (shard1, shard2):
            node.query(f"DROP TABLE IF EXISTS {table}")


def test_column_grants_and_row_policy_preserved_on_shards():
    table = "t_rbac"
    dist = "t_rbac_dist"
    try:
        for idx, node in enumerate((shard1, shard2)):
            node.query(f"DROP TABLE IF EXISTS {table}")
            node.query(
                f"CREATE TABLE {table} (id UInt64, secret_m Map(String, String)) "
                f"ENGINE = MergeTree ORDER BY id {BUCKETED_TABLE_SETTINGS}"
            )
            node.query(f"INSERT INTO {table} VALUES ({idx * 10 + 1}, {{'k': 'v1'}}), ({idx * 10 + 2}, {{'k': 'v2'}})")

            node.query("DROP USER IF EXISTS only_id_user, only_map_user, rls_user")
            node.query("CREATE USER only_id_user IDENTIFIED WITH no_password")
            node.query(f"GRANT SHOW COLUMNS, SELECT(id) ON default.{table} TO only_id_user")
            node.query("CREATE USER only_map_user IDENTIFIED WITH no_password")
            node.query(f"GRANT SHOW COLUMNS, SELECT(secret_m) ON default.{table} TO only_map_user")
            node.query("CREATE USER rls_user IDENTIFIED WITH no_password")
            node.query(f"GRANT SELECT ON default.{table} TO rls_user")
            node.query(f"DROP ROW POLICY IF EXISTS rp_even ON default.{table}")

        # Direct SECONDARY_QUERY-like check via cluster with explicit user credentials on shards.
        router.query(f"DROP TABLE IF EXISTS {dist}")
        router.query(f"CREATE TABLE {dist} (id UInt64, secret_m Map(String, String)) ENGINE = Distributed(map_shards, default, {table})")

        # 1. only_id_user has NO grant on `secret_m` -> must be denied even when `secret_m['k']` would be substituted.
        err = router.query_and_get_error(
            f"SELECT id, secret_m['k'] FROM remote('shard1,shard2', default, {table}, 'only_id_user')",
            settings=SHARD_SETTINGS,
        )
        assert "ACCESS_DENIED" in err or "Not enough privileges" in err, err

        # 2. only_map_user has grant ONLY on `secret_m` -> must succeed and read single bucket `secret_m.key_k`.
        qid_map = str(uuid.uuid4())
        res_map = router.query(
            f"SELECT secret_m['k'] FROM remote('shard1,shard2', default, {table}, 'only_map_user') ORDER BY secret_m['k']",
            settings=SHARD_SETTINGS,
            query_id=qid_map,
        )
        assert res_map == "v1\nv1\nv2\nv2\n"
        # Verify explain on shard under only_map_user reads `secret_m.key_k`.
        plan = shard1.query(
            f"EXPLAIN actions = 1 SELECT secret_m['k'] FROM (SELECT secret_m FROM default.{table})",
            user="only_map_user",
            settings=SHARD_SETTINGS,
        )
        assert "Output: secret_m.key_k" in plan, plan

        # 3. Row policy on shard table skips shard substitution cleanly and enforces the filter.
        for node in (shard1, shard2):
            node.query(f"CREATE ROW POLICY rp_even ON default.{table} FOR SELECT USING id % 2 = 0 TO rls_user")
        res_rls = router.query(
            f"SELECT id, secret_m['k'] FROM remote('shard1,shard2', default, {table}, 'rls_user') ORDER BY id",
            settings=SHARD_SETTINGS,
        )
        assert res_rls == "2\tv2\n12\tv2\n"
    finally:
        router.query(f"DROP TABLE IF EXISTS {dist}")
        for node in (shard1, shard2):
            node.query(f"DROP ROW POLICY IF EXISTS rp_even ON default.{table}")
            node.query("DROP USER IF EXISTS only_id_user, only_map_user, rls_user")
            node.query(f"DROP TABLE IF EXISTS {table}")
