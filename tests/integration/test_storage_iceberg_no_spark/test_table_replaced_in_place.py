import os

from helpers.iceberg_utils import (
    create_iceberg_table,
    get_uuid_str,
)

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


def replace_table_in_place(instance, first_table, second_table):
    """Recreate `first_table` as a new incarnation with the content of `second_table`.

    The two names must be of equal length: the second incarnation's metadata is relocated
    byte-for-byte, and the Avro manifests only survive a length-preserving rename.
    """
    root = "/var/lib/clickhouse/user_files/iceberg_data/default"
    first_root = f"{root}/{first_table}"
    second_root = f"{root}/{second_table}"

    # Move it onto the first table's root, the way an external writer replacing the table
    # in place would leave it. The first incarnation's data files are deliberately left
    # behind and only the metadata is replaced, so that reading the stale metadata still
    # resolves and returns the previous table's rows instead of raising.
    #
    # Every path below is passed as a separate argv element rather than interpolated into a
    # shell command line, so no part of a generated name can be taken for shell syntax. Only
    # the two steps that genuinely need a shell - the glob and the pipeline - go through
    # `bash -c`, and they take their paths and names from positional arguments.
    relocate = [
        ["bash", "-c", 'set -e; mv -- "$1"/data/* "$2"/data/', "_", second_root, first_root],
        ["rm", "-rf", "--", f"{first_root}/metadata"],
        ["mv", "--", f"{second_root}/metadata", f"{first_root}/metadata"],
        ["rm", "-rf", "--", second_root],
        [
            "bash",
            "-c",
            'set -e -o pipefail; LC_ALL=C grep -rla -- "$1" "$3" '
            '| xargs -r -I{} sed -i "s/$1/$2/g" {}',
            "_",
            second_table,
            first_table,
            first_root,
        ],
    ]
    for command in relocate:
        instance.exec_in_container(command, user="root")


def test_table_replaced_in_place(started_cluster_iceberg_no_spark):
    """An external writer drops and recreates the table at the same storage root.

    The recreated table has a new `table-uuid` and restarts the metadata numbering, so a
    reused `IcebergMetadata` object must not keep serving the previous table's
    `metadata.json` out of `IcebergMetadataFilesCache`, which is keyed by the table UUID.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]

    suffix = get_uuid_str()
    # The two names must be of equal length: the second incarnation's metadata is relocated
    # byte-for-byte, and the Avro manifests only survive a length-preserving rename.
    first_table = "test_table_replaced_in_place_a_" + suffix
    second_table = "test_table_replaced_in_place_b_" + suffix

    create_iceberg_table("local", instance, first_table, started_cluster_iceberg_no_spark, "(x String, y Int64)")
    instance.query(f"INSERT INTO {first_table} VALUES ('old', 1);")

    # Warm the metadata content cache under the first incarnation's table UUID.
    assert instance.query(f"SELECT x, y FROM {first_table} ORDER BY y").strip() == "old\t1"

    # Build the second incarnation as an independent Iceberg table: it gets its own
    # `table-uuid` and its own metadata numbering, restarted from the beginning.
    create_iceberg_table("local", instance, second_table, started_cluster_iceberg_no_spark, "(x String, y Int64)")
    instance.query(f"INSERT INTO {second_table} VALUES ('new', 2), ('new', 3);")
    instance.query(f"DROP TABLE {second_table}")

    replace_table_in_place(instance, first_table, second_table)

    assert instance.query(f"SELECT x, y FROM {first_table} ORDER BY y").strip() == "new\t2\nnew\t3"

    # Control: with the metadata content cache off the stale key cannot be hit at all,
    # so this must hold both before and after the fix.
    assert (
        instance.query(
            f"SELECT x, y FROM {first_table} ORDER BY y",
            settings={"use_iceberg_metadata_files_cache": 0},
        ).strip()
        == "new\t2\nnew\t3"
    )



def test_table_replaced_in_place_selected_by_last_updated_ms(started_cluster_iceberg_no_spark):
    """Same replacement, with the latest metadata file chosen by `last-updated-ms`.

    Ranking the candidates reads every metadata file through the content cache under the
    trusted UUID. Right after the replacement that is still the previous table's UUID, so a
    file cached for the previous table supplies its stale `last-updated-ms` and can make an
    older file of the new table win. Only the previous table's `v2` is cached here, so the
    replacement's `v2` is ranked with the old timestamp and its empty `v1` would be served.
    """
    instance = started_cluster_iceberg_no_spark.instances["node1"]

    suffix = get_uuid_str()
    first_table = "test_table_replaced_by_last_updated_a_" + suffix
    second_table = "test_table_replaced_by_last_updated_b_" + suffix
    root = "/var/lib/clickhouse/user_files/iceberg_data/default"

    create_iceberg_table(
        "local",
        instance,
        first_table,
        started_cluster_iceberg_no_spark,
        "(x String, y Int64)",
        additional_settings=["iceberg_recent_metadata_file_by_last_updated_ms_field = 1"],
    )
    instance.query(f"INSERT INTO {first_table} VALUES ('old', 1);")

    # Model the cleanup of previous metadata versions, so that only `v2` of the first table
    # gets into the metadata content cache.
    instance.exec_in_container(
        ["bash", "-c", 'set -e; rm -f -- "$1"/metadata/v1.metadata.json "$1"/metadata/v1-*.metadata.json', "_", f"{root}/{first_table}"],
        user="root",
    )
    instance.query(f"DETACH TABLE {first_table} SYNC")
    instance.query(f"ATTACH TABLE {first_table}")
    instance.query("SYSTEM DROP ICEBERG METADATA CACHE")
    assert instance.query(f"SELECT x, y FROM {first_table} ORDER BY y").strip() == "old\t1"

    create_iceberg_table("local", instance, second_table, started_cluster_iceberg_no_spark, "(x String, y Int64)")
    instance.query(f"INSERT INTO {second_table} VALUES ('new', 2), ('new', 3);")
    instance.query(f"DROP TABLE {second_table}")

    replace_table_in_place(instance, first_table, second_table)

    assert instance.query(f"SELECT x, y FROM {first_table} ORDER BY y").strip() == "new\t2\nnew\t3"
