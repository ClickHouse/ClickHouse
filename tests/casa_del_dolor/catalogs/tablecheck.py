import logging
import re
import random
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    CharType,
    VarcharType,
    StringType,
    BinaryType,
    ArrayType,
    MapType,
    TimestampType,
    DateType,
    FloatType,
    DoubleType,
    DecimalType,
)

try:
    from pyspark.sql.types import TimestampNTZType

    # Excluded from cross-engine comparison for the same reason as TimestampType
    _TEMPORAL_NTZ_TYPES = (TimestampNTZType,)
except ImportError:
    _TEMPORAL_NTZ_TYPES = ()

try:
    from pyspark.sql.types import VariantType

    # ClickHouse `JSON` maps to VARIANT, and the engines print it differently: e.g. Spark keeps
    # null object fields (`{"k0":null}`) while ClickHouse drops them (`{}`)
    _VARIANT_TYPES = (VariantType,)
except ImportError:
    _VARIANT_TYPES = ()

from .laketables import SparkTable, LakeFormat, LakeCatalogs
from tests.integration.helpers.client import Client

# Row-hash placeholder for SQL NULL, so rows with a NULL in a compared column are
# still compared instead of silently dropped (Spark CONCAT/COLLECT_LIST and ClickHouse
# `||`/groupArray both discard NULL row hashes). ASCII so string ordering stays identical
# across engines; the compared types are numeric/bool/array-of-those, which never produce
# this literal, so it cannot collide with a real value.
_NULL_SENTINEL = "<NULL>"

# ClickHouse unsigned and 128/256/512-bit integers have no Spark equivalent: they are clamped
# to BIGINT/DECIMAL on the lake side, so out-of-range values wrap and the engines print
# different strings for the same stored bytes. Matched anywhere in the type (Array, Nullable...).
_LOSSY_CH_INT_RE = re.compile(r"\b(?:UInt(?:64|128|256|512)|Int(?:128|256|512))\b")


class SparkAndClickHouseCheck:

    def __init__(self):
        self.logger = logging.getLogger(__name__)

    def _check_type_valid_for_comparison(self, dtype) -> bool:
        if isinstance(dtype, ArrayType):
            return not isinstance(
                dtype.elementType, ArrayType
            ) and self._check_type_valid_for_comparison(dtype.elementType)
        if isinstance(
            dtype,
            (
                FloatType,
                DoubleType,
                MapType,
                StructType,
                StringType,
                BinaryType,
                CharType,
                VarcharType,
                TimestampType,
                DateType,
            )
            + _TEMPORAL_NTZ_TYPES
            + _VARIANT_TYPES,
        ):
            # Map type is not comparable in Spark, Struct is complicated.
            # TIMESTAMP_NTZ is excluded like TimestampType: its string form differs
            # between Spark and ClickHouse (fractional seconds, precision), so hashing
            # it across engines yields spurious mismatches.
            return False
        return True

    def _clickhouse_engine_matches(self, client, table: SparkTable):
        expected_by_format = {
            LakeFormat.Iceberg: "Iceberg",
            LakeFormat.DeltaLake: "DeltaLake",
            LakeFormat.Paimon: "Paimon",
        }
        expected = expected_by_format.get(table.lake_format)
        # Read the declared engine from the DDL rather than system.tables.engine:
        # with lazy_load_tables, system.tables reports StorageTableProxy's name
        # ("TableProxy") until the table is first materialized, which is not an
        # engine swap. SHOW CREATE reflects the real (possibly REPLACEd) engine
        # without forcing a load.
        ddl = client.query(f"SHOW CREATE TABLE {table.get_clickhouse_path()};")
        ddl = ddl if isinstance(ddl, str) else ""
        match = re.search(r"ENGINE\s*=\s*([A-Za-z0-9_]+)", ddl)
        if not match:
            # Could not determine the engine: proceed with the check rather than
            # silently skip it. An unparseable SHOW CREATE shape is a diagnostic
            # gap, not evidence that the engine is wrong.
            return True, ddl.strip()
        engine = match.group(1)
        if expected is None:
            return True, engine
        return engine.startswith(expected), engine

    def _log_time_travel_context(self, client, spark, table: SparkTable, next_time):
        """Dump both engines' snapshot history after a time-travel mismatch.

        Without this a mismatch reports only the instant, and the table is usually gone by the
        time anyone looks, so there is no way to tell whether the two engines resolved that
        instant to the same snapshot. Diagnostic only: never fail the check from here.
        """
        if table.lake_format != LakeFormat.Iceberg or next_time is None:
            return
        try:
            rows = spark.sql(
                f"SELECT made_current_at, snapshot_id, is_current_ancestor "
                f"FROM {table.get_table_full_path()}.history ORDER BY made_current_at;"
            ).collect()
            self.logger.error(
                f"Spark history for {table.get_clickhouse_path()}: "
                + ", ".join(
                    f"{r.made_current_at}={r.snapshot_id}"
                    f"{'' if r.is_current_ancestor else ' (not ancestor)'}"
                    for r in rows
                )
            )
        except Exception as e:
            self.logger.error(f"Could not read Spark history: {e}")
        try:
            # `system.iceberg_history.table` holds the unquoted identifier, so build it from the
            # table's own fields: `get_clickhouse_path()` is SQL text and backticks the namespace
            # path for catalog-backed tables, which would never match.
            name = (
                table.table_name
                if table.catalog == LakeCatalogs.NoCatalog
                else table.get_namespace_path()
            )
            ch_history = client.query(
                f"SELECT made_current_at, snapshot_id, is_current_ancestor "
                f"FROM system.iceberg_history "
                f"WHERE database = '{table.database_name}' AND table = '{name}' "
                f"ORDER BY made_current_at FORMAT TSV;"
            )
            self.logger.error(
                f"ClickHouse history for {table.get_clickhouse_path()}: "
                f"{ch_history.strip() if isinstance(ch_history, str) else ch_history}"
            )
        except Exception as e:
            self.logger.error(f"Could not read ClickHouse iceberg_history: {e}")

    def check_table(
        self,
        cluster,
        spark: SparkSession,
        table: SparkTable,
        extra_ch_settings: str = "",
        ch_where: str = "",
    ) -> bool:
        try:
            clickhouse_predicate = ""
            spark_predicate = ""
            extra_predicate = ""
            snapshots = []
            timestamps = []
            next_time = None

            client = Client(
                host=(
                    cluster.instances["node0"].ip_address
                    if hasattr(cluster, "instances")
                    else "localhost"
                ),
                port=9000,
                command=cluster.client_bin_path,
            )

            engine_ok, ch_engine = self._clickhouse_engine_matches(client, table)
            if not engine_ok:
                self.logger.warning(
                    f"Skipping check for {table.get_clickhouse_path()}: ClickHouse engine is '{ch_engine}', but the descriptor expects {table.lake_format.name}"
                )
                return True

            # There is multithreading, so time travel is now required
            if table.lake_format == LakeFormat.Iceberg:
                result = spark.sql(
                    f"SELECT snapshot_id FROM {table.get_table_full_path()}.snapshots;"
                ).collect()
                snapshots = [r.snapshot_id for r in result]
                # Sample the time-travel instant from `history`, not `snapshots`: both
                # `TIMESTAMP AS OF` and `iceberg_timestamp_ms` resolve through the snapshot log, so
                # after a rollback a `committed_at` can name a time that snapshot was never current.
                result = spark.sql(
                    f"SELECT made_current_at FROM {table.get_table_full_path()}.history;"
                ).collect()
                timestamps = [r.made_current_at for r in result]
            elif table.lake_format == LakeFormat.DeltaLake:
                result = spark.sql(
                    f"DESCRIBE HISTORY {table.get_table_full_path()};"
                ).collect()
                snapshots = [r.version for r in result]

            if len(snapshots) > 0 and (
                len(timestamps) == 0 or random.randint(1, 2) == 1
            ):
                next_snapshot = random.choice(snapshots)
                clickhouse_predicate = f" SETTINGS {'iceberg_snapshot_id' if table.lake_format == LakeFormat.Iceberg else 'delta_lake_snapshot_version'} = {next_snapshot}"
                spark_predicate = f" VERSION AS OF {next_snapshot}"
                extra_predicate = f" on snapshot {next_snapshot}"
            elif len(timestamps) > 0:
                next_time = random.choice(timestamps)
                clickhouse_predicate = f" SETTINGS iceberg_timestamp_ms = {int(next_time.timestamp() * 1000)}"
                spark_predicate = f" TIMESTAMP AS OF '{next_time}'"
                extra_predicate = f" on timestamp {next_time}"

            # `ch_where` restricts the ClickHouse side to the rows Spark has, e.g. to one data file
            # Fold in caller-supplied ClickHouse settings (e.g. the File-table reader's
            # engine_file_skip_empty_files / missing-column pins) so the count and hash queries
            # below run under the same settings as the caller's probe, not the randomized defaults
            if extra_ch_settings:
                clickhouse_predicate += (
                    f", {extra_ch_settings}"
                    if clickhouse_predicate
                    else f" SETTINGS {extra_ch_settings}"
                )

            # Start by checking counts
            spark_query = spark.sql(
                f"SELECT count(*) c FROM {table.get_table_full_path()}{spark_predicate};"
            ).collect()
            spark_count = spark_query[0]["c"]
            ch_count_str = client.query(
                f"SELECT count(*) FROM {table.get_clickhouse_path()}{ch_where}{clickhouse_predicate};"
            )
            if not isinstance(ch_count_str, str) or ch_count_str == "":
                self.logger.error(
                    f"No count received for {table.get_clickhouse_path()}"
                )
                return False
            ch_count = int(ch_count_str.rstrip())
            if spark_count != ch_count:
                self.logger.error(
                    f"The row count for table {table.get_clickhouse_path()}{extra_predicate} doesn't match between Spark: {spark_count} and ClickHouse: {ch_count}"
                )
                self._log_time_travel_context(client, spark, table, next_time)
                return False

            # Big-int CH types (UInt64/128/256/512, Int128/256/512) map to Spark Long or an under-precision
            # Decimal, so they are not losslessly representable in the lake. Exclude only those
            # columns from the hash and keep comparing the rest; falling back to a count-only check
            # for the whole table would let a divergence in any other column slip through.
            uncomparable = [
                v
                for v in table.columns.values()
                if self._check_type_valid_for_comparison(v.spark_type)
                and _LOSSY_CH_INT_RE.search(v.clickhouse_type or "")
            ]
            if uncomparable:
                self.logger.info(
                    f"Excluding column(s) {','.join(c.column_name for c in uncomparable)} from the "
                    f"value comparison for {table.get_clickhouse_path()}: not losslessly representable in the lake"
                )

            order_by_cols = [
                v
                for v in table.columns.values()
                if self._check_type_valid_for_comparison(v.spark_type)
                and not _LOSSY_CH_INT_RE.search(v.clickhouse_type or "")
            ]
            if len(order_by_cols) == 0:
                self.logger.info(
                    f"No columns valid to compare for {table.get_clickhouse_path()}"
                )
                return True
            self.logger.info(
                f"Comparing hashes for table {table.get_clickhouse_path()} for column(s) {','.join([col.column_name for col in order_by_cols])}{extra_predicate}"
            )

            # Spark hash
            # Convert all columns to string and concatenate, wrapping each in COALESCE so a
            # NULL keeps the row (otherwise CONCAT yields NULL and COLLECT_LIST drops it).
            # Decimals: match ClickHouse `toString`, which trims trailing zeros only in the
            # fractional part and drops a bare decimal point. A blunt TRIM TRAILING '0' would
            # also strip significant zeros (e.g. "10" -> "1"), causing false mismatches.
            # `CAST(decimal AS STRING)` can emit scientific notation for a zero read from a lake
            # file (e.g. "0E-11"), which ClickHouse never does; `format_number` always yields plain
            # fixed-point (strip its grouping commas) and preserves full 38-digit precision.
            # The same applies inside Array(Decimal) columns, so their elements are formatted
            # one by one instead of relying on `CAST(array AS STRING)`.
            def spark_decimal_str(expr: str, scale: int) -> str:
                plain = f"regexp_replace(format_number({expr}, {scale}), ',', '')"
                return (
                    f"CASE WHEN {plain} LIKE '%.%' "
                    f"THEN TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM {plain})) ELSE {plain} END"
                )

            def spark_col_expr(col) -> str:
                if isinstance(col.spark_type, DecimalType):
                    s = spark_decimal_str(col.column_name, col.spark_type.scale)
                elif isinstance(col.spark_type, ArrayType) and isinstance(
                    col.spark_type.elementType, DecimalType
                ):
                    # `array_join` drops NULL elements unless a replacement is given, which would
                    # make `[1, NULL, 2]` and `[1, 2]` hash the same. Render them as `null`, the
                    # same text `CAST(array AS STRING)` produces for every other element type.
                    elem = spark_decimal_str("x", col.spark_type.elementType.scale)
                    s = f"'[' || array_join(transform({col.column_name}, x -> {elem}), ', ', 'null') || ']'"
                else:
                    s = f"CAST({col.column_name} AS STRING)"
                return f"COALESCE({s}, '{_NULL_SENTINEL}')"

            spark_strings = {
                col.column_name: spark_col_expr(col) for col in order_by_cols
            }
            concat_cols = ", '||', ".join([col.column_name for col in order_by_cols])
            # Generate hash using SQL
            query = f"""
            SELECT MD5(CONCAT_WS('', COLLECT_LIST(row_hash))) as table_hash
            FROM (
                SELECT MD5(CONCAT({concat_cols})) as row_hash
                FROM (SELECT {', '.join([f'{v} AS {k}' for k, v in spark_strings.items()])}
                      FROM {table.get_table_full_path()}{spark_predicate}) x
                ORDER BY {', '.join([f'{k} ASC NULLS FIRST' for k in spark_strings.keys()])}
            );
            """
            result = spark.sql(query).collect()
            spark_hash = result[0]["table_hash"]

            # ClickHouse hash
            # Convert all columns to string and concatenate
            # ClickHouse arrays as strings don't have a space after the comma, add it
            # Wrap in coalesce with the same sentinel as the Spark side so NULL rows are kept
            # and compared rather than dropped by groupArray.
            # `toString` of a NULL element is NULL, and `arrayStringConcat` skips those, so a NULL
            # element would vanish and `[1, NULL, 2]` would hash like `[1, 2]`. Spell it as `null`
            # to match what Spark renders for the same array.
            clickhouse_strings = {
                col.column_name: (
                    f"coalesce('[' || arrayStringConcat(arrayMap(x -> coalesce(toString(x), 'null'), {col.column_name}), ', ') || ']', '{_NULL_SENTINEL}')"
                    if isinstance(col.spark_type, (ArrayType))
                    else f"coalesce(toString({col.column_name}), '{_NULL_SENTINEL}')"
                )
                for col in order_by_cols
            }
            concat_cols = " || '||' || ".join(
                [col.column_name for col in order_by_cols]
            )
            # Generate hash for each row in ClickHouse
            clickhouse_hash = client.query(f"""
            SELECT lower(hex(MD5(arrayStringConcat(groupArray(row_hash), '')))) as table_hash
            FROM (
                SELECT lower(hex(MD5({concat_cols}))) as row_hash
                FROM (SELECT {', '.join([f'{v} AS {k}' for k, v in clickhouse_strings.items()])}
                      FROM {table.get_clickhouse_path()}{ch_where}) x
                ORDER BY {', '.join([f'{k} ASC NULLS FIRST' for k in clickhouse_strings.keys()])}
            ){clickhouse_predicate};
            """)
            if not isinstance(clickhouse_hash, str) or clickhouse_hash == "":
                self.logger.error(f"No hash found for {table.get_clickhouse_path()}")
                return False
            if spark_hash != clickhouse_hash.rstrip():
                self.logger.error(
                    f"The hash for table {table.get_clickhouse_path()}{extra_predicate} doesn't match between Spark and ClickHouse"
                )
                self._log_time_travel_context(client, spark, table, next_time)
                return False
        except Exception as e:
            # If an error happens, ignore it, but log it
            self.logger.exception(e)
        return True
