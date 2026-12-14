#pragma once

#include <Core/ParallelReplicasProtocolDefines.h>

namespace DB
{

/// In the names below, "REVISION" and "PROTOCOL_VERSION" are synonyms.

static constexpr auto DBMS_MIN_REVISION_WITH_CLIENT_INFO = 54032;
static constexpr auto DBMS_MIN_REVISION_WITH_SERVER_TIMEZONE = 54058;
static constexpr auto DBMS_MIN_REVISION_WITH_QUOTA_KEY_IN_CLIENT_INFO = 54060;
static constexpr auto DBMS_MIN_REVISION_WITH_TABLES_STATUS = 54226;
static constexpr auto DBMS_MIN_REVISION_WITH_TIME_ZONE_PARAMETER_IN_DATETIME_DATA_TYPE = 54337;
static constexpr auto DBMS_MIN_REVISION_WITH_SERVER_DISPLAY_NAME = 54372;
static constexpr auto DBMS_MIN_REVISION_WITH_VERSION_PATCH = 54401;
static constexpr auto DBMS_MIN_REVISION_WITH_SERVER_LOGS = 54406;
/// Minimum revision with exactly the same set of aggregation methods and rules to select them.
/// Two-level (bucketed) aggregation is incompatible if servers are inconsistent in these rules
/// (keys will be placed in different buckets and result will not be fully aggregated).
/// Compare by protocol revision rather than major/minor version: the aggregation method can change
/// within a single release (same major.minor) and only the revision distinguishes a pre-change
/// server from a post-change one.
/// 54489: the method for a single `String` key follows `enable_packed_string_keys_in_aggregation`.
/// A peer below this revision always uses the packed method and does not know the setting, so it
/// cannot follow a query that disables it.
/// 54497: fixed-width keys and one `String` key get the `keys32_packed_string`, `keys64_packed_string`
/// and `keys128_packed_string` methods, which follow `enable_fixed_and_packed_string_keys_in_aggregation`.
/// A peer below this revision always uses the serialized method for such keys.
/// 54500: the `String` values inside the keys of the serialized methods have no zero byte at the end.
/// A peer below this revision serializes them with the byte unless its `serialize_string_in_memory_with_zero_byte`
/// setting is off, and the hash of the serialized key numbers the two-level buckets.
static constexpr auto DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD = 54500;
static constexpr auto DBMS_MIN_REVISION_WITH_COLUMN_DEFAULTS_METADATA = 54410;

static constexpr auto DBMS_MIN_REVISION_WITH_LOW_CARDINALITY_TYPE = 54405;
static constexpr auto DBMS_MIN_REVISION_WITH_CLIENT_WRITE_INFO = 54420;

/// Minimum revision supporting SettingsBinaryFormat::STRINGS.
static constexpr auto DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS = 54429;
static constexpr auto DBMS_MIN_REVISION_WITH_SCALARS = 54429;

/// Minimum revision supporting OpenTelemetry
static constexpr auto DBMS_MIN_REVISION_WITH_OPENTELEMETRY = 54442;

static constexpr auto DBMS_MIN_REVISION_WITH_AGGREGATE_FUNCTIONS_VERSIONING = 54452;

static constexpr auto DBMS_CLUSTER_INITIAL_PROCESSING_PROTOCOL_VERSION = 1;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_METADATA = 2;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_METADATA = 3;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO = 4;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS = 5;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_FILE_STATS = 6;
/// Version 7 is reserved for a feature implemented in the private repository (Iceberg compaction).
/// It is kept here, unused, so that the cluster-function protocol version number space stays identical
/// between the open-source and the private repositories and a given number never has two meanings.
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_COMPACTION = 7;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_READ_SOURCE_INDEX = 8;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_COLUMNS = 9;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING = 10;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS = 11;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ARCHIVE_ENTRY_INDEX = 12;
/// No new field: a worker of this version reads the table named in the forwarded query from the initiator's read tasks.
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_TABLE_READS = 13;
/// The number of rows of a data lake object recorded in the table metadata, to report `total_rows_approx` from the workers.
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_NUM_ROWS = 14;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE = 15;
/// The size of a data lake object recorded in the table metadata, so that the workers do not request it from the object storage.
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_FILE_SIZE = 16;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION = DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_FILE_SIZE;

static constexpr auto DATA_LAKE_TABLE_STATE_SNAPSHOT_PROTOCOL_VERSION = 1;

static constexpr auto DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS = 54453;
static constexpr auto DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS = 54475;

static constexpr auto DBMS_MERGE_TREE_PART_INFO_VERSION = 1;

/// Version 2 serializes a bucketed `ReadFromMergeTree` leaf read as just its bucket count; the per-bucket
/// marks travel in the `read_bucket` task parameter. The deserializer rejects a version-1 bucketed step (its
/// trailing part-name payload would desync the plan), so all `make_distributed_plan` nodes need one version.
/// Version 3 adds the parallel-replicas flag (bit 32) on a serialized `ReadFromMergeTree`, telling the
/// replica to rebuild the read in parallel-reading mode. An older replica would ignore the bit and do a
/// full non-parallel read, so the serializer fails closed when this flag is set below version 3.
/// Version 4 adds `WindowStep` to the set of serializable steps. An older worker does not register a
/// "Window" step at all (`QueryPlanStepRegistry::createStep` would throw `UNKNOWN_IDENTIFIER` on it), so
/// the serializer fails closed instead when talking to a peer below version 4.
/// Version 5 registers the `enable_packed_string_keys_in_aggregation` plan setting. A peer at this version
/// receives it on every aggregation step whenever the legacy method is requested. An older peer rejects the
/// unknown name (the binary reader of the step settings of that time throws), so towards such a peer the name is
/// written only when omitting it could corrupt two-level distributed merging - failing closed on an explicit
/// error instead of silently mixing the two hash methods, whose two-level bucket numbering differs.
/// Version 6 lets a `PARTITION BY` window's feeding sort be shipped under `make_distributed_plan`:
/// `SortingStep` now serializes a non-empty `partition_by_description` plus a trailing flags byte that
/// carries a `FinishSorting` conversion, and `GatherSendStep` now serializes `maintain_sort_description`
/// and merge-sorts its input streams instead of an unordered `resize(1)` when set. Both steps check the
/// version in their serialize and deserialize, since an older peer would misparse the stream, not merely
/// reject an unknown step name as with version 4.
/// Version 7 registers the `enable_adaptive_aggregator`, `adaptive_aggregator_freeze_threshold` and
/// `adaptive_aggregator_freeze_threshold_bytes` plan settings. As with version 5, an older peer rejects the
/// unknown names, so they are written only towards a peer at this version or above; a peer below it has no
/// adaptive aggregation to drive anyway.
/// Version 8 adds the distributed-plan payloads: the bounded-sort limit on `SortingStep`, the
/// narrowing flag on `UnionStep`, the bucketed-read task parameter name on `ReadFromMergeTree`,
/// and the in-order aggregation payload on `AggregatingStep`. Only the sort limit has a
/// per-field version gate; the rest rely on the whole stream being rejected by its leading version.
/// Version 9 registers the `Rollup` and `Cube` steps, so a plan with `GROUP BY ... WITH ROLLUP`
/// or `WITH CUBE` can be shipped under `make_distributed_plan`.
/// Version 10 adds the part storage-type tag (with the blob-list manifest payload) to the worker read
/// step, in the slot of the former `is_packed` flag. The values 0/1 are wire-compatible with the flag;
/// only the new tag 2 requires this version, and the serializer refuses to emit it towards older peers.
/// Version 11 serializes the plan-level `max_threads` and `concurrency_control` fields. They are not
/// properties of individual steps, so a remote plan fragment would otherwise execute with its default
/// execution limits after deserialization.
/// Version 12 adds the ReadInOrder info in the reading step in the plan
/// Version 13 adds the `only_merge` flag (bit 128) on `AggregatingStep`, set on the merge step
/// synthesized by the Cascades aggregation-pushdown transformation. Both sides gate the flag on
/// the version, so a mixed-version cluster fails at plan time instead of at runtime.
/// Version 14 registers the `IntersectOrExcept` step, so a plan with `INTERSECT` or `EXCEPT`
/// can be shipped under `make_distributed_plan`.
/// Version 15 registers the `LimitRange` step (`LIMIT [n] AFTER ... [UNTIL ...]`).
/// Version 16 tells a receiver of a `JoinStepLogical` which of the decisions taken from a row
/// estimate were already taken: the join order, and whether the runtime filter pass declined the
/// join for a small probe side. Estimates themselves are not part of the plan format, so a receiver
/// that took either decision again would take it from an empty estimate and could decide
/// differently from the sender.
/// Version 17 adds the `always_read_till_end` flag to `LimitByStep`.
/// Version 18 registers the `Filling` step and adds the `WITH FILL` bounds (`FROM`, `TO`, `STEP`,
/// `STALENESS` and the column alias) to a serialized sort description, so a plan with
/// `ORDER BY ... WITH FILL` can be shipped in full.
/// Version 19 writes a per-step serialization version next to every step, so a step can change its
/// own bytes without moving this global version (see the constant below).
/// Version 20 adds `legacy_join_size_limits_trigger_spilling` to the join step settings. A peer below
/// it would reject the name, and its own joins treat `max_rows_in_join` / `max_bytes_in_join` as a
/// spill trigger, so a plan arriving without the name is read back as legacy mode, and a plan that
/// needs the new contract is not serialized for such a peer at all.
/// Version 20 also registers the `BlocksMarshalling` step, so a plan fragment that pre-serializes its
/// result blocks can be shipped. A peer below it does not know the name and rejects the whole plan.
/// Version 20 also adds `allow_block_nested_loop_join` to the join step settings. A peer below it does not
/// know the name and has no block nested loop join: it rejects a join without equality keys by itself.
/// Version 20 also registers the `ReadFromSystemOne` and `ReadFromSystemNumbers` steps, so a plan that
/// reads `system.one` or `numbers(...)` can be shipped. These are new step names rather than a change
/// of a step's own bytes, so the per-step version added in 19 does not cover them: an older peer does
/// not know the names at all.
/// Version 20 also registers the `MergeRuntimeFilters` step and adds the `join_runtime_filter_exact_bytes_limit`
/// plan setting.
/// Version 21 adds the `min_bytes_before_external_group_by` plan setting.
/// Version 21 also registers the `adaptive_aggregator_disable_thaw` plan setting, written only towards a peer at this
/// version or above. A peer below it thaws as it always did, which changes no result.
/// Version 21 also adds the `hash_join_layout` plan setting, written only towards a peer at this version or above.
/// A peer below it picks the layout of a hash join itself. That can change only the speed, the memory use and the
/// order of rows.
/// Version 21 also writes the step settings (`QueryPlanSerializationSettings`) by name with the values as strings,
/// as `Settings` are sent in the native protocol, instead of the binary encoding of each value. A reader skips a
/// name it does not know, unless the setting is declared `IMPORTANT`. The binary encoding is no longer supported
/// at all, so a peer below this version can neither send nor receive a plan (see the constant below).
/// Version 21 also registers the `enable_fixed_and_packed_string_keys_in_aggregation` plan setting. A peer at
/// this version receives it whenever an aggregation step can choose the method. The setting is declared
/// `IMPORTANT`, so a peer at this version that does not know the name yet rejects the plan instead of
/// skipping the name and aggregating with another method.
/// Version 21 also adds `min_string_column_bytes_for_hash_join_row_store` to the join step settings.
/// Version 22 adds the `window_sliding_aggregation_min_frame_rows` plan setting, written only towards a peer at this
/// version or above. A peer below it adds the rows of every window frame again, which can change only the speed, the
/// memory use and the last digits of floating-point results.
/// Version 22 also registers the `adaptive_aggregator_combine_arg_min_max` plan setting, written only towards a peer
/// at this version or above. A peer below it stages every missed row, which changes only the speed and the memory.
/// Version 22 also introduces version 1 of the `Window` step, which carries the `IntervalKind` of INTERVAL window frame
/// offsets. A change to the bytes of a step does not need this version by itself, but release 26.11 shipped at
/// version 21 with only version 0 of `Window`, so its version 1 needs a value that 26.11 does not have.
/// Version 22 also adds the `max_bytes_before_external_limit_by` and `max_bytes_ratio_before_external_limit_by` plan
/// settings and version 1 of the `LimitBy` step, which carries the input order of a `LIMIT BY` that can spill. A peer
/// below it receives neither and keeps its `LIMIT BY` in memory, which keeps the input order.
/// Version 22 also adds version 1 of the `Join` step, which carries the set operation of a join that runs
/// `INTERSECT DISTINCT` or `EXCEPT DISTINCT`, and version 3 of the `Distinct` step, which carries its flags
/// for such a join. A peer below it receives the older versions of both steps, and no set operation join.
/// Version 22 also adds version 2 of the `Join` step, which carries the side of every input of the join, because the
/// inputs of both sides can share a name. A peer below it receives no join whose two inputs share a name.
/// Version 22 also adds the `max_external_merge_fan_in` plan setting to the steps that merge temporary files: `Sorting`,
/// `Window`, `Distinct`, `LimitBy` and `Join`. A peer below it receives no such setting and merges all its temporary
/// files at once, as before.
/// Version 22 also writes the plan format (`QueryPlanSerializationFormat`) right after the version at the start of the
/// plan, and the version of every top-level `ActionsDAG` (`ACTIONS_DAG_SERIALIZATION_VERSION`) at its start. A peer
/// below it reads neither.
///
/// Rules for this version:
/// - Bump it once in every release, on master right after the previous release is cut: 26.12 is 22, the next release 23.
///   Every change of the release cycle uses that value. Whoever bumps it also updates the "Last bumped for release" line
///   below. A release branch never changes it, so the formats of a released version never change.
/// - It is the version of everything an initiator and its stateless workers exchange: the plan, the task and the data of
///   the tasks. The initiator writes at this constant. A worker reads every version from
///   `DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION` up to its own, and writes the data that others read in the
///   layout of the initiator's version.
/// - Workers are never older than their initiator: the deployment upgrades them first, and nothing checks it. An older
///   worker refuses the plan.
/// - A change of any of them (a step name, a plan setting name written by `serializeSettings`, a field of the task or of
///   the exchanged data) is written only at the value of the release that ships it or above. A change to the bytes a step
///   writes in `IQueryPlanStep::serialize` is a new version of the step, with that value as `since_plan_version`
///   (see `QueryPlanStepRegistry::StepVersions`).
/// - A format of the exchanged data pinned to a constant (`DBMS_DISTRIBUTED_PLAN_NATIVE_REVISION`,
///   `DBMS_DISTRIBUTED_PLAN_READ_BUCKET_MARKS_VERSION`) is written and read at that constant on both sides. Before raising
///   it, make both sides take its value from the initiator's version (`ctx.version` of the step that carries the data, or a
///   version written with the data), else a newer worker misreads the data of an older initiator.
///   TODO: the next PR derives each pinned value from the plan version that the worker keeps with the task.
/// - The workers of a query run one version, so a hash that they rely on (the row split between workers in
///   `ScatterByPartitionTransform`, the two-level aggregation bucket, the hash of a runtime filter Bloom filter) may change
///   between releases, but never on a release branch.
/// - The task carries `compatibility` set to the initiator's release, so a newer worker resets the setting defaults changed
///   after it. A change of behaviour needs a setting whose history record keeps the old value.
///
/// Last bumped for release 26.12.
static constexpr auto DBMS_QUERY_PLAN_SERIALIZATION_VERSION = 22;
/// The oldest query-plan serialization version that can be written or read. Below it, the step settings were
/// encoded in a binary form that is not supported anymore. A plan is not serialized for such a peer, and a plan
/// from such a peer is not deserialized. Raise it only when the releases that write a lower version are end of life,
/// so a worker reads the plans of every supported initiator.
static constexpr auto DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION = 21;
/// The plan formats that this binary can write and read, as a bitmap: bit N is the format with the identifier N
/// (`QueryPlanSerializationFormat`). The format is the encoding of the plan container: the header of the plan, the
/// tree of the steps, the framing of a step and of its settings, the sets. What the steps and the settings are, and the
/// bytes that a step writes, are the content, and `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` versions them. The formats are
/// not ordered, so they are a set and not a range. A peer that does not send its formats (see
/// `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`) supports only the format `Native`.
static constexpr auto DBMS_QUERY_PLAN_SERIALIZATION_FORMATS = 1ULL << 0;
/// First query-plan serialization version that writes the plan format after the version.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT = 22;
/// First query-plan serialization version that writes the version of a top-level `ActionsDAG` at its start.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ACTIONS_DAG_VERSION = 22;
/// First query-plan serialization version that registers a `BlocksMarshalling` step. It is the step's
/// introduction version in the registry, so `QueryPlanStepRegistry::versionToWrite` refuses to write
/// the step into an older stream.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_BLOCKS_MARSHALLING_STEP = 20;
/// First query-plan serialization version that knows `legacy_join_size_limits_trigger_spilling`. Below it, a join
/// step whose spilling depends on the unified trigger is refused rather than downgraded: the older peer still reads
/// `max_rows_in_join` / `max_bytes_in_join` as the spill trigger and its standalone `grace_hash` ignores
/// `max_bytes_before_external_join`, so it would run the plan with the other contract without saying so.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_LEGACY_JOIN_SIZE_LIMITS = 20;
/// First query-plan serialization version that registers the "ReadFromSystemOne" and
/// "ReadFromSystemNumbers" steps. Passed to the registry as their `since_plan_version`, so a stream
/// below it is never given a step whose name the peer does not know.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SYSTEM_SOURCE_STEPS = 20;
/// First query-plan serialization version that knows `allow_block_nested_loop_join`. Below it, the name is not
/// written: the older peer has no block nested loop join, so it runs a join exactly as with the setting disabled,
/// and a join that needs the block nested loop join is rejected there with `INVALID_JOIN_ON_EXPRESSION` rather
/// than executed differently.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_BLOCK_NESTED_LOOP_JOIN = 20;
/// First query-plan serialization version that knows `use_aggregation_memory_tracker`. Below it, the name is not
/// written, because the reader of an older peer throws on an unknown name; that peer then runs the
/// aggregation with its own two-level decision.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER = 20;
/// First query-plan serialization version that registers a "Window" step. Used to gate serializing a
/// `WindowStep` for `make_distributed_plan`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_STEP = 4;
/// First query-plan serialization version that knows the `window_sliding_aggregation_min_frame_rows` plan setting
/// name. Gates writing it in `WindowStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_SLIDING_AGGREGATION = 22;
/// First query-plan serialization version that knows the `enable_packed_string_keys_in_aggregation`
/// plan setting name. Gates writing it in `AggregatingStep::serializeSettings` /
/// `MergingAggregatedStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PACKED_STRING_KEYS_SETTING = 5;
/// First query-plan serialization version that knows the `enable_adaptive_aggregator` and
/// `adaptive_aggregator_freeze_threshold` plan setting names. Gates writing them in
/// `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR = 7;
/// First query-plan serialization version that knows the `adaptive_aggregator_disable_thaw` plan setting
/// name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_DISABLE_THAW = 21;
/// First query-plan serialization version that knows the `enable_parallel_single_level_merge_by_index` plan
/// setting name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_SINGLE_LEVEL_MERGE_BY_INDEX = 21;
/// First query-plan serialization version that knows the `enable_fixed_and_packed_string_keys_in_aggregation`
/// plan setting name. Gates writing it in the `serializeSettings` of the aggregation steps.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING = 21;
/// First query-plan serialization version that knows the `adaptive_aggregator_combine_arg_min_max` plan setting
/// name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_COMBINE_ARG_MIN_MAX = 22;
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_BLOBS_LIST_PARTS = 10;
/// First query-plan serialization version that preserves plan-level `max_threads` and `concurrency_control`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXECUTION_LIMITS = 11;
/// First query-plan serialization version that carries the ReadInOrder info
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER = 12;
/// First query-plan serialization version with the `only_merge` flag (bit 128) on `AggregatingStep`,
/// set on the merge step synthesized by the Cascades aggregation pushdown. Gated on both sides so a
/// mixed-version cluster fails at plan time.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION = 13;
/// First query-plan serialization version that registers a `LimitRange` step. Gates serializing a
/// `LimitRangeStep` for `make_distributed_plan`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_LIMIT_RANGE_STEP = 15;
/// First query-plan serialization version that carries the estimate-derived decisions of
/// `JoinStepLogical`: the join order, and the runtime filter pass's small-probe decision.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_DECISIONS = 16;
/// First query-plan serialization version that carries the `always_read_till_end` flag on `LimitByStep`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_LIMIT_BY_ALWAYS_READ_TILL_END = 17;
/// First query-plan serialization version that registers a "Filling" step and carries the `WITH FILL`
/// bounds in a serialized sort description. Gates `FillingStep::serialize` and the fill payload in
/// `serializeSortDescription`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FILLING_STEP = 18;
/// First query-plan serialization version that writes a per-step serialization version next to each
/// step. Each step owns its version and bumps it on any change to its bytes; the version travels on
/// the wire so a reader refuses a step version it does not know rather than misparsing it. The global
/// version then only needs to move once per release, not on every step change.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_STEP_VERSIONS = 19;
/// First global query-plan version that writes version 1 of `Distinct` and `PreDistinct`, adding the
/// `max_bytes_before_external_distinct` and `max_bytes_ratio_before_external_distinct` plan settings
/// and the input-order flag. Gates writing the settings in `DistinctStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_DISTINCT = 19;
/// First global query-plan version that writes version 2 of `Distinct` and `PreDistinct`, adding the limit hint.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_LIMIT_HINT = 21;
/// First global query-plan version that writes version 1 of `ReadFromMergeTree`, which carries the
/// `allow_query_condition_cache` flag bit. A read whose query-condition cache was disabled for
/// correctness cannot be shipped to a peer below this version: the peer would ignore the bit and
/// rebuild the read with the cache enabled, so `ReadFromMergeTree::serialize` rejects it instead.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_QUERY_CONDITION_CACHE_FLAG = 19;
/// First global query-plan version that writes version 1 of `Aggregating`, which carries the
/// `GROUP BY` top-K parameters. Towards an older peer the parameters are omitted rather than
/// rejected: the peer aggregates without the heap and returns partial states for all its groups,
/// which the initiator's merge, sort and limit handle correctly - the safe direction.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_GROUP_BY_TOP_K = 20;
/// First query-plan serialization version that knows `max_external_merge_fan_in`. Below it, the name is not written,
/// and the older peer merges all its temporary files at once. Zero, the unlimited fan-in, is not written either,
/// because it is the default of the reader.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN = 22;
/// First global query-plan version that writes version 1 of `LimitBy`, adding the
/// `max_bytes_before_external_limit_by` and `max_bytes_ratio_before_external_limit_by` plan settings
/// and the input-order flag. Gates writing the settings in `LimitByStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_LIMIT_BY = 22;
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_GROUP_BY = 21;
/// First query-plan serialization version that carries the `hash_join_layout` plan setting. Gates writing it in
/// `JoinSettings::updatePlanSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_HASH_JOIN_LAYOUT = 21;
/// First query-plan serialization version that knows `min_string_column_bytes_for_hash_join_row_store`. Below it, the
/// name is not written: the older peer does not store `String` columns in the hash join row store, so the setting has
/// no effect there.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROW_STORE_STRING_COLUMN_BYTES = 21;
/// First global query-plan version that writes version 1 of `Window`, which carries the `IntervalKind`
/// of INTERVAL window frame offsets. A frame with an INTERVAL offset cannot be shipped to a peer below
/// this version: the peer would read the count of units as a plain offset, so `WindowStep::serialize`
/// rejects it instead.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_FRAME_INTERVAL = 22;
/// First query-plan serialization version that carries the set operation of `Join` and the `skip_deduplication` and
/// `deduplicates_except_join` flags of `Distinct`. Below it, the join of a set operation is not sent.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SET_OPERATION_AS_JOIN = 22;
/// First query-plan serialization version that writes version 2 of `Join`, which carries the side of every input of its
/// actions DAG. Below it, a join whose two inputs share a column name is not sent.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_SIDES = 22;
/// Version 1 added the initiator's settings changes to the task.
/// Version 2 added per-stream streaming-exchange ports to exchange_stream_sources.
/// Version 3 added the error code of a failed task to its status reply.
/// Version 4 added runtime filter receive descriptors to the task.
/// Version 5 added the batched start of a query's tasks on one worker (`start_tasks`).
static constexpr auto DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION = 5;
/// First distributed-task serialization version that carries the runtime filter receive descriptors.
static constexpr auto DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_RUNTIME_FILTERS = 4;
/// First distributed-task serialization version of a `start_tasks` batch.
static constexpr auto DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_TASK_BATCHES = 5;

static constexpr auto DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET = 54441;

static constexpr auto DBMS_MIN_REVISION_WITH_X_FORWARDED_FOR_IN_CLIENT_INFO = 54443;
static constexpr auto DBMS_MIN_REVISION_WITH_REFERER_IN_CLIENT_INFO = 54447;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_DISTRIBUTED_DEPTH = 54448;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_INCREMENTAL_PROFILE_EVENTS = 54451;

static constexpr auto DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION = 54454;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_INITIAL_QUERY_START_TIME = 54449;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_INSERT = 54456;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_VIEW_IF_PERMITTED = 54457;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_ADDENDUM = 54458;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_QUOTA_KEY = 54458;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS = 54459;

/// The server will send query elapsed run time in the Progress packet.
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS = 54460;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_PASSWORD_COMPLEXITY_RULES = 54461;

/// Upper bound on the number of password-complexity rules carried in the server
/// Hello packet. Real-world configurations declare a handful of rules at most.
/// The server rejects configurations that exceed this when constructing its Hello
/// so the operator sees the limit at its own boundary; the client enforces the
/// same bound on receive so a hostile server cannot force a huge `reserve`.
static constexpr auto DBMS_MAX_PASSWORD_COMPLEXITY_RULES = 256;

/// Upper bound on every server-supplied display string carried in the Hello packet
/// (server name, time zone, display name, password-rule patterns and messages) and
/// in post-handshake updates of the same fields. Legitimate values are short; a
/// high cap is purely an attack surface. Enforced symmetrically: the server refuses
/// to construct an oversized Hello (pointing at the misconfigured field), the
/// client refuses to read one (defending against a hostile server).
static constexpr auto DBMS_MAX_HELLO_STRING_SIZE = 4096;

static constexpr auto DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2 = 54462;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_TOTAL_BYTES_IN_PROGRESS = 54463;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_TIMEZONE_UPDATES = 54464;

static constexpr auto DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION = 54465;

static constexpr auto DBMS_MIN_REVISION_WITH_SSH_AUTHENTICATION = 54466;

/// Send read-only flag for Replicated tables as well
static constexpr auto DBMS_MIN_REVISION_WITH_TABLE_READ_ONLY_CHECK = 54467;

static constexpr auto DBMS_MIN_REVISION_WITH_SYSTEM_KEYWORDS_TABLE = 54468;

static constexpr auto DBMS_MIN_REVISION_WITH_ROWS_BEFORE_AGGREGATION = 54469;

/// Packets size header
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS = 54470;

static constexpr auto DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL = 54471;

/// Push externally granted roles to other nodes
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES = 54472;

static constexpr auto DBMS_MIN_REVISION_WITH_V2_DYNAMIC_AND_JSON_SERIALIZATION = 54473;

static constexpr auto DBMS_MIN_REVISION_WITH_SERVER_SETTINGS = 54474;

static constexpr auto DBMS_MIN_REVISON_WITH_JWT_IN_INTERSERVER = 54476;

static constexpr auto DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION = 54477;

static constexpr auto DBMS_MIN_REVISON_WITH_PARALLEL_BLOCK_MARSHALLING = 54478;

static constexpr auto DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL = 54479;

static constexpr auto DBMS_MIN_REVISION_WITH_OUT_OF_ORDER_BUCKETS_IN_AGGREGATION = 54480;
static constexpr auto DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS = 54481;

static constexpr auto DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION = 54482;

static constexpr auto DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION = 54483;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_PROGRESS_IN_ASYNC_INSERT = 54484;

static constexpr auto DBMS_MIN_REVISION_WITH_CLIENT_AGENT_IN_CLIENT_INFO = 54485;

static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_INTERNAL_QUERY_FLAG = 54486;

/// Authenticate interserver `TablesStatusRequest` with a cluster-secret hash
/// (sent right after the request, validated before the response).
static constexpr auto DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_TABLES_STATUS = 54487;

/// Push the initiator's current roles to other nodes for consistent role-scoped access.
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES = 54488;

static constexpr auto DBMS_MIN_REVISION_WITH_HTTP_HANDLER_IN_CLIENT_INFO = 54490;

/// Serialize the skip degree of a `quantileDeterministic` state, so that merging states thinned out
/// to different degrees does not depend on how the rows were distributed between them.
static constexpr auto DBMS_MIN_REVISION_WITH_QUANTILE_DETERMINISTIC_SKIP_DEGREE = 54491;

/// Send String columns in the native protocol with a separate stream of cumulative byte offsets.
static constexpr auto DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION = 54492;

/// Version 1 of the `uniq` aggregate function state (64-bit hashes instead of 32-bit ones).
static constexpr auto DBMS_MIN_REVISION_WITH_UNIQ_STATE_VERSION_1 = 54493;

/// A `-Merge` aggregate function state takes the state version of the function it merges, instead of always 0.
static constexpr auto DBMS_MIN_REVISION_WITH_MERGE_COMBINATOR_STATE_VERSION = 54494;

/// The client accepts the result of `INSERT ... RETURNING` (`Data`, `Totals`, `Extremes`, `ProfileInfo`, `Progress` packets)
/// while it sends the data of the INSERT, and before `EndOfStream`.
static constexpr auto DBMS_MIN_REVISION_WITH_INSERT_RETURNING = 54495;

/// The server sends the final `ProfileEvents` report of a secondary `INSERT` (to the initiator of a distributed
/// `INSERT`) after it has received all the data. Older initiators do not expect it.
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_SECONDARY_INSERT = 54496;

/// Send the number of rows of a block that has no columns. Such a block is not empty: its rows carry
/// no values, which is what a shard produces for a query whose intermediate result needs nothing from
/// it, e.g. `SELECT count() OVER () FROM distributed_table WHERE x > 0`. The count cannot be derived
/// from the columns, and an older receiver rejects a column-less block that declares rows.
static constexpr auto DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT = 54498;

/// Forward the `Host` header of the HTTP request and the server name of the TLS SNI extension
/// of the connection that the initial query came through, in `ClientInfo`.
static constexpr auto DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO = 54499;

/// Both sides send the whole range of query-plan serialization versions that they support
/// (`DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION`, `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`) and the bitmap of
/// the plan formats (`DBMS_QUERY_PLAN_SERIALIZATION_FORMATS`): the server in `Hello`, the client in the addendum.
/// Before it, only the server sent its maximum version, so the writer of a plan did not know if the reader had removed
/// the support of an old version.
static constexpr auto DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE = 54501;


/// Version of ClickHouse TCP protocol.
///
/// Should be incremented manually on protocol changes.
///
/// NOTE: DBMS_TCP_PROTOCOL_VERSION has nothing common with VERSION_REVISION,
/// later is just a number for server version (one number instead of commit SHA)
/// for simplicity (sometimes it may be more convenient in some use cases).
static constexpr auto DBMS_TCP_PROTOCOL_VERSION = 54501;

/// The `Native` revision of exchange data, its temporary files and runtime filter sets in a distributed plan. Fixed, so a bump of
/// `DBMS_TCP_PROTOCOL_VERSION` does not change them. Before raising it, see the rules above
/// `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`.
static constexpr auto DBMS_DISTRIBUTED_PLAN_NATIVE_REVISION = 54498;
static_assert(DBMS_DISTRIBUTED_PLAN_NATIVE_REVISION <= DBMS_TCP_PROTOCOL_VERSION);
}
