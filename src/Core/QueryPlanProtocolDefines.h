#pragma once

namespace DB
{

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
/// Version 23 adds the `enable_amac_in_hash_join` plan setting. Older plans use ordinary hash join lookups.
/// Version 23 also writes the plan format (`QueryPlanSerializationFormat`) right after the version at the start of the
/// plan, and the version of every top-level `ActionsDAG` (`DBMS_ACTIONS_DAG_SERIALIZATION_VERSION`) at its start. A peer
/// below it reads neither.
/// Version 23 is also the version of release 26.12, with the backport of the plan format and the `ActionsDAG` version
/// (https://github.com/ClickHouse/ClickHouse/pull/141455), but without `enable_amac_in_hash_join`. So the bytes of
/// version 23 do not change anymore.
/// Version 24 is the version of release 27.1. It renames the `adaptive_aggregator_combine_arg_min_max` plan setting to
/// `adaptive_aggregator_combine_rows`, written only towards a peer at this version or above. The old name is an alias
/// of the new one, so a worker at this version takes the value that an initiator of release 26.12 sends.
///
/// Rules for this version:
/// - Bump it once in every release, on master right after the previous release is cut: 27.1 is 24, the next release 25.
///   Every change of the release cycle uses that value. Whoever bumps it also updates the "Last bumped for release" line
///   below. A release branch never changes it, so the formats of a released version never change. The only exception
///   is a backport that brings a release branch to a version which master already has, with the same bytes (26.12 at
///   version 23). Then master bumps the version at once, so the version of the release branch does not change on master.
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
/// Last bumped for release 27.1.
static constexpr auto DBMS_QUERY_PLAN_SERIALIZATION_VERSION = 24;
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
/// `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`) supports only the format `Binary`.
static constexpr auto DBMS_QUERY_PLAN_SERIALIZATION_FORMATS = 1ULL << 0;
/// First query-plan serialization version that writes the plan format after the version.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT = 23;
/// First query-plan serialization version that writes the version of a top-level `ActionsDAG` at its start.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ACTIONS_DAG_VERSION = 23;
/// The version of `ActionsDAG::serialize`. A container of a DAG chooses it from its own version, e.g. a query plan in
/// `QueryPlanSerializationVersion::actionsDAGVersion`. Version 0 means unversioned: the version is not written.
/// Version 1 writes the version at the start of a top-level DAG. A lambda DAG inside it has the version of the outer DAG
/// and writes no version.
static constexpr auto DBMS_ACTIONS_DAG_SERIALIZATION_VERSION = 1;
/// The version of the binary encoding of data types (`encodeDataType`). The reader needs no version: a type identifier and
/// the inline versions of some types (`JSON`, `AggregateFunction`) describe the bytes. So the version is only for a
/// writer, which must not write what the reader cannot decode, such as a new type identifier. A container chooses it from
/// its own version, e.g. a query plan in `QueryPlanSerializationVersion::dataTypeEncodingVersion`.
/// Version 0 is the encoding that every release writes.
static constexpr auto DBMS_DATA_TYPE_BINARY_ENCODING_VERSION = 0;
/// First query-plan serialization version that knows the `window_sliding_aggregation_min_frame_rows` plan setting
/// name. Gates writing it in `WindowStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_SLIDING_AGGREGATION = 22;
/// First query-plan serialization version that knows the `adaptive_aggregator_disable_thaw` plan setting
/// name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_DISABLE_THAW = 21;
/// First query-plan serialization version that knows the `enable_parallel_single_level_merge_by_index` plan
/// setting name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_SINGLE_LEVEL_MERGE_BY_INDEX = 21;
/// First query-plan serialization version that knows the `enable_fixed_and_packed_string_keys_in_aggregation`
/// plan setting name. Gates writing it in the `serializeSettings` of the aggregation steps.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING = 21;
/// First query-plan serialization version that knows the `adaptive_aggregator_combine_rows` plan setting
/// name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_COMBINE_ROWS = 24;
/// First global query-plan version that writes version 2 of `Distinct` and `PreDistinct`, adding the limit hint.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_LIMIT_HINT = 21;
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
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_HASH_JOIN_AMAC = 23;
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_SORT = 24;

}
