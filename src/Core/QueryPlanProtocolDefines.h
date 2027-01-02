#pragma once

namespace DB
{

/// The query plan serialization version.
///
/// It is the version of the plan and the task that an initiator sends to its stateless workers.
/// - The initiator writes at `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`. A worker reads every version from
///   `DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION` up to its own.
/// - Workers are never older than their initiator: the deployment upgrades them first, and nothing checks it. An older
///   worker refuses the plan.
/// - A change of any of them (a step name, a plan setting name written by `serializeSettings`, a field of the task) is
///   written only at its gate or above. A gate is a constant
///   `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_<name>` below. A change to the bytes a step writes in
///   `IQueryPlanStep::serialize` is a new version of the step, with its gate as `since_plan_version`
///   (see `QueryPlanStepRegistry::StepVersions`).
/// - The data of the tasks follows the formats version that the initiator sends with every task (`DistributedExecutionFormats.h`):
///   the `Native` revision and the version of the read-bucket marks. A change of a format is a new formats version,
///   allocated on master. Its entry never changes, and a version backported to a release branch goes to every newer
///   release branch too. Setting `distributed_execution_formats_version` to an older version turns the formats back.
/// - The workers of a query run one version, so a hash that they rely on (the two-level aggregation bucket, the hash of a
///   runtime filter Bloom filter) may change between releases, but never on a release branch. The hash that splits the rows
///   between workers does not rely on this: the plan selects it (see `ShuffleSendStep`).
/// - The task carries `compatibility` set to the initiator's release, so a newer worker resets the setting defaults changed
///   after it. A change of behaviour needs a setting whose history record keeps the old value.
///
/// How the version changes:
/// - A release without changes keeps the version of the previous release. A new change uses a gate equal to
///   `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`, never a number, and sets `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` to
///   `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION` if it is not already set. The style check makes sure of both.
/// - At the cut of a release, the release script makes the gates of `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION` literal
///   numbers and raises `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` on master. A PR that is open during the cut
///   gets the version of the next release when it merges.
/// - On a release branch, no gate uses `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`, and the version is
///   `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION`. The style check makes sure of it. A release branch changes the
///   version only by a backport (see below), so the plan and the task of a released version never change.
/// - The gates of released versions are sorted by value. The gates of the next release are after them, sorted by name:
///   insert a new gate at its place by name, not at the end, so that two PRs do not insert at the same place and do not
///   conflict. The style check makes sure of both orders.
/// - The comment of a gate describes its change. There is no list of the changes of each version.
///
/// How to backport changes of the plan format. A backport gives a release branch the version of master only if the branch
/// then writes the same bytes as master at that version. Let L be `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION`.
/// 1. Only the newest release branch (at version L) can get a new version. An older release branch can take only
///    changes whose gates are not above its own version, because the versions above it are already taken.
/// 2. Decide which changes to backport. Each of them has a gate equal to `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`.
///    Take the full chain: a change that another change of the set needs, and every lower version of a step whose
///    version you take (the versions of a step are written in order). Changes with the same gate that are not
///    backported are not in the chain.
/// 3. Make one PR to master:
///    - make the gates of the chain the literal number L + 1;
///    - set `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` to L + 1. `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`
///      becomes L + 2 by itself, so the gates that are not backported move to the next version;
///    - set `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` to `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION` if a gate still uses
///      it, or to `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` if all the changes are backported;
/// 4. Make one backport PR to the release branch with the commits of all the changes of the chain and the commit of
///    step 3, after the master PR merges. On the release branch, the gates of the chain are L + 1,
///    `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` is L + 1, and `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` is
///    `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION`. Do not backport a part of the chain in a separate PR, so
///    that no release of the branch is at L + 1 with other bytes.
/// 5. Make sure that the release branch writes the same bytes as master at version L + 1: compare the `serialize`
///    functions of the steps and the plan settings of the chain on both branches.
/// The patch releases of the branch at version L and at L + 1 work together, because a worker reads every version up
/// to its own.
///
/// The version of the newest release branch. Only the release script changes it.
static constexpr auto DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION = 23;
/// The version of the next release. Only the gates and `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` use it.
static constexpr auto DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION = DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION + 1;
/// `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION` if a gate uses it, else `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION`.
static constexpr auto DBMS_QUERY_PLAN_SERIALIZATION_VERSION = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
static_assert(DBMS_QUERY_PLAN_SERIALIZATION_VERSION == DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION
    || DBMS_QUERY_PLAN_SERIALIZATION_VERSION == DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION);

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
/// The gates of released versions, sorted by value.
/// First query-plan serialization version that knows the `adaptive_aggregator_disable_thaw` plan setting
/// name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_DISABLE_THAW = 21;
/// First query-plan serialization version that knows the `enable_parallel_single_level_merge_by_index` plan
/// setting name. Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_SINGLE_LEVEL_MERGE_BY_INDEX = 21;
/// First query-plan serialization version that knows the `enable_fixed_and_packed_string_keys_in_aggregation`
/// plan setting name. Gates writing it in the `serializeSettings` of the aggregation steps.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING = 21;
/// First global query-plan version that writes version 2 of `Distinct` and `PreDistinct`, adding the limit hint.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_LIMIT_HINT = 21;
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_GROUP_BY = 21;
/// First query-plan serialization version that carries the `hash_join_layout` plan setting. Gates writing it in
/// `JoinSettings::updatePlanSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_HASH_JOIN_LAYOUT = 21;
/// First query-plan serialization version that knows `min_string_column_bytes_for_hash_join_row_store`. Below it, the
/// name is not written: the older peer does not store `String` columns in the hash join row store, so the setting has
/// no effect there.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROW_STORE_STRING_COLUMN_BYTES = 21;
/// First query-plan serialization version that knows the `window_sliding_aggregation_min_frame_rows` plan setting
/// name. Gates writing it in `WindowStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_SLIDING_AGGREGATION = 22;
/// First query-plan serialization version that knows `max_external_merge_fan_in`. Below it, the name is not written,
/// and the older peer merges all its temporary files at once. Zero, the unlimited fan-in, is not written either,
/// because it is the default of the reader.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN = 22;
/// First global query-plan version that writes version 1 of `LimitBy`, adding the
/// `max_bytes_before_external_limit_by` and `max_bytes_ratio_before_external_limit_by` plan settings
/// and the input-order flag. Gates writing the settings in `LimitByStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_LIMIT_BY = 22;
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
/// First query-plan serialization version that writes the plan format after the version.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FORMAT = 23;
/// First query-plan serialization version that writes the version of a top-level `ActionsDAG` at its start.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ACTIONS_DAG_VERSION = 23;

/// The gates of the next release, sorted by name. At the cut, the release script makes them numbers. Release 26.12 has
/// none of these changes: AMAC, `min_bytes_before_external_sort` and version 1 of `Filter` moved from version 23 to the
/// next release after the backport to 26.12 (https://github.com/ClickHouse/ClickHouse/pull/141455).
/// First query-plan serialization version that knows the `adaptive_aggregator_combine_rows` plan setting name. It is the
/// new name of `adaptive_aggregator_combine_arg_min_max`, written only towards a peer at this version or above. The old
/// name is an alias of the new one, so a worker at this version takes the value that an initiator of release 26.12 sends.
/// Gates writing it in `AggregatingStep::serializeSettings`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_COMBINE_ROWS = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 2 of `Aggregating` and version 1 of `MergingAggregated`.
/// They carry the aggregation hash version (`AggregationHashVersion`) and the choice of the aggregation methods in their
/// bytes, and do not read them from the plan settings. `AggregationHashVersion::NullableKeysAndPackedString` lets the
/// methods of fixed-width keys and one `String` key take nullable keys. An older plan has
/// `AggregationHashVersion::Initial`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 1 of `ArrayJoin`, with its sizes-only columns.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_ONLY_SIZES = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that knows the bloom-filter settings of the preliminary `DISTINCT`
/// (`distinct_set_limit_for_enabling_bloom_filter`, `distinct_bloom_filter_bytes`,
/// `distinct_pass_ratio_threshold_for_disabling_bloom_filter` and `distinct_bloom_filter_max_ratio_of_set_bits`).
/// Below it, the names are not written, because a strict named schema makes an older peer throw on an unknown
/// name; that peer then runs its exact `DISTINCT` without the bloom filter, which gives the same result.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_BLOOM_FILTER = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 1 of `Filter`, which may carry the query condition cache
/// key. Release 26.12 is at version 23 and knows only version 0 of `Filter`.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FILTER_QUERY_CONDITION_CACHE = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that carries the `enable_amac_in_hash_join` plan setting. Older plans use
/// ordinary hash join lookups.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_HASH_JOIN_AMAC = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 4 of `Join`, which carries the position of the column
/// that each input of the actions DAG reads. Below it, a join whose columns the names do not find is not sent.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_POSITIONS = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 3 of `Join`, which carries the source relations assigned
/// to expressions that read no input. Below it, a join with such an assignment is not sent.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_SOURCE_ASSIGNMENTS = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that carries the `min_bytes_before_external_sort` plan setting.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_SORT = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 2 of `ReadFromMergeTree`, which carries the suffix of the
/// coordinator stream of a parallel replicas read (`SelectQueryInfo::parallel_replicas_read_suffix`). A read with the
/// suffix cannot be written below it.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_REPLICAS_READ_STREAM = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 3 of `ReadFromMergeTree`, which carries the name of the
/// projection the read reads. A projection read is not shipped to a peer below this version.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PROJECTION_READ = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that carries the `read_in_order_use_buffering` and
/// `read_in_order_use_virtual_row_per_block` plan settings of `Sorting`. A plan of a lower version does not have them, and
/// a worker takes their defaults.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER_BUFFERING = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 1 of `ReadFromTable`, which carries the row policy filter of
/// the read. A read with such a filter is not sent to a peer below this version.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROW_LEVEL_FILTER = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
/// First query-plan serialization version that writes version 1 of `ShuffleSend`, which carries whether the hash of the keys
/// is mixed before it selects the bucket. With an older plan, every worker uses the hash without the mix, as release 26.12
/// does, so workers of both releases send equal keys to the same bucket.
static constexpr auto DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SHUFFLE_KEY_HASH_MIX = DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION;
}
