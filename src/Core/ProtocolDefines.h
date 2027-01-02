#pragma once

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
/// 54512: these methods also take nullable keys. A peer below this revision uses
/// `nullable_prealloc_serialized` for them. A serialized plan carries the aggregation hash version instead (see
/// `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`).
static constexpr auto DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD = 54512;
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
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_PATHS = 17;
static constexpr auto DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION
    = DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_PATHS;

static constexpr auto DATA_LAKE_TABLE_STATE_SNAPSHOT_PROTOCOL_VERSION = 1;

static constexpr auto DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS = 54453;
static constexpr auto DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS = 54475;

static constexpr auto DBMS_MERGE_TREE_PART_INFO_VERSION = 1;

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

/// Version 1 added the initiator's settings changes to the task.
/// Version 2 added per-stream streaming-exchange ports to exchange_stream_sources.
/// Version 3 added the error code of a failed task to its status reply.
/// Version 4 added runtime filter receive descriptors to the task.
/// Version 5 added the batched start of a query's tasks on one worker (`start_tasks`).
/// Version 6 added the data that the tasks of a stage share on the worker (`WorkerPayload`), after the tasks of the stage.
/// Version 6 is also the version of release 26.12, with the backport of the payloads
/// (https://github.com/ClickHouse/ClickHouse/pull/142125). So the bytes of version 6 do not change anymore, and a later
/// change of the task takes version 7.
static constexpr auto DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION = 6;
/// First distributed-task serialization version that carries the runtime filter receive descriptors.
static constexpr auto DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_RUNTIME_FILTERS = 4;
/// First distributed-task serialization version of a `start_tasks` batch.
static constexpr auto DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_TASK_BATCHES = 5;
/// First distributed-task serialization version whose batch stages carry the payloads of the worker.
static constexpr auto DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_WORKER_PAYLOADS = 6;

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

/// Preserve empty strings in unlimited `groupConcat` states with a non-empty separator.
static constexpr auto DBMS_MIN_REVISION_WITH_GROUP_CONCAT_EMPTY_STRING = 54501;

/// Both sides send the whole range of query-plan serialization versions that they support
/// (`DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION`, `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`) and the bitmap of
/// the plan formats (`DBMS_QUERY_PLAN_SERIALIZATION_FORMATS`): the server in `Hello`, the client in the addendum.
/// Before it, only the server sent its maximum version, so the writer of a plan did not know if the reader had removed
/// the support of an old version.
static constexpr auto DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE = 54502;

/// The interserver secret hash of a `Query` packet length-prefixes each of its fields, and the salt of the
/// initiator starts with `INTERSERVER_SALT_MARKER_V3`.
static constexpr auto DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3 = 54503;
/// Send the null maps of Nullable columns in the native protocol in the compact form,
/// in which a column without NULLs has no null map data (see `SerializationCompactNullMap`).
static constexpr auto DBMS_MIN_REVISION_WITH_COMPACT_NULL_MAP_SERIALIZATION = 54516;

/// The `Query` packet carries the data encoding of the query (`Protocol::DataEncoding`). With `Formatted`, the server
/// sends the result of the query encoded in an output format (`ResultFormat` and `FormattedData` packets) instead of
/// `Native` blocks, and the client sends the data of an `INSERT` encoded in an input format (`FormattedData` packets)
/// when the server asks for it with a `FormattedDataRequest` packet.
static constexpr auto DBMS_MIN_PROTOCOL_VERSION_WITH_FORMATTED_DATA = 54520;

/// The maximum size of the payload of a `FormattedData` packet. Senders split the data into packets of about
/// `DBMS_DEFAULT_BUFFER_SIZE` bytes; the limit only protects the receiver from a peer that announces a huge packet.
static constexpr auto DBMS_MAX_FORMATTED_DATA_PACKET_SIZE = 64ULL * 1024 * 1024;

/// Version of ClickHouse TCP protocol.
///
/// Should be incremented manually on protocol changes.
///
/// NOTE: DBMS_TCP_PROTOCOL_VERSION has nothing common with VERSION_REVISION,
/// later is just a number for server version (one number instead of commit SHA)
/// for simplicity (sometimes it may be more convenient in some use cases).
static constexpr auto DBMS_TCP_PROTOCOL_VERSION = 54520;

}
