#pragma once

#include <Core/SerializationVersions.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Core/Block_fwd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

struct SerializedSetsRegistry;
struct DeserializedSetsRegistry;

/// Serialization context passed to `IQueryPlanStep::serialize`.
/// Settings are handled separately via `serializeSettings` method.
struct QueryPlanStepSerialization
{
    QueryPlanStepSerialization(
        WriteBuffer & out_,
        SerializedSetsRegistry & registry_,
        QueryPlanSerializationVersion version_ = {},
        UInt64 step_version_ = 0,
        bool for_cache_key_ = false,
        const Block * input_header_ = nullptr)
        : out(out_)
        , registry(registry_)
        , for_cache_key(for_cache_key_)
        , version(version_)
        , actions_dag_version(version_.actionsDAGVersion())
        , data_type_encoding_version(version_.dataTypeEncodingVersion())
        , step_version(step_version_)
        , input_header(input_header_)
    {
    }

    WriteBuffer & out;
    SerializedSetsRegistry & registry;

    // Set when a step is serialized to compute its Auto-PR plan cache-key hash (not for transmission).
    // In that mode the serialization omits fields that would otherwise break hash matching between the
    // single-node and distributed (parallel-replicas) plan builds: `AggregatingStep`'s `final` flag
    // (which differs between those builds) and its stats-collecting cache key, the runtime-filter
    // id value in `ActionsDAG::serialize`, and the same rendezvous key in `BuildRuntimeFilterStep`.
    // MUST be kept in sync with `for_cache_key` on `SerializedSetsRegistry` (the registry one drives
    // `ActionsDAG::serialize`, this one drives the step's own `serialize`): set both or neither.
    const bool for_cache_key;

    /// Query-plan serialization version the stream is being written with (DBMS_QUERY_PLAN_SERIALIZATION_VERSION).
    const QueryPlanSerializationVersion version;
    /// The versions of the components, chosen from `version`.
    const ActionsDAGSerializationVersion actions_dag_version;
    const DataTypeBinaryEncodingVersion data_type_encoding_version;

    /// This step's own serialization version, chosen by the registry for the stable global `version`
    /// and written next to the step. A step bumps it on any change to its bytes and branches its
    /// `serialize` on it. Zero for a step that has never changed its format.
    UInt64 step_version;

    /// The stream is a query plan cache entry: it is read back only by the same server process, never by
    /// another server, so a step may write cache-only payloads without changing its wire format.
    bool for_query_plan_cache = false;

    /// The step's input header, set only when serializing for a cache key (see
    /// `calculateHashTableCacheKeys`). It is what gives a column name in a payload an identity beyond
    /// its text - see `writeCacheKeyColumnName`.
    const Block * const input_header;

    /// Write a column name carried by a step's payload (a GROUP BY key, an aggregate argument, a sort
    /// column, ...). In cache-key mode the index of the analyzer-generated table qualifier is erased,
    /// because it is branch-local: the same column is `__table3.o_custkey` in one plan build and
    /// `__table4.o_custkey` in the other. Erasing it also merges the same name taken from two different
    /// join inputs, so the column's position in `input_header` is written alongside to tell those apart.
    /// See `writeCacheKeyColumnName` and `ActionsDAG::Node::updateHash`.
    void writeColumnName(const String & name) const;
};

struct SerializedSetsRegistry;

/// The output headers of the children of a step being deserialized. The number of children comes from
/// the serialized plan, so it may not be what the step expects: accessing a missing child throws
/// instead of reading out of bounds. Converts to `const SharedHeaders &` to pass all of them on.
class DeserializedInputHeaders
{
public:
    DeserializedInputHeaders(const SharedHeaders & headers_) : headers(headers_) {} /// NOLINT(google-explicit-constructor)
    /// Only a reference is stored, so a temporary vector would dangle right after the initialization.
    DeserializedInputHeaders(SharedHeaders && headers_) = delete;
    operator const SharedHeaders &() const { return headers; } /// NOLINT(google-explicit-constructor)

    [[nodiscard]] size_t size() const { return headers.size(); }
    [[nodiscard]] bool empty() const { return headers.empty(); }
    [[nodiscard]] auto begin() const { return headers.begin(); }
    [[nodiscard]] auto end() const { return headers.end(); }

    [[nodiscard]] const SharedHeader & at(size_t i) const;
    [[nodiscard]] const SharedHeader & operator[](size_t i) const { return at(i); }
    [[nodiscard]] const SharedHeader & front() const { return at(0); }
    [[nodiscard]] const SharedHeader & back() const { return at(headers.empty() ? 0 : headers.size() - 1); }

private:
    const SharedHeaders & headers;
};

/// Deserialization context passed to `IQueryPlanStep::deserialize`.
struct QueryPlanStepDeserialization
{
    QueryPlanStepDeserialization(
        ReadBuffer & in_,
        DeserializedSetsRegistry & registry_,
        const ContextPtr & context_,
        const SharedHeaders & input_headers_,
        const SharedHeader & output_header_,
        const QueryPlanSerializationSettings & settings_,
        QueryPlanSerializationVersion version_ = {},
        UInt64 step_version_ = 0,
        size_t max_type_complexity_ = 0,
        bool skipping_ = false,
        int header_mismatch_error_code_ = ErrorCodes::LOGICAL_ERROR)
        : in(in_)
        , registry(registry_)
        , context(context_)
        , input_headers(input_headers_)
        , output_header(output_header_)
        , settings(settings_)
        , max_type_complexity(max_type_complexity_)
        , version(version_)
        , actions_dag_version(version_.actionsDAGVersion())
        , step_version(step_version_)
        , skipping(skipping_)
        , header_mismatch_error_code(header_mismatch_error_code_)
    {
    }

    /// The input headers are stored by reference, so temporary headers would dangle right after the initialization.
    QueryPlanStepDeserialization(
        ReadBuffer &, DeserializedSetsRegistry &, const ContextPtr &, SharedHeaders &&, const SharedHeader &,
        const QueryPlanSerializationSettings &, QueryPlanSerializationVersion = {}, UInt64 = 0, size_t = 0, bool = false,
        int = ErrorCodes::LOGICAL_ERROR) = delete;

    ReadBuffer & in;
    DeserializedSetsRegistry & registry;
    VectorWithMemoryTracking<StoragePtr> storage_holders;    /// Storages that are referenced by the step and need to be kept alive

    /// A copy: a caller can pass a `ContextMutablePtr`, which converts to a temporary `ContextPtr`.
    const ContextPtr context;

    DeserializedInputHeaders input_headers;
    const SharedHeader output_header;
    const QueryPlanSerializationSettings & settings;

    /// Binary type-decoding complexity limit resolved once at the deserialization entry point (0 == unlimited).
    /// A client QueryPlan packet (TCPHandler::receiveQueryPlan) passes the effective
    /// input_format_binary_max_type_complexity; trusted server-to-server plans pass 0.
    const size_t max_type_complexity;

    /// Query-plan serialization version the stream was written with (DBMS_QUERY_PLAN_SERIALIZATION_VERSION).
    const QueryPlanSerializationVersion version;
    /// The version of `ActionsDAG`, chosen from `version`.
    const ActionsDAGSerializationVersion actions_dag_version;

    /// This step's own serialization version, read from the stream and already checked against the
    /// versions this binary can read for the step. The step branches its `deserialize` on it.
    const UInt64 step_version;
    /// The plan is being drained (e.g. TCPHandler::skipData) and will be discarded, not executed.
    /// Steps that are expensive or need execution-only context (index analysis, parallel-replicas
    /// callbacks) may read their bytes but build a lightweight placeholder instead of a real step.
    const bool skipping;
    /// The error code of a step header mismatch, `INCORRECT_DATA` for a plan from an untrusted source, e.g. a client.
    const int header_mismatch_error_code;
    /// The stream is a query plan cache entry written by `serializeForQueryPlanCache` of this process.
    bool for_query_plan_cache = false;
};

}
