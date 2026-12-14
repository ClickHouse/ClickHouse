#pragma once

#include <base/types.h>

#include <optional>


namespace DB
{

/// The encoding of the plan container. The identifier of a format is the number of its bit in
/// `DBMS_QUERY_PLAN_SERIALIZATION_FORMATS`, and it is written after the version at the start of a plan.
enum class QueryPlanSerializationFormat : UInt8
{
    /// The binary encoding that `QueryPlan::serialize` writes.
    Native = 0,
};

/// The version and the format with which a plan is written.
struct QueryPlanSerializationChoice
{
    UInt64 version = 0;
    QueryPlanSerializationFormat format = QueryPlanSerializationFormat::Native;
};

/// What a peer can read and write: a range of query-plan serialization versions and a set of plan formats.
/// The two sides of a connection send it during the handshake (see `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`).
struct QueryPlanSerializationCapabilities
{
    UInt64 min_version = 0;
    UInt64 max_version = 0;
    /// Bit N is set if the format with the identifier N is supported.
    UInt64 formats = 0;

    /// The capabilities of this binary.
    [[nodiscard]] static QueryPlanSerializationCapabilities current();

    /// The capabilities of a peer whose protocol revision is below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`.
    /// Such a peer sends only its maximum version (or nothing, below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION`). Its
    /// minimum version is not known, so it is 0: the releases that do not send it have a minimum that is not above the
    /// minimum of this binary, so the common range is correct. It supports only the format `Native`.
    [[nodiscard]] static QueryPlanSerializationCapabilities legacyPeer(UInt64 max_version);

    [[nodiscard]] bool supportsVersion(UInt64 version) const { return min_version <= version && version <= max_version; }
    [[nodiscard]] bool supportsFormat(QueryPlanSerializationFormat format) const;
    [[nodiscard]] bool supports(const QueryPlanSerializationChoice & choice) const
    {
        return supportsVersion(choice.version) && supportsFormat(choice.format);
    }

    /// The capabilities that both `*this` and `other` have. The range can be empty (`min_version > max_version`).
    [[nodiscard]] QueryPlanSerializationCapabilities intersect(const QueryPlanSerializationCapabilities & other) const;

    /// The highest common version and a common format, or nothing if there is none.
    [[nodiscard]] std::optional<QueryPlanSerializationChoice> choose() const;

    [[nodiscard]] String toString() const;
};

/// The versions of the components that a plan carries, chosen from the version of the plan. A writer and a reader of a
/// plan get the same versions from the version in the stream. Other containers of these components have their own
/// functions, or write the version 0.
/// The version of `ActionsDAG::serialize` (`ACTIONS_DAG_SERIALIZATION_VERSION`).
UInt64 actionsDAGVersionForQueryPlan(UInt64 plan_version);
/// The version of `encodeDataType` (`DATA_TYPE_BINARY_ENCODING_VERSION`).
UInt64 dataTypeBinaryEncodingVersionForQueryPlan(UInt64 plan_version);

/// Returns the version and the format with which this binary writes a plan for `peer`.
/// Throws `NOT_IMPLEMENTED` if they have no common version or no common format.
QueryPlanSerializationChoice chooseQueryPlanSerialization(const QueryPlanSerializationCapabilities & peer);

}
