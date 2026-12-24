#pragma once

#include <Core/QueryPlanProtocolDefines.h>
#include <Core/SerializationVersions.h>
#include <base/types.h>

#include <optional>


namespace DB
{

/// The encoding of the plan container. The identifier of a format is the number of its bit in
/// `DBMS_QUERY_PLAN_SERIALIZATION_FORMATS`, and it is written after the version at the start of a plan.
enum class QueryPlanSerializationFormat : UInt8
{
    /// The binary encoding that `QueryPlan::serialize` writes.
    Binary = 0,
};

/// The version and the format with which a plan is written.
struct QueryPlanSerializationChoice
{
    QueryPlanSerializationVersion version;
    QueryPlanSerializationFormat format = QueryPlanSerializationFormat::Binary;
};

/// What a peer can read and write: a range of query-plan serialization versions and a set of plan formats.
/// The two sides of a connection send it during the handshake (see `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`).
struct QueryPlanSerializationCapabilities
{
    /// The default is the capabilities of this binary.
    UInt64 min_version = QueryPlanSerializationVersion::min;
    UInt64 max_version = QueryPlanSerializationVersion::max;
    /// Bit N is set if the format with the identifier N is supported.
    UInt64 formats = DBMS_QUERY_PLAN_SERIALIZATION_FORMATS;

    /// The capabilities of a peer whose protocol revision is below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE`.
    /// Such a peer sends only its maximum version (or nothing, below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION`). Its
    /// minimum version is not known, so it is the minimum of this binary: such releases do not have a higher minimum, and
    /// only the common range is used. If `max_version` is below it, the common range is empty, and no plan is sent to the
    /// peer. It supports only the format `Binary`.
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

/// Returns the version and the format with which this binary writes a plan for `peer`.
/// Throws `NOT_IMPLEMENTED` if they have no common version or no common format.
QueryPlanSerializationChoice chooseQueryPlanSerialization(const QueryPlanSerializationCapabilities & peer);

}
