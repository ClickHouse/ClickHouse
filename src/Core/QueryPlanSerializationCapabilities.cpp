#include <Core/QueryPlanSerializationCapabilities.h>

#include <Common/Exception.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Interpreters/ActionsDAG.h>

#include <algorithm>
#include <bit>
#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

static_assert(DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION <= DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
static_assert((DBMS_QUERY_PLAN_SERIALIZATION_FORMATS & (1ULL << static_cast<UInt8>(QueryPlanSerializationFormat::Native))) != 0);

QueryPlanSerializationCapabilities QueryPlanSerializationCapabilities::current()
{
    return {
        .min_version = DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION,
        .max_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION,
        .formats = DBMS_QUERY_PLAN_SERIALIZATION_FORMATS,
    };
}

QueryPlanSerializationCapabilities QueryPlanSerializationCapabilities::legacyPeer(UInt64 max_version)
{
    return {
        .min_version = 0,
        .max_version = max_version,
        .formats = 1ULL << static_cast<UInt8>(QueryPlanSerializationFormat::Native),
    };
}

bool QueryPlanSerializationCapabilities::supportsFormat(QueryPlanSerializationFormat format) const
{
    return (formats & (1ULL << static_cast<UInt8>(format))) != 0;
}

QueryPlanSerializationCapabilities QueryPlanSerializationCapabilities::intersect(const QueryPlanSerializationCapabilities & other) const
{
    return {
        .min_version = std::max(min_version, other.min_version),
        .max_version = std::min(max_version, other.max_version),
        .formats = formats & other.formats,
    };
}

std::optional<QueryPlanSerializationChoice> QueryPlanSerializationCapabilities::choose() const
{
    if (min_version > max_version || formats == 0)
        return std::nullopt;

    /// The formats are not ordered. While there is only one, the lowest identifier is the choice.
    return QueryPlanSerializationChoice{
        .version = max_version,
        .format = static_cast<QueryPlanSerializationFormat>(std::countr_zero(formats)),
    };
}

String QueryPlanSerializationCapabilities::toString() const
{
    return fmt::format("versions [{}, {}], formats {:#x}", min_version, max_version, formats);
}

UInt64 actionsDAGVersionForQueryPlan(UInt64 plan_version)
{
    if (plan_version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ACTIONS_DAG_VERSION)
        return ACTIONS_DAG_SERIALIZATION_VERSION;
    return ACTIONS_DAG_SERIALIZATION_VERSION_UNVERSIONED;
}

UInt64 dataTypeBinaryEncodingVersionForQueryPlan(UInt64 /*plan_version*/)
{
    /// Every plan version has the version 0 of the encoding of types.
    static_assert(DATA_TYPE_BINARY_ENCODING_VERSION == 0);
    return 0;
}

QueryPlanSerializationChoice chooseQueryPlanSerialization(const QueryPlanSerializationCapabilities & peer)
{
    const auto own = QueryPlanSerializationCapabilities::current();
    if (auto choice = own.intersect(peer).choose())
        return *choice;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Cannot serialize a query plan for the peer: it supports {}, and this server supports {}",
        peer.toString(), own.toString());
}

}
