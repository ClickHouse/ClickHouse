#include <Core/QueryPlanSerializationCapabilities.h>

#include <Core/QueryPlanProtocolDefines.h>
#include <Common/Exception.h>

#include <algorithm>
#include <bit>
#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

static_assert((DBMS_QUERY_PLAN_SERIALIZATION_FORMATS & (1ULL << static_cast<UInt8>(QueryPlanSerializationFormat::Binary))) != 0);

QueryPlanSerializationCapabilities QueryPlanSerializationCapabilities::legacyPeer(UInt64 max_version)
{
    return {
        .min_version = QueryPlanSerializationVersion::min,
        .max_version = max_version,
        .formats = 1ULL << static_cast<UInt8>(QueryPlanSerializationFormat::Binary),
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
        .version = QueryPlanSerializationVersion(max_version),
        .format = static_cast<QueryPlanSerializationFormat>(std::countr_zero(formats)),
    };
}

String QueryPlanSerializationCapabilities::toString() const
{
    return fmt::format("versions [{}, {}], formats {:#x}", min_version, max_version, formats);
}

QueryPlanSerializationChoice chooseQueryPlanSerialization(const QueryPlanSerializationCapabilities & peer)
{
    const QueryPlanSerializationCapabilities own;
    if (auto choice = own.intersect(peer).choose())
        return *choice;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Cannot serialize a query plan for the peer: it supports {}, and this server supports {}",
        peer.toString(), own.toString());
}

}
