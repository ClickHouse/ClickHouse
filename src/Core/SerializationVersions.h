#pragma once

#include <Core/ProtocolDefines.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <base/types.h>


namespace DB
{

/// The version of the binary encoding of data types (`encodeDataType`, see `DBMS_DATA_TYPE_BINARY_ENCODING_VERSION`).
class DataTypeBinaryEncodingVersion
{
public:
    static constexpr UInt64 max = DBMS_DATA_TYPE_BINARY_ENCODING_VERSION;

    constexpr DataTypeBinaryEncodingVersion() = default;
    constexpr explicit DataTypeBinaryEncodingVersion(UInt64 value_) : value(value_) {}

    [[nodiscard]] constexpr UInt64 get() const { return value; }

private:
    UInt64 value = max;
};

/// The version of `ActionsDAG::serialize` (see `DBMS_ACTIONS_DAG_SERIALIZATION_VERSION`). 0 means unversioned: the version
/// is not written.
class ActionsDAGSerializationVersion
{
public:
    static constexpr UInt64 max = DBMS_ACTIONS_DAG_SERIALIZATION_VERSION;

    constexpr ActionsDAGSerializationVersion() = default;
    constexpr explicit ActionsDAGSerializationVersion(UInt64 value_) : value(value_) {}

    [[nodiscard]] constexpr UInt64 get() const { return value; }
    [[nodiscard]] constexpr bool isVersioned() const { return value != 0; }
    [[nodiscard]] constexpr bool hasIndexHintActions() const { return value >= 2; }

    /// Every version of `ActionsDAG` encodes the types with the version 0.
    [[nodiscard]] constexpr DataTypeBinaryEncodingVersion dataTypeEncodingVersion() const
    {
        static_assert(DataTypeBinaryEncodingVersion::max == 0);
        return DataTypeBinaryEncodingVersion(0);
    }

private:
    UInt64 value = max;
};

/// The version of the content of a query plan (see `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`). It converts to `UInt64`,
/// because many steps compare it with the constants `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_*`.
class QueryPlanSerializationVersion
{
public:
    static constexpr UInt64 min = DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION;
    static constexpr UInt64 max = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
    static_assert(min <= max);

    constexpr QueryPlanSerializationVersion() = default;
    constexpr explicit QueryPlanSerializationVersion(UInt64 value_) : value(value_) {}

    constexpr operator UInt64() const { return value; } /// NOLINT(google-explicit-constructor)

    [[nodiscard]] constexpr bool isSupported() const { return min <= value && value <= max; }

    /// The versions of the components that a plan carries. A writer and a reader of a plan get the same versions from the
    /// version in the stream.
    [[nodiscard]] constexpr ActionsDAGSerializationVersion actionsDAGVersion() const
    {
        if (value >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_INDEX_HINT_ACTIONS)
            return ActionsDAGSerializationVersion(2);
        if (value >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ACTIONS_DAG_VERSION)
            return ActionsDAGSerializationVersion(1);
        return ActionsDAGSerializationVersion(0);
    }

    /// Every version of a plan encodes the types with the version 0.
    [[nodiscard]] constexpr DataTypeBinaryEncodingVersion dataTypeEncodingVersion() const
    {
        static_assert(DataTypeBinaryEncodingVersion::max == 0);
        return DataTypeBinaryEncodingVersion(0);
    }

private:
    UInt64 value = max;
};

inline UInt64 format_as(DataTypeBinaryEncodingVersion version) { return version.get(); }
inline UInt64 format_as(ActionsDAGSerializationVersion version) { return version.get(); }
inline UInt64 format_as(QueryPlanSerializationVersion version) { return version; }

}
