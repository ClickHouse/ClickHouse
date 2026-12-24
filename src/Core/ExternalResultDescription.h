#pragma once

#include <vector>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>


namespace DB
{
/** Common part for implementation of MySQLSource, MongoDBSource and others.
  */
struct ExternalResultDescription
{
    enum struct ValueType
    {
        vtUInt8,
        vtUInt16,
        vtUInt32,
        vtUInt64,
        vtInt8,
        vtInt16,
        vtInt32,
        vtInt64,
        vtInt256,
        vtFloat32,
        vtFloat64,
        vtEnum8,
        vtEnum16,
        vtString,
        vtDate,
        vtDate32,
        vtDateTime,
        vtUUID,
        vtUUID2,
        vtDateTime64,
        vtTime,
        vtTime64,
        vtDecimal32,
        vtDecimal64,
        vtDecimal128,
        vtDecimal256,
        vtDecimal512,
        vtArray,
        vtFixedString,
        vtPoint,
        vtGeometry,
    };

    Block sample_block;
    VectorWithMemoryTracking<std::pair<ValueType, bool /* is_nullable */>> types;

    ExternalResultDescription() = default;
    explicit ExternalResultDescription(const Block & sample_block_);

    void init(const Block & sample_block_);
};

}
