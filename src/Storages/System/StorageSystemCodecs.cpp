
#include <Storages/System/StorageSystemCodecs.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnNullable.h>
#include <Compression/CompressionFactory.h>


namespace DB
{

ColumnsDescription StorageSystemCodecs::getColumnsDescription()
{
    return ColumnsDescription
    {
        { "name",                   make_intrusive<DataTypeString>(), "Codec name."},
        { "method_byte",            make_intrusive<DataTypeUInt8>(), "Byte which indicates codec in compressed file."},
        { "is_compression",         make_intrusive<DataTypeUInt8>(), "True if this codec compresses something. Otherwise it can be just a transformation that helps compression."},
        { "is_generic_compression", make_intrusive<DataTypeUInt8>(), "The codec is a generic compression algorithm like lz4, zstd."},
        { "is_encryption",          make_intrusive<DataTypeUInt8>(), "The codec encrypts."},
        { "is_timeseries_codec",    make_intrusive<DataTypeUInt8>(), "The codec is for floating point timeseries codec."},
        { "tier",                   getSettingsTierEnum(), "Support level for this codec (e.g. 'Production', 'Beta' or 'Experimental')."},
        { "description",            make_intrusive<DataTypeString>(), "A high-level description of the codec."},
    };
}

void StorageSystemCodecs::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    CompressionCodecFactory::instance().fillCodecDescriptions(res_columns);
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemCodecs) }
