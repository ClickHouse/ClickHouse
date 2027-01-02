
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/logger_useful.h>
#include <base/arithmeticOverflow.h>
#include <Common/Allocator.h>
#include <Formats/ColumnNameMaps.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Utils.h>
#include <Processors/Formats/Impl/ArrowGeoTypes.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnTuple.h>
#include <Columns/FilterDescription.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/hasNullable.h>
#include <DataTypes/TypeTree.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/checkStackSize.h>
#include <Common/SipHash.h>
#include <Common/iota.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/castColumnToRequestedType.h>
#include <Functions/FunctionTopKFilter.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/extractStringValueFilters.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/TopKThresholdTracker.h>
#include <IO/CompressionMethod.h>
#include <IO/Deflate/Checksums.h>
#include <IO/DeflateOneShot.h>
#include <IO/ZstdContext.h>
#include <Processors/Formats/Impl/Parquet/Decoding.h>
#include <Processors/Formats/Impl/Parquet/GeoFilter.h>
#include <Processors/Formats/Impl/Parquet/VariantEncoding.h>
#include <Processors/Formats/Impl/Parquet/parquetBloomFilterHash.h>
#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Processors/Formats/Impl/Parquet/SchemaConverter.h>
#include <Storages/SelectQueryInfo.h>
#include <base/find_symbols.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>
#include <base/sanitizer_defs.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>

#include <algorithm>
#include <bit>
#include <mutex>
#include <fmt/ranges.h>
#include <lz4.h>
#include <zstd.h>

#if USE_SNAPPY
#include <snappy.h>
#endif

namespace DB::ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int FEATURE_IS_NOT_ENABLED_AT_BUILD_TIME;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
}

namespace ProfileEvents
{
    extern const Event ParquetRowsFilterExpression;
    extern const Event ParquetColumnsFilterExpression;
    extern const Event ParquetReadPages;
    extern const Event ParquetPrunedPages;
    extern const Event ParquetTopKPrunedPages;
    extern const Event ParquetColumnChunksPagesLocatedFromHeaders;
    extern const Event ParquetRowsDecodedAsDictionaryIndexes;
    extern const Event ParquetFooterReadMicroseconds;
    extern const Event ParquetColumnChunksParsed;
    extern const Event ParquetDecompressedBytes;
    extern const Event ParquetPagesDecompressedToSkipRows;
    extern const Event ColumnsCacheHits;
    extern const Event ColumnsCacheMisses;
    extern const Event ParquetRuntimeFilterPrunedRowGroups;
    extern const Event ParquetRowGroupsFullyMatchingPrewhere;
    extern const Event ParquetRuntimeFilterPrunedPages;
    extern const Event ParquetTopKRowGroupsBoundedByDictionary;
    extern const Event ParquetMetadataCacheOffsetIndexHits;
    extern const Event ParquetMetadataCacheColumnIndexHits;
    extern const Event ParquetPrewhereConditionsReordered;
    extern const Event RuntimeFilterBlocksProcessed;
    extern const Event RuntimeFilterBlocksSkipped;
}

namespace DB::Parquet
{

/// parquet-cpp before Arrow 3.0 wrote `DataPageV2` pages compressed but set their `is_compressed` flag to false
/// (ARROW-10353). Such files carry the application name `parquet-cpp` with a version below 2.0.0; later versions
/// call themselves `parquet-cpp-arrow`. Arrow C++ decompresses their pages anyway (ARROW-17100), and so do we.
static bool writesCompressedV2PagesAsUncompressed(std::string_view created_by)
{
    static constexpr std::string_view prefix = "parquet-cpp version ";
    if (!created_by.starts_with(prefix))
        return false;
    created_by.remove_prefix(prefix.size());
    if (created_by.empty() || !isNumericASCII(created_by.front()))
        return false;
    UInt64 major = 0;
    for (size_t i = 0; i < created_by.size() && isNumericASCII(created_by[i]) && major < 2; ++i)
        major = major * 10 + static_cast<UInt64>(created_by[i] - '0');
    return major < 2;
}

/// The smallest memory limit in effect for the current thread: of the query, of the user, or of the server.
/// 0 if there is none.
static size_t memoryLimitOfCurrentThread()
{
    size_t limit = 0;
    for (MemoryTracker * tracker = CurrentThread::getMemoryTracker(); tracker; tracker = tracker->getParent())
    {
        const Int64 hard_limit = tracker->getHardLimit();
        if (hard_limit > 0 && (limit == 0 || size_t(hard_limit) < limit))
            limit = size_t(hard_limit);
    }
    return limit;
}

/// The size of a column, bounded from above, with the values of each `LowCardinality` column in it expanded over all
/// its rows, as e.g. a conversion to a type without `LowCardinality` takes them. `IColumn::byteSize` counts only the
/// dictionary and the indexes, which may be much smaller.
/// Nothing, if the column has a `JSON` or a `Dynamic` column in it: their output is not bounded by their size, e.g.
/// `toJSONString` repeats the names of the paths of `JSON` in every row, while the column holds each name once.
/// The values of an `Enum` are stored as `Int8` or `Int16`, while their names are in the type, so each value of such
/// a column in it is counted with `enum_bytes_per_value` more, see `maxEnumBytesPerValue`. The columns of `Int8` and
/// `Int16` that are not of an `Enum` are counted so as well: it is not known from the column which they are.
static std::optional<size_t> maxByteSizeWithExpandedValues(const IColumn & column, size_t enum_bytes_per_value)
{
    if (typeid_cast<const ColumnObject *>(&column) || typeid_cast<const ColumnDynamic *>(&column))
        return std::nullopt;
    /// A `ColumnReplicated` holds each value once, while the query may materialize it in every row. This reader does not
    /// write one to the columns cache (see `preparePrewhere`: a column that can be written to the cache is not decoded
    /// as `ColumnReplicated`), so this is only a safeguard: its size is not risked.
    if (typeid_cast<const ColumnReplicated *>(&column))
        return std::nullopt;
    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
    {
        const IColumn & dictionary = *low_cardinality->getDictionary().getNestedNotNullableColumn();
        size_t max_value_bytes = 0;
        for (size_t i = 0; i < dictionary.size(); ++i)
            max_value_bytes = std::max(max_value_bytes, dictionary.byteSizeAt(i));
        /// The column itself, and each row expanded, with a byte of a null map.
        return low_cardinality->byteSize() + low_cardinality->size() * (max_value_bytes + 1);
    }
    /// The subcolumns are counted with their values expanded, which is never less than their size.
    std::optional<size_t> res = column.byteSize();
    if (enum_bytes_per_value && (typeid_cast<const ColumnInt8 *>(&column) || typeid_cast<const ColumnInt16 *>(&column)))
        *res += column.size() * enum_bytes_per_value;
    column.forEachSubcolumn([&](const IColumn::WrappedPtr & subcolumn)
    {
        if (!res)
            return;
        const std::optional<size_t> subcolumn_bytes = maxByteSizeWithExpandedValues(*subcolumn, enum_bytes_per_value);
        if (subcolumn_bytes)
            *res += *subcolumn_bytes - subcolumn->byteSize();
        else
            res.reset();
    });
    return res;
}

/// Calls `callback` for every `Enum` in the type, nested ones included, with the memory that its value takes when it
/// is converted to its name, e.g. by `toString`: the longest name, its terminating zero, and an offset of
/// `ColumnString`. The column of an `Enum` takes only an integer per value, so this is not bounded by its size.
static void forEachEnumBytesPerValue(const IDataType & type, const std::function<void(size_t)> & callback)
{
    auto add_names = [&](const auto & values)
    {
        size_t max_name_bytes = 0;
        for (const auto & [name, _] : values)
            max_name_bytes = std::max(max_name_bytes, name.size());
        callback(max_name_bytes + 1 + sizeof(UInt64));
    };
    forEachInTypeTree(type, [&](const IDataType & nested_type)
    {
        if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(&nested_type))
            add_names(enum8->getValues());
        else if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(&nested_type))
            add_names(enum16->getValues());
    });
}

/// The memory that a value of any single `Enum` in the type takes when it is converted to its name, see
/// `forEachEnumBytesPerValue`. Zero if there is no `Enum` in the type.
static size_t maxEnumBytesPerValue(const IDataType & type)
{
    size_t res = 0;
    forEachEnumBytesPerValue(type, [&](size_t bytes) { res = std::max(res, bytes); });
    return res;
}

/// The memory that a value of the whole type takes with all its `Enum` values converted to their names, e.g. of all
/// elements of a `Tuple`. Used for a column filled with defaults, which has no primitive columns to charge each `Enum`
/// to.
static size_t sumEnumBytesPerValue(const IDataType & type)
{
    size_t res = 0;
    forEachEnumBytesPerValue(type, [&](size_t bytes) { res += bytes; });
    return res;
}

/// The memory that one value of the type takes in its column: `value` if set, otherwise the default value of the type,
/// as `formOutputColumn` fills a missing column with. The `Enum` names are not counted, see `sumEnumBytesPerValue`.
/// Computed from the type, not by inserting the value into a column: the default of a `FixedString` is as long as the
/// type, e.g. 12 MiB for a `FixedString(12582912)`, and this is called before any row is filtered, for every missing
/// column, even if no row is read. Only a value of a variable-size leaf type, such as `String`, is inserted into a
/// column: it is not longer than `value`, which is already in memory.
/// Nothing, if the output of the values is not bounded by their size, see `maxByteSizeWithExpandedValues`.
static std::optional<size_t> defaultValueByteSize(const IDataType & type, const Field * value)
{
    if (value && value->isNull())
        value = nullptr;

    const TypeIndex kind = type.getTypeId();
    if (kind == TypeIndex::Object || kind == TypeIndex::Dynamic)
        return std::nullopt;

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&type))
    {
        /// The default is `NULL`, which takes a discriminator and an offset. The member of a value is not known here,
        /// so it is counted as the widest member, if all of them have a fixed size.
        const size_t bytes = sizeof(ColumnVariant::Discriminator) + sizeof(ColumnVariant::Offset);
        if (!value)
            return bytes;
        if (!variant_type->haveMaximumSizeOfValue())
            return std::nullopt;
        return bytes + variant_type->getMaximumSizeOfValueInMemory();
    }

    auto sum_of_elements = [](const DataTypes & element_types, const FieldVector * values) -> std::optional<size_t>
    {
        size_t res = 0;
        for (size_t i = 0; i < element_types.size(); ++i)
        {
            const std::optional<size_t> bytes = defaultValueByteSize(*element_types[i], values ? &values->at(i) : nullptr);
            if (!bytes)
                return std::nullopt;
            res += *bytes;
        }
        return res;
    };

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        const std::optional<size_t> nested_bytes = defaultValueByteSize(*nullable_type->getNestedType(), value);
        if (!nested_bytes)
            return std::nullopt;
        return 1 + *nested_bytes;
    }
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        const std::optional<size_t> dictionary_bytes = defaultValueByteSize(*low_cardinality_type->getDictionaryType(), value);
        if (!dictionary_bytes)
            return std::nullopt;
        return sizeof(UInt8) + *dictionary_bytes;
    }
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
        return sum_of_elements(tuple_type->getElements(), value ? &value->safeGet<Tuple>() : nullptr);
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        /// The default is an empty array, which takes an offset.
        size_t res = sizeof(ColumnArray::Offset);
        if (value)
        {
            for (const Field & element : value->safeGet<Array>())
            {
                const std::optional<size_t> element_bytes = defaultValueByteSize(*array_type->getNestedType(), &element);
                if (!element_bytes)
                    return std::nullopt;
                res += *element_bytes;
            }
        }
        else if (!defaultValueByteSize(*array_type->getNestedType(), nullptr))
            return std::nullopt;
        return res;
    }
    if (const auto * map_type = typeid_cast<const DataTypeMap *>(&type))
    {
        const DataTypes key_value_types{map_type->getKeyType(), map_type->getValueType()};
        size_t res = sizeof(ColumnArray::Offset);
        if (value)
        {
            for (const Field & key_value : value->safeGet<Map>())
            {
                const std::optional<size_t> key_value_bytes = sum_of_elements(key_value_types, &key_value.safeGet<Tuple>());
                if (!key_value_bytes)
                    return std::nullopt;
                res += *key_value_bytes;
            }
        }
        else if (!sum_of_elements(key_value_types, nullptr))
            return std::nullopt;
        return res;
    }

    /// A leaf type of a fixed size. Not checked before the compound types: the maximum size of a `Tuple` is the sum of
    /// the maximum sizes of its elements, and the maximum size of a `Variant` does not include its discriminator and
    /// offset, so a `Tuple` of `Variant` would be undercounted.
    if (type.haveMaximumSizeOfValue())
        return type.getMaximumSizeOfValueInMemory();

    /// A leaf type without a fixed size, e.g. `String`.
    auto column = type.createColumn();
    if (value)
        column->insert(*value);
    else
        column->insertDefault();
    return column->byteSizeAt(0);
}

template <typename E>
static bool isValidThriftEnum(const E & e, const std::map<int, const char *> & valid_values) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- thrift-generated `parq::_*_VALUES_TO_NAMES` are std::map
{
    return valid_values.contains(thriftEnumToInt(e));
}

template <typename E>
static void checkThriftEnum(const E & e, const std::map<int, const char *> & valid_values, const char * what) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- thrift-generated `parq::_*_VALUES_TO_NAMES` are std::map
{
    if (!isValidThriftEnum(e, valid_values))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid {} in Parquet metadata", what);
}

/// These enums are closed, so an out-of-range value can only be corruption. Must run before the
/// metadata is copied or moved: the generated copy and move constructors load every enum field.
static void checkSchemaElementEnums(const parq::FileMetaData & file_metadata)
{
    for (const parq::SchemaElement & element : file_metadata.schema)
    {
        auto check = [&](const auto & value, const std::map<int, const char *> & valid_values, std::string_view what) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- thrift-generated `parq::_*_VALUES_TO_NAMES` are std::map
        {
            if (!isValidThriftEnum(value, valid_values))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid {} {} of Parquet column {}", what, thriftEnumToInt(value), element.name);
        };
        check(element.type, parq::_Type_VALUES_TO_NAMES, "physical type");
        check(element.repetition_type, parq::_FieldRepetitionType_VALUES_TO_NAMES, "repetition type");
        if (thriftEnumToInt(element.converted_type) != LEGACY_NULL_CONVERTED_TYPE)
            check(element.converted_type, parq::_ConvertedType_VALUES_TO_NAMES, "converted type");
    }
}

/// Whether the advisory `encoding_stats` of a column chunk count exactly one data page.
static bool hasOneDataPage(const parq::ColumnMetaData & meta)
{
    if (!meta.__isset.encoding_stats)
        return false;
    Int64 data_pages = 0;
    for (const parq::PageEncodingStats & s : meta.encoding_stats)
    {
        if (s.count < 0 || !isValidThriftEnum(s.page_type, parq::_PageType_VALUES_TO_NAMES))
            return false;
        if (s.page_type == parq::PageType::DATA_PAGE || s.page_type == parq::PageType::DATA_PAGE_V2)
            data_pages += s.count;
    }
    return data_pages == 1;
}

static void decompressLZ4Raw(const char * data, size_t compressed_size, size_t uncompressed_size, char * out)
{
    if (compressed_size > INT32_MAX || uncompressed_size > INT32_MAX)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Compressed page is too long");
    int n = LZ4_decompress_safe(data, out, int(compressed_size), int(uncompressed_size));
    if (n < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed compressed page");
    if (size_t(n) != uncompressed_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected uncompressed page size");
}

static bool tryDecompressLZ4Hadoop(const char * data, size_t compressed_size, size_t uncompressed_size, char * out)
{
    if (compressed_size > INT32_MAX || uncompressed_size > INT32_MAX)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Compressed page is too long");

    /// From TryDecompressHadoop in arrow/cpp/src/arrow/util/compression_lz4.cc:
    ///  > Parquet files written with the Hadoop Lz4Codec use their own framing.
    ///  > The input buffer can contain an arbitrary number of "frames", each
    ///  > with the following structure:
    ///  > - bytes 0..3: big-endian uint32_t representing the frame decompressed size
    ///  > - bytes 4..7: big-endian uint32_t representing the frame compressed size
    ///  > - bytes 8...: frame compressed data
    while (compressed_size > 0)
    {
        if (compressed_size < 8)
            return false;
        size_t frame_uncompressed_size = unalignedLoadEndian<std::endian::big, UInt32>(data);
        size_t frame_compressed_size = unalignedLoadEndian<std::endian::big, UInt32>(data + 4);
        data += 8;
        compressed_size -= 8;
        if (frame_compressed_size > compressed_size || frame_uncompressed_size > uncompressed_size)
            return false;

        int n = LZ4_decompress_safe(data, out, int(frame_compressed_size), int(frame_uncompressed_size));
        if (n < 0 || size_t(n) != frame_uncompressed_size)
            return false;

        data += frame_compressed_size;
        compressed_size -= frame_compressed_size;
        out += frame_uncompressed_size;
        uncompressed_size -= frame_uncompressed_size;
    }
    return uncompressed_size == 0;
}

/// Decodes the ZSTD frames at the start of the page until `uncompressed_size` bytes are produced; the rest of the page
/// is not read. Returns the produced size or a zstd error code.
static size_t decompressZSTDFramesUntilFull(ZSTD_DCtx * ctx, const char * data, size_t compressed_size, char * out, size_t uncompressed_size)
{
    size_t consumed = 0;
    size_t produced = 0;
    while (produced < uncompressed_size && consumed < compressed_size)
    {
        size_t frame_size = ZSTD_findFrameCompressedSize(data + consumed, compressed_size - consumed);
        if (ZSTD_isError(frame_size))
            return frame_size;
        size_t res = ZSTD_decompressDCtx(ctx, out + produced, uncompressed_size - produced, data + consumed, frame_size);
        if (ZSTD_isError(res))
            return res;
        consumed += frame_size;
        produced += res;
    }
    return produced;
}

namespace
{

/// The context shared by the ZSTD pages that the current `decodePrimitiveColumn` call decodes on this thread.
thread_local ZstdDCtxPtr * current_zstd_context = nullptr;

class ScopedZstdContext
{
public:
    ScopedZstdContext() : outer(current_zstd_context)
    {
        if (!outer)
            current_zstd_context = &ctx;
    }

    ~ScopedZstdContext()
    {
        if (!outer)
            current_zstd_context = nullptr;
    }

    ScopedZstdContext(const ScopedZstdContext &) = delete;
    ScopedZstdContext & operator=(const ScopedZstdContext &) = delete;

private:
    ZstdDCtxPtr ctx;
    ZstdDCtxPtr * outer;
};

/// The number of blocks this thread's runtime filter lookups have processed with their filter, or skipped because the filter is
/// disabled. A lookup whose filter isn't ready counts neither.
UInt64 countRuntimeFilterBlocks()
{
    const auto & events = CurrentThread::getProfileEvents();
    return events[ProfileEvents::RuntimeFilterBlocksProcessed] + events[ProfileEvents::RuntimeFilterBlocksSkipped];
}

/// The step measurements count reads in granules. Parquet has none, so a row subgroup of `rows` rows counts as granules of 8192 rows
/// (the default `index_granularity`). It passes all of them or none: the later steps skip a row subgroup only if a step empties it.
size_t countGranules(size_t rows)
{
    constexpr size_t rows_per_granule = 8192;
    return (rows + rows_per_granule - 1) / rows_per_granule;
}

}

static void decompress(const char * data, size_t compressed_size, size_t uncompressed_size, parq::CompressionCodec::type codec, char * out)
{
    /// Some writers store no bytes for an empty values section (all-null DataPageV2); most codecs reject that.
    if (uncompressed_size == 0)
        return;

    ProfileEvents::increment(ProfileEvents::ParquetDecompressedBytes, uncompressed_size);
    CompressionMethod method = CompressionMethod::None;
    switch (codec)
    {
        case parq::CompressionCodec::UNCOMPRESSED:
            chassert(false);
            break;
        case parq::CompressionCodec::SNAPPY:
#if USE_SNAPPY
        {
            /// Can't use CompressionMethod::Snappy because it dispatches to HadoopSnappyReadBuffer,
            /// which expects some additional header before the compressed block.
            size_t actual_uncompressed_size = 0;
            if (!snappy::GetUncompressedLength(data, compressed_size, &actual_uncompressed_size))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Malformed snappy compressed page (couldn't get uncompressed length)");
            if (actual_uncompressed_size != uncompressed_size)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected uncompressed page size");
            if (!snappy::RawUncompress(data, compressed_size, out))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Malformed snappy compressed page");
            return;
        }
#else
            throw Exception(ErrorCodes::FEATURE_IS_NOT_ENABLED_AT_BUILD_TIME, "Cannot decompress Snappy: ClickHouse was compiled without Snappy support");
#endif
        case parq::CompressionCodec::GZIP:
            /// The whole page is in memory and the uncompressed size is known, so it is decompressed at once,
            /// which is faster than through a buffer.
            DeflateOneShot::decompress(CompressionMethod::Gzip, data, compressed_size, out, uncompressed_size);
            return;
        case parq::CompressionCodec::LZO:
            /// Arrow also doesn't support it.
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "LZO decompression is not supported");
        case parq::CompressionCodec::BROTLI:
            method = CompressionMethod::Brotli;
            break;
        case parq::CompressionCodec::ZSTD:
        {
            ZstdDCtxPtr own_ctx;
            ZstdDCtxPtr & ctx = current_zstd_context ? *current_zstd_context : own_ctx;
            if (!ctx)
            {
                ctx.reset(ZSTD_createDCtx());
                if (!ctx)
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot create a ZSTD decompression context");
            }
            size_t res = ZSTD_decompressDCtx(ctx.get(), out, uncompressed_size, data, compressed_size);
            if (ZSTD_isError(res))
                res = decompressZSTDFramesUntilFull(ctx.get(), data, compressed_size, out, uncompressed_size);
            if (ZSTD_isError(res))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed ZSTD compressed page: {}", ZSTD_getErrorName(res));
            if (res != uncompressed_size)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected uncompressed page size");
            return;
        }
        case parq::CompressionCodec::LZ4_RAW:
        {
            /// LZ4 block.
            decompressLZ4Raw(data, compressed_size, uncompressed_size, out);
            return;
        }
        case parq::CompressionCodec::LZ4:
            /// LZ4 with or without hadoop framing - we have to guess.
            /// In parquet this is deprecated in favor of LZ4_RAW.
            if (!tryDecompressLZ4Hadoop(data, compressed_size, uncompressed_size, out))
                decompressLZ4Raw(data, compressed_size, uncompressed_size, out);
            return;
    }
    if (method == CompressionMethod::None)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected compression codec in parquet: {}", thriftToString(codec));

    auto mem_buf = std::make_unique<ReadBuffer>(const_cast<char *>(data), compressed_size, 0);
    std::unique_ptr<ReadBuffer> decompressor = wrapReadBufferWithCompressionMethod(
        std::move(mem_buf),
        method,
        /*zstd_window_log_max*/ 0,
        /// Parquet's `SNAPPY` codec is raw block compression and is special-cased above —
        /// this dispatch never sees it, so the snappy mode here is irrelevant.
        SnappyMode::Basic,
        uncompressed_size,
        out);
    size_t pos = 0;
    while (pos < uncompressed_size)
    {
        decompressor->set(out + pos, uncompressed_size - pos);
        if (!decompressor->next())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Unexpected end of compressed page: decompressed {} of {} bytes", pos, uncompressed_size);
        chassert(decompressor->position() == out + pos);
        size_t n = decompressor->available();
        chassert(n <= uncompressed_size - pos);
        pos += n;
    }
}

void Reader::init(const ReadOptions & options_, const Block & sample_block_, FormatFilterInfoPtr format_filter_info_)
{
    options = options_;
    sample_block = &sample_block_;
    format_filter_info = format_filter_info_;
}

const parq::FileMetaData Reader::empty_file_metadata{};

/// The largest adaptive footer read, and the most bytes before the footer that `readFileFooter` keeps for the prefetcher.
static constexpr size_t max_kept_bytes_before_footer = 2ul << 20;

std::shared_ptr<const FileFooter> Reader::readFileFooter(Prefetcher & prefetcher, size_t footer_read_size)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParquetFooterReadMicroseconds);

    /// Parquet file ends with:
    ///  * serialized FileMetaData struct,
    ///  * [4 bytes] size of serialized FileMetaData struct,
    ///  * "PAR1" magic bytes.

    size_t file_size = prefetcher.getFileSize();
    if (file_size <= 8)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet file too short: {} bytes", file_size);

    /// A second read of a local file or a locally cached tail is cheap; elsewhere one adaptive-size read (less where requests are
    /// cheap) usually covers the footer.
    if (footer_read_size == 0)
    {
        const size_t adaptive_read_size = std::min(file_size, std::clamp<size_t>(file_size / 100, 128ul << 10, max_kept_bytes_before_footer));
        const bool second_read_is_cheap = prefetcher.isLocalFile()
            || prefetcher.isRangeCachedLocally(file_size - adaptive_read_size, adaptive_read_size);
        footer_read_size = second_read_is_cheap ? 64ul << 10 : prefetcher.remoteFooterReadSize(adaptive_read_size);
    }
    /// The read must cover at least the 8-byte trailer (metadata size + magic) so the offsets below
    /// don't underflow; an explicit `footer_read_size` smaller than that is bumped up to 8.
    size_t initial_read_size = std::min(file_size, std::max<size_t>(footer_read_size, 8));
    PaddedPODArray<char> buf(initial_read_size);
    prefetcher.readSync(buf.data(), initial_read_size, file_size - initial_read_size);

    if (memcmp(buf.data() + initial_read_size - 4, "PAR1", 4) != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not a Parquet file (wrong magic bytes at the end of file)");

    const int32_t metadata_size_i32 = unalignedLoadLittleEndian<int32_t>(buf.data() + initial_read_size - 8);
    if (metadata_size_i32 <= 0 || size_t(metadata_size_i32) + 8 > file_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Bad metadata size in parquet file: {} bytes", metadata_size_i32);

    size_t metadata_size = size_t(metadata_size_i32);
    auto footer = std::make_shared<FileFooter>();
    if (metadata_size + 8 > initial_read_size)
    {
        size_t remaining_bytes_to_read = metadata_size + 8 - initial_read_size;
        footer->serialized.resize(metadata_size);
        memcpy(footer->serialized.data() + remaining_bytes_to_read, buf.data(), initial_read_size - 8);
        prefetcher.readSync(footer->serialized.data(), remaining_bytes_to_read, file_size - metadata_size - 8);
    }
    else
    {
        footer->serialized.assign(buf.data() + initial_read_size - 8 - metadata_size, metadata_size);
    }

    deserializeFileMetaDataWithoutColumnChunks(
        footer->metadata, footer->serialized.data(), footer->serialized.size(), footer->column_chunk_offsets);
    checkSchemaElementEnums(footer->metadata);
    checkSchemaTree(footer->metadata);

    /// The bytes before the footer are usually the page index and the last bloom filters.
    if (metadata_size + 8 < initial_read_size)
    {
        size_t bytes_before_footer = initial_read_size - metadata_size - 8;
        size_t tail_offset = file_size - initial_read_size;
        if (initial_read_size <= max_kept_bytes_before_footer)
        {
            buf.resize(bytes_before_footer);
            prefetcher.keepTail(tail_offset, std::move(buf));
        }
        else
        {
            size_t kept_bytes = std::min(bytes_before_footer, max_kept_bytes_before_footer);
            PaddedPODArray<char> kept(kept_bytes);
            memcpy(kept.data(), buf.data() + bytes_before_footer - kept_bytes, kept_bytes);
            prefetcher.keepTail(tail_offset + bytes_before_footer - kept_bytes, std::move(kept));
        }
    }
    return footer;
}

/// The length of the dictionary page of a column chunk with a declared `dictionary_page_offset`.
static size_t getDictionaryPageLength(const parq::ColumnChunk & column_meta)
{
    /// We assume that the dictionary page is immediately followed by the first data page.
    size_t dict_page_offset = size_t(column_meta.meta_data.dictionary_page_offset);
    size_t data_page_offset = size_t(column_meta.meta_data.data_page_offset);
    if (data_page_offset < dict_page_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Invalid Parquet metadata: the dictionary page offset {} of a column chunk is after its data page offset {}",
            dict_page_offset, data_page_offset);
    return data_page_offset - dict_page_offset;
}

void Reader::fixUpColumnChunk(parq::ColumnChunk & column, bool written_by_old_duckdb)
{
    /// Some writers incorrectly set dictionary_page_offset offset to 0 when there's no dictionary
    /// page at offset 0 in the file. Work around it.
    if (column.meta_data.__isset.dictionary_page_offset && column.meta_data.dictionary_page_offset == 0)
        column.meta_data.__isset.dictionary_page_offset = false;

    /// Consider two quirks:
    ///  (1) Some versions of spark didn't write dictionary_page_offset even when dictionary page is
    ///      present. Instead, data_page_offset points to the dictionary page.
    ///  (2) Old DuckDB versions (<= 0.10.2) wrote incorrect data_page_offset when dictionary is
    ///      present.
    /// We work around (1) in initializeDataPage by allowing dictionary page in place of data page.
    /// We work around (2) here by converting it to case (1):
    ///   data_page_offset = dictionary_page_offset
    ///   dictionary_page_offset.reset()
    /// Note: newer versions of DuckDB include version number in the `created_by` string, so this
    /// `if` only applies to relatively old versions. Newer versions don't have this bug.
    if (written_by_old_duckdb && !column.__isset.offset_index_offset && column.meta_data.__isset.dictionary_page_offset)
    {
        column.meta_data.data_page_offset = column.meta_data.dictionary_page_offset;
        column.meta_data.__isset.dictionary_page_offset = false;
        column.meta_data.dictionary_page_offset = 0;
    }
}

static void parseColumnChunksOfFooter(
    const FileFooter & footer, const ColumnIndices & column_indices, VectorWithMemoryTracking<FileColumnChunks> & parsed)
{
    ProfileEvents::increment(ProfileEvents::ParquetColumnChunksParsed, column_indices.size());
    deserializeColumnChunks(footer.serialized.data(), footer.serialized.size(), footer.column_chunk_offsets, column_indices, parsed);
    const bool written_by_old_duckdb = footer.metadata.created_by == "DuckDB";
    for (auto & columns : parsed)
        for (auto & column : columns.chunks)
            Reader::fixUpColumnChunk(column, written_by_old_duckdb);
}

SharedFileFooter::SharedFileFooter(std::shared_ptr<const FileFooter> footer_)
    : footer(std::move(footer_))
    , column_chunks(std::make_shared<SharedFileColumnChunks>())
{
}

void Reader::setFileFooter(
    std::shared_ptr<const FileFooter> footer,
    VectorWithMemoryTracking<FileColumnChunksPtr> cached_column_chunks_,
    SharedFileColumnChunksPtr shared_column_chunks_,
    KeptOffsetIndexesPtr kept_offset_indexes_)
{
    file_footer = std::move(footer);
    cached_column_chunks = std::move(cached_column_chunks_);
    shared_column_chunks = std::move(shared_column_chunks_);
    kept_offset_indexes = std::move(kept_offset_indexes_);
}

VectorWithMemoryTracking<KeptOffsetIndexes::Entry> Reader::takeReadOffsetIndexes()
{
    std::lock_guard lock(read_offset_indexes_mutex);
    return std::exchange(read_offset_indexes, {});
}

size_t Reader::numColumnChunks(size_t row_group_idx) const
{
    return file_footer->numColumnChunks(row_group_idx);
}

const parq::ColumnChunk & Reader::getColumnChunk(size_t row_group_idx, size_t column_idx) const
{
    if (column_idx >= column_chunks.size() || !column_chunks[column_idx] || column_idx >= numColumnChunks(row_group_idx))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column chunk {} of Parquet row group {} was not parsed", column_idx, row_group_idx);
    return column_chunks[column_idx]->chunks[row_group_idx];
}

void Reader::parseColumnChunks()
{
    ColumnIndices column_indices;
    column_indices.reserve(primitive_columns.size());
    for (const PrimitiveColumnInfo & column_info : primitive_columns)
        column_indices.push_back(column_info.column_idx);
    std::sort(column_indices.begin(), column_indices.end());
    column_indices.erase(std::unique(column_indices.begin(), column_indices.end()), column_indices.end());

    column_chunks.clear();
    ensureColumnChunks(column_indices);
}

void Reader::ensureColumnChunks(const ColumnIndices & column_indices)
{
    if (!column_indices.empty() && column_indices.back() >= column_chunks.size())
        column_chunks.resize(column_indices.back() + 1);
    /// Held while parsing, so that the readers of the same file that need the same columns at the same
    /// time wait for one of them to parse them instead of parsing them too.
    std::unique_lock<std::mutex> shared_lock;
    VectorWithMemoryTracking<FileColumnChunksPtr> * shared = nullptr;
    if (shared_column_chunks)
    {
        shared_lock = std::unique_lock(shared_column_chunks->mutex);
        shared = &shared_column_chunks->column_chunks;
    }

    ColumnIndices indices_to_parse;
    for (size_t column_idx : column_indices)
    {
        if (column_chunks[column_idx])
            continue;
        if (column_idx < cached_column_chunks.size() && cached_column_chunks[column_idx])
        {
            column_chunks[column_idx] = cached_column_chunks[column_idx];
            if (shared && (column_idx >= shared->size() || !(*shared)[column_idx]))
            {
                if (column_idx >= shared->size())
                    shared->resize(column_idx + 1);
                (*shared)[column_idx] = column_chunks[column_idx];
            }
        }
        else if (shared && column_idx < shared->size() && (*shared)[column_idx])
            column_chunks[column_idx] = (*shared)[column_idx];
        else
            indices_to_parse.push_back(column_idx);
    }

    if (!indices_to_parse.empty())
    {
        VectorWithMemoryTracking<FileColumnChunks> parsed;
        parseColumnChunksOfFooter(*file_footer, indices_to_parse, parsed);
        for (size_t k = 0; k < indices_to_parse.size(); ++k)
            column_chunks[indices_to_parse[k]] = std::make_shared<const FileColumnChunks>(std::move(parsed[k]));

        if (shared)
        {
            if (indices_to_parse.back() >= shared->size())
                shared->resize(indices_to_parse.back() + 1);
            for (size_t column_idx : indices_to_parse)
                (*shared)[column_idx] = column_chunks[column_idx];
        }
    }
}

std::optional<UnorderedSetWithMemoryTracking<UInt64>> Reader::selectRowGroups(const RowGroupSelection & row_group_selection)
{
    if (!std::holds_alternative<RowGroupByteRange>(row_group_selection))
        return selectRowGroups(*file_footer, row_group_selection, nullptr);
    if (const auto * row_group_starts = getRowGroupStarts())
        return selectByteRange(*row_group_starts, std::get<RowGroupByteRange>(row_group_selection));
    ensureColumnChunks({0});
    return selectRowGroups(*file_footer, row_group_selection, column_chunks[0].get());
}

std::optional<UnorderedSetWithMemoryTracking<UInt64>> Reader::selectRowGroups(
    const FileFooter & footer, const RowGroupSelection & row_group_selection, const FileColumnChunks * first_column)
{
    if (std::holds_alternative<std::monostate>(row_group_selection))
        return std::nullopt;
    if (const auto * row_group_ids = std::get_if<UnorderedSetWithMemoryTracking<UInt64>>(&row_group_selection))
        return *row_group_ids;

    return selectRowGroupsStartingInRange(getRowGroupStartOffsets(footer, first_column), std::get<RowGroupByteRange>(row_group_selection));
}

VectorWithMemoryTracking<UInt64> Reader::getRowGroupStartOffsets(const FileFooter & footer, const FileColumnChunks * first_column)
{
    VectorWithMemoryTracking<FileColumnChunks> parsed;
    if (!first_column)
    {
        parseColumnChunksOfFooter(footer, {0}, parsed);
        first_column = parsed.data();
    }

    VectorWithMemoryTracking<UInt64> offsets;
    offsets.reserve(footer.metadata.row_groups.size());
    for (size_t row_group_idx = 0; row_group_idx < footer.metadata.row_groups.size(); ++row_group_idx)
    {
        if (footer.numColumnChunks(row_group_idx) == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Row group has no column chunks");
        const auto & column = first_column->chunks[row_group_idx].meta_data;
        Int64 offset = column.data_page_offset;
        if (column.__isset.dictionary_page_offset && column.dictionary_page_offset > 0 && column.dictionary_page_offset < offset)
            offset = column.dictionary_page_offset;
        if (offset < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative column chunk offset in row group: {}", offset);
        offsets.push_back(UInt64(offset));
    }
    return offsets;
}

UnorderedSetWithMemoryTracking<UInt64> Reader::selectRowGroupsStartingInRange(
    const VectorWithMemoryTracking<UInt64> & row_group_start_offsets, const RowGroupByteRange & range)
{
    UnorderedSetWithMemoryTracking<UInt64> selected;
    for (size_t row_group_idx = 0; row_group_idx < row_group_start_offsets.size(); ++row_group_idx)
    {
        const UInt64 offset = row_group_start_offsets[row_group_idx];
        if (range.offset <= offset && offset - range.offset < range.length)
            selected.insert(row_group_idx);
    }
    return selected;
}

std::shared_ptr<const VectorWithMemoryTracking<size_t>> Reader::buildFirstRows(const FileFooter & footer)
{
    const auto & row_groups = footer.metadata.row_groups;
    auto first_rows = std::make_shared<VectorWithMemoryTracking<size_t>>();
    first_rows->reserve(row_groups.size() + 1);
    size_t rows = 0;
    first_rows->push_back(rows);
    for (size_t row_group_idx = 0; row_group_idx < row_groups.size(); ++row_group_idx)
    {
        if (row_groups[row_group_idx].num_rows < 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Row group {} has negative row count: {}", row_group_idx, row_groups[row_group_idx].num_rows);
        rows += size_t(row_groups[row_group_idx].num_rows);
        first_rows->push_back(rows);
    }
    return first_rows;
}

std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> Reader::buildRowGroupStarts(
    const FileFooter & footer, const FileColumnChunks & first_column)
{
    const auto offsets = getRowGroupStartOffsets(footer, &first_column);
    auto starts = std::make_shared<VectorWithMemoryTracking<std::pair<UInt64, size_t>>>();
    starts->reserve(offsets.size());
    for (size_t row_group_idx = 0; row_group_idx < offsets.size(); ++row_group_idx)
        starts->emplace_back(offsets[row_group_idx], row_group_idx);
    std::sort(starts->begin(), starts->end());
    return starts;
}

UnorderedSetWithMemoryTracking<UInt64> Reader::selectByteRange(
    const VectorWithMemoryTracking<std::pair<UInt64, size_t>> & row_group_starts, const RowGroupByteRange & range)
{
    UnorderedSetWithMemoryTracking<UInt64> selected;
    auto it = std::lower_bound(row_group_starts.begin(), row_group_starts.end(), std::pair<UInt64, size_t>(range.offset, 0));
    for (; it != row_group_starts.end() && it->first - range.offset < range.length; ++it)
        selected.insert(it->second);
    return selected;
}

std::shared_ptr<const VectorWithMemoryTracking<size_t>> Reader::getFirstRows(const FileFooter & footer, SharedFileColumnChunks & shared)
{
    std::lock_guard lock(shared.row_group_index_mutex);
    if (!shared.first_rows)
        shared.first_rows = buildFirstRows(footer);
    return shared.first_rows;
}

std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> Reader::getRowGroupStarts(
    const FileFooter & footer, SharedFileColumnChunks & shared)
{
    {
        std::lock_guard lock(shared.row_group_index_mutex);
        if (shared.row_group_starts)
            return shared.row_group_starts;
    }

    FileColumnChunksPtr first_column;
    {
        std::lock_guard lock(shared.mutex);
        if (!shared.column_chunks.empty() && shared.column_chunks[0])
        {
            first_column = shared.column_chunks[0];
        }
        else
        {
            VectorWithMemoryTracking<FileColumnChunks> parsed;
            parseColumnChunksOfFooter(footer, {0}, parsed);
            first_column = std::make_shared<const FileColumnChunks>(std::move(parsed[0]));
            if (shared.column_chunks.empty())
                shared.column_chunks.resize(1);
            shared.column_chunks[0] = first_column;
        }
    }

    std::lock_guard lock(shared.row_group_index_mutex);
    if (!shared.row_group_starts)
        shared.row_group_starts = buildRowGroupStarts(footer, *first_column);
    return shared.row_group_starts;
}

const VectorWithMemoryTracking<size_t> * Reader::getFirstRows()
{
    if (!shared_column_chunks)
        return nullptr;
    return getFirstRows(*file_footer, *shared_column_chunks).get();
}

const VectorWithMemoryTracking<std::pair<UInt64, size_t>> * Reader::getRowGroupStarts()
{
    if (!shared_column_chunks)
        return nullptr;
    ensureColumnChunks({0});
    return getRowGroupStarts(*file_footer, *shared_column_chunks).get();
}

/// Only float statistics can hide a value from their own min/max: per parquet.thrift, NaN is
/// excluded from min/max, and a reader must assume NaNs are present unless a nan count says otherwise.
static bool typeMayHoldNaN(const IDataType & type)
{
    return WhichDataType(removeLowCardinalityAndNullable(type.getPtr())).isFloat();
}

void Reader::getHyperrectangleForRowGroup(
    size_t row_group_idx,
    Hyperrectangle & hyperrectangle,
    VectorWithMemoryTracking<UInt8> & bounds_may_hide_nan,
    bool only_spatial_bbox) const
{
    bounds_may_hide_nan.assign(hyperrectangle.size(), 0);
    for (const PrimitiveColumnInfo & column_info : primitive_columns)
    {
        const bool used_by_static_condition
            = column_info.used_by_key_condition && (!only_spatial_bbox || column_info.is_spatial_bbox_column);
        if (!used_by_static_condition && !column_info.used_by_join_runtime_filter)
            continue;
        if (!column_info.decoder.allow_stats)
            continue;
        const auto & column_meta = getColumnChunk(row_group_idx, column_info.column_idx).meta_data;
        try
        {
            if (!column_meta.__isset.statistics)
                continue;

            /// The Range must be in terms of the type that checkInHyperrectangle compares it
            /// against, which may differ from decoded_type - see cast_stats_to_output_type.
            const IDataType & output_block_type = *extended_sample_block_data_types.at(column_info.idx_in_output_block);

            Range & range = hyperrectangle[column_info.idx_in_output_block];

            bool nullable = column_info.levels.back().def > 0;
            /// Without arrays a valid chunk has num_values == num_rows.
            bool always_null = column_meta.statistics.__isset.null_count &&
                            column_meta.statistics.null_count == column_meta.num_values &&
                            (column_info.levels.back().rep > 0 || column_meta.num_values == file_metadata().row_groups.at(row_group_idx).num_rows);
            bool can_be_null = !column_meta.statistics.__isset.null_count ||
                            column_meta.statistics.null_count != 0;

            const bool has_min = column_meta.statistics.__isset.min_value;
            const bool has_max = column_meta.statistics.__isset.max_value;
            const auto & converter = column_info.decoder.fixed_size_converter;
            if (!(nullable && always_null) && (!has_min || !has_max) && converter && converter->statsNeedBothBounds())
                continue;

            bounds_may_hide_nan[column_info.idx_in_output_block] = !(nullable && always_null)
                && typeMayHoldNaN(output_block_type)
                && !(column_meta.statistics.__isset.nan_count && column_meta.statistics.nan_count == 0);

            setRangeFromStatistics(
                range, column_info, output_block_type,
                has_min ? &column_meta.statistics.min_value : nullptr,
                has_max ? &column_meta.statistics.max_value : nullptr,
                always_null, can_be_null);
        }
        catch (Exception & e)
        {
            /// covering.bbox columns exist only for this optimization (they're never part of the
            /// query's own output or WHERE columns) - malformed helper stats must fail closed
            /// (skip pruning for this row group) rather than aborting the whole read, and
            /// "input_format_parquet_filter_push_down=0" would not even disable this path.
            if (column_info.is_spatial_bbox_column && e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                continue;
            /// Only the JOIN runtime filter reads this column: reset its range, which the failed parse may have half-set,
            /// and skip pruning by it instead of failing the query.
            if (!column_info.used_by_key_condition && e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            {
                hyperrectangle[column_info.idx_in_output_block] = Range::createWholeUniverse();
                continue;
            }
            e.addMessage("in column chunk statistics for column '{}'; use input_format_parquet_filter_push_down=0 to ignore", column_info.name);
            throw;
        }
    }
}

static std::optional<Range> decodeExactStatisticsRange(
    const Reader::PrimitiveColumnInfo & column_info, const std::string & min_value, const std::string & max_value,
    const IDataType & output_block_type)
{
    Range range = Range::createWholeUniverse();
    column_info.decoder.decodeField(min_value, /*is_max=*/ false, *column_info.decoded_type, output_block_type, range.left);
    column_info.decoder.decodeField(max_value, /*is_max=*/ true, *column_info.decoded_type, output_block_type, range.right);

    /// One unusable bound (`nan`, rescale overflow, sign mismatch) voids the other: the value behind it
    /// lands anywhere after `castColumn`, so the other bound no longer encloses what the query sees.
    if (range.left.isNull() || range.right.isNull())
        return std::nullopt;

    /// Under a narrowing type hint `decodeField` keeps the raw physical value while `castColumn` wraps the
    /// values (https://github.com/ClickHouse/ClickHouse/issues/118383); bounds exactly representable in
    /// the output type enclose no value the cast could move.
    Field left = tryConvertFieldToType(range.left, output_block_type, /*from_type_hint=*/ nullptr, /*format_settings=*/ {}, /*strict=*/ true);
    Field right = tryConvertFieldToType(range.right, output_block_type, /*from_type_hint=*/ nullptr, /*format_settings=*/ {}, /*strict=*/ true);
    if (left.isNull() || right.isNull())
        return std::nullopt;
    range.left = std::move(left);
    range.right = std::move(right);
    return range;
}

std::optional<Range> Reader::getTopKSortColumnRange(size_t row_group_idx) const
{
    if (!top_k_primitive_idx.has_value())
        return std::nullopt;
    const PrimitiveColumnInfo & column_info = primitive_columns[*top_k_primitive_idx];
    const auto & column_meta = getColumnChunk(row_group_idx, column_info.column_idx).meta_data;
    try
    {
        if (!column_meta.__isset.statistics)
            return std::nullopt;

        /// The statistics describe only the non-null values. A chunk that may contain nulls
        /// cannot be skipped by them: depending on NULLS FIRST/LAST, the current heap contents
        /// and `input_format_null_as_default`, its null rows themselves may belong to the top-K.
        bool nullable = column_info.levels.back().def > 0;
        bool no_nulls = column_meta.statistics.__isset.null_count && column_meta.statistics.null_count == 0;
        if (nullable && !no_nulls)
            return std::nullopt;

        if (!column_meta.statistics.__isset.min_value || !column_meta.statistics.__isset.max_value)
            return std::nullopt;

        /// Decode in terms of the output block type: that is the type of the column the sorting
        /// transforms above see, so the type the threshold `Field`s are compared in.
        const DataTypePtr & output_block_type_ptr = extended_sample_block_data_types.at(column_info.idx_in_output_block);

        /// `nan` is legally absent from Parquet min/max statistics (parquet.thrift: "When looking
        /// for NaN values, min and max should be ignored"), while `ORDER BY` sorts `nan` together
        /// with the NULLs. So, exactly like a chunk that may contain nulls, a floating-point chunk
        /// that may contain a `nan` is not bounded by its statistics and cannot be skipped by them.
        if (hasTypeThatCanContainFloat(output_block_type_ptr))
            return std::nullopt;

        /// Parquet orders `UUID` statistics bytewise (parquet.thrift gives the `UUID` logical type
        /// the `UNSIGNED` sort order, over the 16 big-endian bytes), while ClickHouse compares a
        /// `UUID` as its two 64-bit halves in the opposite order. So the bytewise `min_value` /
        /// `max_value` are not the extrema of the row group in the query's order - they can even
        /// come out inverted - and cannot bound it
        /// (https://github.com/ClickHouse/ClickHouse/issues/118371). This is the same situation as
        /// a collated `ORDER BY`: only the statistics shortcut is unusable, the per-row
        /// `__topKFilter` compares the decoded values and stays.
        if (WhichDataType(removeNullable(removeLowCardinality(output_block_type_ptr))).isUUID())
            return std::nullopt;

        auto range = decodeExactStatisticsRange(
            column_info, column_meta.statistics.min_value, column_meta.statistics.max_value, *output_block_type_ptr);
        if (!range)
            return std::nullopt;

        /// Same validation as the static min/max pruning path: self-contradictory statistics
        /// (`min_value > max_value`) must fail closed rather than become pruning input. We get here
        /// only for chunks proven to have no nulls, hence `can_be_null = false`.
        if (!adjustRangeFromIndexIfNeeded(*range, column_info, /*can_be_null=*/ false))
            return std::nullopt;

        return range;
    }
    catch (Exception & e)
    {
        e.addMessage(
            "in column chunk statistics for TopN sort column '{}'; use use_top_k_dynamic_filtering=0 to ignore",
            column_info.name);
        throw;
    }
}

std::optional<size_t> Reader::topKFilterStepColumn() const
{
    if (!format_filter_info || !format_filter_info->top_k_filter || !format_filter_info->top_k_filter->filter_rows)
        return {};
    /// The sort column is one of the requested output columns (the sorting above consumes it)
    /// and this file must physically store it (`top_k_column_is_read`, see
    /// prefilterAndInitRowGroups); if not, just skip the optimization - it only ever removes rows.
    if (!top_k_column_is_read)
        return {};
    return extended_sample_block.findPositionByName(format_filter_info->top_k_filter->column_name);
}

bool Reader::topKShouldSkipRowGroup(const RowGroup & row_group) const
{
    const auto & top_k = format_filter_info->top_k_filter;
    if (!top_k)
        return false;
    if (row_group.top_k_no_value_passes)
        return true;
    if (!row_group.top_k_sort_column_range.has_value())
        return false;
    const auto & tracker = *top_k->threshold_tracker;
    if (!tracker.isSet())
        return false;
    /// For ascending order, a row group whose minimum is already beyond the threshold cannot
    /// contain a row that improves the top-K heap; for descending, symmetrically the maximum.
    /// With several sort columns the comparison is non-strict on the other side (a value equal to the
    /// threshold may still tie-break into the heap on the remaining columns), matching `__topKFilter`.
    /// With one sort column it is strict while the threshold is backed by rows of the sort this read feeds,
    /// which then already holds enough rows that sort no later than the threshold.
    const Range & range = *row_group.top_k_sort_column_range;
    const Field & boundary = tracker.getDirection() == 1 ? range.left : range.right;
    /// `getTopKSortColumnRange` only hands out a range whose both bounds decoded into the output
    /// block type's value space, so this is unreachable - but the cost of being wrong is a lost
    /// row: the `Range` infinity sentinels are `Null`-typed `Field`s, which `TopKThresholdTrackerGeneric`
    /// compares as a SQL `NULL` - ordered by `nulls_direction` - rather than as an infinity, so an
    /// unbounded side would read as "beyond the threshold" and skip the row group (and which
    /// `TopKThresholdTrackerNumeric` rejects with an exception).
    chassert(!boundary.isNull());
    if (boundary.isNull())
        return false;
    if (top_k->single_sort_column && !tracker.isSharedByPlanCopies())
        return !tracker.isValueStrictlyInsideThreshold(boundary);
    return !tracker.isValueInsideThreshold(boundary);
}

bool Reader::topKRowGroupMayBeBoundedByDictionary(size_t row_group_idx, const std::optional<Range> & statistics_range) const
{
    /// A range exists only for a chunk without nulls (see `getTopKSortColumnRange`), which the dictionary does not hold.
    if (!top_k_dictionary_bound || !statistics_range.has_value())
        return false;
    const bool ascending = format_filter_info->top_k_filter->threshold_tracker->getDirection() == 1;
    const Field & bound = ascending ? statistics_range->left : statistics_range->right;
    if (bound.getType() != Field::Types::String || !bound.safeGet<String>().empty())
        return false;
    return columnChunkCanUseDictionaryFilter(getColumnChunk(row_group_idx, primitive_columns[*top_k_primitive_idx].column_idx));
}

static constexpr size_t max_top_k_dictionary_bound_size = 256;

void Reader::refineTopKRangeFromDictionary(RowGroup & row_group) const
{
    if (!top_k_dictionary_bound || !format_filter_info->top_k_filter->threshold_tracker->isSet())
        return;
    const ColumnChunk & column = row_group.columns.at(*top_k_primitive_idx);
    const Dictionary & dictionary = column.dictionary;
    if (!column.top_k_bound_from_dictionary || !dictionary.isInitialized() || dictionary.mode != Dictionary::Mode::StringPlain)
        return;

    /// The filter rejects the empty string, so the other values bound the rows that can reach the sort.
    std::optional<std::string_view> min_value;
    std::string_view max_value;
    for (size_t i = 0; i < dictionary.count; ++i)
    {
        size_t start = (i == 0 ? 0 : size_t(dictionary.offsets[i - 1])) + 4;
        size_t end = dictionary.offsets[i];
        if (start == end)
            continue;
        std::string_view value(dictionary.data.data() + start, end - start);
        if (!min_value)
        {
            min_value = value;
            max_value = value;
        }
        else if (value < *min_value)
            min_value = value;
        else if (value > max_value)
            max_value = value;
    }

    ProfileEvents::increment(ProfileEvents::ParquetTopKRowGroupsBoundedByDictionary);
    if (!min_value)
    {
        row_group.top_k_no_value_passes = true;
        return;
    }

    /// Cutting long values only widens the range. A cut maximum of only 0xFF bytes has no successor, so the statistic stays.
    String max_bound(max_value.substr(0, max_top_k_dictionary_bound_size));
    if (max_value.size() > max_top_k_dictionary_bound_size)
        max_bound = firstStringThatIsGreaterThanAllStringsWithPrefix(max_bound);
    Field right = max_bound.empty() ? row_group.top_k_sort_column_range->right : Field(std::move(max_bound));
    row_group.top_k_sort_column_range = Range(
        Field(String(min_value->substr(0, max_top_k_dictionary_bound_size))), true, std::move(right), true);
}

std::optional<Chunk> Reader::readMinMaxFromStatistics(const std::optional<UnorderedSetWithMemoryTracking<UInt64>> & row_groups_to_read) const
{
    /// Statistics cannot describe a subset of rows inside a row group.
    if (format_filter_info->rows_to_read)
        return std::nullopt;

    const size_t num_columns = sample_block->columns();
    VectorWithMemoryTracking<const PrimitiveColumnInfo *> columns_info(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
    {
        const auto & output_idx = sample_block_to_output_columns_idx.at(i);
        if (!output_idx.has_value())
            return std::nullopt;
        const OutputColumnInfo & output_info = output_columns.at(*output_idx);
        if (output_info.is_missing_column || !output_info.is_primitive)
            return std::nullopt;
        const PrimitiveColumnInfo & column_info = primitive_columns.at(output_info.primitive_start);
        if (!column_info.decoder.allow_stats || column_info.levels.back().rep > 0)
            return std::nullopt;
        /// Without the `TYPE_ORDER` column order, `min_value` / `max_value` have no defined meaning (parquet.thrift).
        if (!file_metadata().__isset.column_orders || column_info.column_idx >= file_metadata().column_orders.size()
            || !file_metadata().column_orders[column_info.column_idx].__isset.TYPE_ORDER)
            return std::nullopt;

        /// Physical `BOOLEAN` statistics can hold integers above 1, like those of `Bool`.
        if (!FormatFilterInfo::canTakeMinMaxFromStatistics(sample_block->getByPosition(i).type)
            || column_info.decoder.physical_type == parq::Type::BOOLEAN)
            return std::nullopt;

        columns_info[i] = &column_info;
    }

    VectorWithMemoryTracking<Field> mins(num_columns);
    VectorWithMemoryTracking<Field> maxs(num_columns);
    bool has_rows = false;
    for (size_t row_group_idx = 0; row_group_idx < file_metadata().row_groups.size(); ++row_group_idx)
    {
        const auto & meta = file_metadata().row_groups[row_group_idx];
        if (meta.num_rows < 0 || numColumnChunks(row_group_idx) != total_primitive_columns_in_file)
            return std::nullopt;
        if (meta.num_rows == 0 || (row_groups_to_read.has_value() && !row_groups_to_read->contains(row_group_idx)))
            continue;
        has_rows = true;

        for (size_t i = 0; i < num_columns; ++i)
        {
            const PrimitiveColumnInfo & column_info = *columns_info[i];
            const auto & column_meta = getColumnChunk(row_group_idx, column_info.column_idx).meta_data;
            if (!column_meta.__isset.statistics)
                return std::nullopt;
            const auto & statistics = column_meta.statistics;
            const IDataType & output_type = *sample_block->getByPosition(i).type;

            /// Statistics describe non-null values only, but a null read into a non-`Nullable` column becomes a value.
            if (column_info.levels.back().def > 0)
            {
                if (!statistics.__isset.null_count || statistics.null_count < 0 || statistics.null_count > meta.num_rows)
                    return std::nullopt;
                if (statistics.null_count > 0 && !output_type.isNullable())
                    return std::nullopt;
                if (statistics.null_count == meta.num_rows)
                    continue;
            }

            if (!statistics.__isset.min_value || !statistics.__isset.max_value)
                return std::nullopt;

            /// Bounds may be inexact: fixed-width integers are exact unless flagged otherwise, binary values only if flagged exact.
            switch (column_info.decoder.physical_type)
            {
                case parq::Type::INT32:
                case parq::Type::INT64:
                    if ((statistics.__isset.is_min_value_exact && !statistics.is_min_value_exact)
                        || (statistics.__isset.is_max_value_exact && !statistics.is_max_value_exact))
                        return std::nullopt;
                    break;
                case parq::Type::BYTE_ARRAY:
                case parq::Type::FIXED_LEN_BYTE_ARRAY:
                    if (!statistics.__isset.is_min_value_exact || !statistics.is_min_value_exact
                        || !statistics.__isset.is_max_value_exact || !statistics.is_max_value_exact)
                        return std::nullopt;
                    break;
                default:
                    return std::nullopt;
            }

            try
            {
                /// Both bounds must be exactly representable in the output type, so the conversion moves no value across them.
                auto range = decodeExactStatisticsRange(column_info, statistics.min_value, statistics.max_value, output_type);
                if (!range)
                    return std::nullopt;
                if (accurateLess(range->right, range->left))
                    return std::nullopt;

                if (mins[i].isNull() || accurateLess(range->left, mins[i]))
                    mins[i] = std::move(range->left);
                if (maxs[i].isNull() || accurateLess(maxs[i], range->right))
                    maxs[i] = std::move(range->right);
            }
            catch (Exception & e)
            {
                e.addMessage("in column chunk statistics for column '{}'; use optimize_min_max_from_files=0 to ignore", column_info.name);
                throw;
            }
        }
    }

    MutableColumns columns = sample_block->cloneEmptyColumns();
    if (!has_rows)
        return Chunk(std::move(columns), 0);

    /// A column without a single non-null value is `Nullable` (checked above): NULL in both rows.
    for (size_t i = 0; i < num_columns; ++i)
    {
        columns[i]->insert(mins[i]);
        columns[i]->insert(maxs[i]);
    }
    return Chunk(std::move(columns), 2);
}

void Reader::updateTopKBestValue(RowGroup & row_group, const IColumn & column) const
{
    if (column.empty() || row_group.top_k_best_value_is_final)
        return;

    /// The same comparison the sorting transforms use, so "best" means "sorts first".
    const auto & tracker = *format_filter_info->top_k_filter->threshold_tracker;
    const size_t best_row = tracker.findBestRow(column);
    if (row_group.top_k_best_value && tracker.compareRows(column, best_row, *row_group.top_k_best_value, 0) >= 0)
        return;
    row_group.top_k_best_value = column.cut(best_row, 1);

    /// The statistics bound every row of the row group, so a best value equal to the bound cannot be improved.
    if (row_group.top_k_sort_column_range)
    {
        const Range & range = *row_group.top_k_sort_column_range;
        row_group.top_k_best_value_is_final
            = (*row_group.top_k_best_value)[0] == (tracker.getDirection() == 1 ? range.left : range.right);
    }
}

bool Reader::spatialBboxStatsHaveNoNulls(size_t row_group_idx, size_t spatial_key_condition_idx) const
{
    for (size_t bbox_pc_idx : spatial_key_condition_bbox_col_indices.at(spatial_key_condition_idx))
    {
        if (bbox_pc_idx == SIZE_MAX)
            return false;
        const auto & stats = getColumnChunk(row_group_idx, primitive_columns[bbox_pc_idx].column_idx).meta_data.statistics;
        if (!stats.__isset.null_count || stats.null_count != 0)
            return false;
    }
    return true;
}

static size_t heapBytesOfField(const Field & field)
{
    return field.getType() == Field::Types::String ? field.safeGet<String>().size() : 0;
}

/// A `FIXED_LEN_BYTE_ARRAY` read as `String`: its statistics keep the trailing zero bytes the cast strips.
static bool statisticsKeepStrippedZeroBytes(const Reader::PrimitiveColumnInfo & column, const DataTypePtr & output_type)
{
    return isFixedString(column.decoded_type) && isString(removeNullable(removeLowCardinality(output_type)));
}

void Reader::prepareFilterPassCondition()
{
    if (!options.format.parquet.skip_prewhere_for_matching_row_groups || !options.format.parquet.filter_push_down)
        return;

    /// Do not skip a row policy on the statistics of the file. Wrong statistics would show the rows that
    /// the policy hides. For the same reason the storages do not count rows from the metadata under a row
    /// policy, see `need_only_count` in `StorageFile::read`.
    if (format_filter_info->row_level_filter)
        return;

    if (!std::ranges::all_of(sample_block_to_output_columns_idx, [](const auto & idx) { return idx.has_value(); }))
        return;

    /// All the files of the query share the condition. Only the checks of the columns of this file are done here.
    auto condition = format_filter_info->getPrewherePassCondition(*sample_block);
    if (!condition)
        return;

    for (size_t idx_in_output_block : condition->getUsedColumns())
    {
        const OutputColumnInfo & output_info = output_columns[*sample_block_to_output_columns_idx.at(idx_in_output_block)];
        if (!output_info.is_primitive || output_info.is_missing_column || output_info.primitive_start == output_info.primitive_end)
            return;

        /// The statistics have to bound the values as the filter sees them. They do not in the cases below,
        /// see also `getTopKSortColumnRange`. A `nan` is absent from min/max, and `UUID` is ordered differently in Parquet.
        const PrimitiveColumnInfo & column_info = primitive_columns[output_info.primitive_start];
        const DataTypePtr & type = extended_sample_block_data_types.at(idx_in_output_block);
        if (!column_info.decoder.allow_stats || !column_info.used_by_key_condition
            || statisticsKeepStrippedZeroBytes(column_info, output_info.output_type)
            || hasTypeThatCanContainFloat(column_info.decoded_type) || hasTypeThatCanContainFloat(type)
            || WhichDataType(removeNullable(removeLowCardinality(type))).isUUID())
            return;
    }

    filter_pass_condition = std::move(condition);
}

bool Reader::filterPassesAllRows(const Hyperrectangle & hyperrectangle) const
{
    if (!filter_pass_condition)
        return false;

    /// `getHyperrectangleForRowGroup` leaves a bound infinite when the statistics do not give it,
    /// and moves the left bound to the negative infinity when the chunk can have a NULL that is not
    /// read as the default value. A NULL passes neither a comparison nor its negation, and
    /// `KeyCondition` does not take that infinity for a NULL. With both bounds finite, the range
    /// holds every value of the chunk as the filter sees it.
    for (size_t idx_in_output_block : filter_pass_condition->getUsedColumns())
    {
        const Range & range = hyperrectangle[idx_in_output_block];
        if (range.left.isNull() || range.right.isNull())
            return false;
    }

    return !filter_pass_condition->checkInHyperrectangle(hyperrectangle, extended_sample_block_data_types).can_be_false;
}

void Reader::prefilterAndInitRowGroups(const RowGroupSelection & row_group_selection, bool only_by_statistics)
{
    extended_sample_block = *sample_block;
    for (const auto & col : format_filter_info->additional_columns)
        extended_sample_block.insert(col);

    /// Parse GeoParquet metadata once. Used by both Phase A (covering.bbox column injection)
    /// and SchemaConverter (geo type resolution). Parsing here avoids a redundant second parse
    /// in the SchemaConverter constructor when both allow_geoparquet_parser and
    /// spatial_filter_push_down are on.
    ///
    /// std::optional distinguishes three states for SchemaConverter:
    ///   nullopt      — not parsed here; SchemaConverter parses if its own setting allows
    ///   Some(empty)  — parsed (or failed); SchemaConverter must not re-parse (avoids rethrow
    ///                  on malformed metadata when the try/catch above already issued a warning)
    ///   Some(map)    — parsed successfully with geo columns; use directly
    std::optional<UnorderedMapWithMemoryTracking<String, DB::GeoColumnMetadata>> geo_meta;
    if (options.format.parquet.allow_geoparquet_parser
        || options.format.parquet.spatial_filter_push_down)
    {
        geo_meta.emplace(); // Mark as "parsed" upfront; filled in on success, left empty on failure.
        for (const auto & kv : file_metadata().key_value_metadata)
        {
            if (kv.key != "geo")
                continue;
            try
            {
                *geo_meta = DB::parseGeoMetadataEncoding(&kv.value);
            }
            catch (...)
            {
                /// Only malformed metadata disables pruning; running out of memory is not a property of the file.
                if (options.format.parquet.allow_geoparquet_parser || getCurrentExceptionCode() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                    throw;
                LOG_WARNING(getLogger("ParquetReader"), "Failed to parse GeoParquet metadata, spatial pruning and geo type resolution disabled: {}", getCurrentExceptionMessage(false));
            }
            break;
        }
    }

    /// `geo_meta` is keyed by raw parquet column names (the "geo" metadata is part of the file
    /// itself), but `SpatialFilter::geometry_column_name` lives in a different naming domain when
    /// `format_filter_info->column_mapper` has been swapped for a per-file mapper (data lake schema
    /// evolution, e.g. after an Iceberg `RENAME COLUMN`): it is the ClickHouse name as of the
    /// CURRENT/query-side schema, not the raw name the file's OWN schema used.
    ///
    /// Join `current_schema_column_mapper` (query-side ClickHouse name -> field_id) with the
    /// per-file `column_mapper` (field_id -> the name this file's OWN schema used) via
    /// `ColumnMapper::makeMapping`, which handles arbitrary (including nested) column paths and,
    /// crucially, never touches the Parquet footer's own `field_id` metadata - it works purely from
    /// Iceberg schema metadata, which our writer always has even though it currently omits
    /// per-column `field_id` from the footer.
    ///
    /// Note this is a one-way translation (query-side -> raw). `covering.bbox` sub-column paths
    /// from `geo_meta` are already raw parquet-side names and need no translation: `SchemaConverter`
    /// resolves `primitive_columns[i].name` via the same per-file `column_mapper`
    /// (`useColumnMapperIfNeeded`), which returns each field's name as of the file's OWN schema -
    /// i.e. the very same raw name `geo_meta` already carries. Translating them to the query-side
    /// name (as an earlier version of this code did) breaks the match against
    /// `primitive_columns[i].name` for any bbox sub-column that was itself renamed.
    std::optional<ColumnNameMap> clickhouse_to_parquet_name;
    /// `geo_meta` and `rowGroupFailsSpatialFilters` (via `primitive_columns[i].name`) use raw names;
    /// untranslated, a renamed geometry column silently loses spatial pruning.
    auto to_raw_geometry_name = [&](const String & ch_name) -> String
    {
        if (!clickhouse_to_parquet_name)
        {
            clickhouse_to_parquet_name.emplace();
            const auto * query_side_column_mapper = format_filter_info->current_schema_column_mapper
                ? format_filter_info->current_schema_column_mapper.get()
                : format_filter_info->column_mapper.get();
            if (query_side_column_mapper && format_filter_info->column_mapper)
                *clickhouse_to_parquet_name
                    = query_side_column_mapper->makeMapping(format_filter_info->column_mapper->getFieldIdToClickHouseName()).first;
        }
        if (auto it = clickhouse_to_parquet_name->find(ch_name); it != clickhouse_to_parquet_name->end())
            return it->second;
        return ch_name;
    };

    /// Pass pre-parsed geo_meta to SchemaConverter only when allow_geoparquet_parser is set,
    /// so that spatial_filter_push_down alone does not change column types to Geometry.
    /// geo_meta is not moved so Phase B can still look up covering_bbox entries directly.
    /// Pass std::nullopt when allow_geoparquet_parser is disabled so SchemaConverter skips
    /// geo type resolution entirely (it will not re-parse).
    SchemaConverter schemer(
        *file_footer,
        options,
        &extended_sample_block,
        options.format.parquet.allow_geoparquet_parser ? geo_meta : std::nullopt);
    schemer.column_mapper = format_filter_info->column_mapper.get();
    schemer.assignFieldIdsFromNameMapping();

    /// The `geo` metadata names columns of the file, so its covering applies only if the reader reads them under these names.
    auto is_read_under_file_name = [&](const String & path)
    {
        if (!schemer.column_mapper)
            return true;
        const std::optional<size_t> idx = findSchemaElement(file_metadata(), path);
        if (!idx)
            return false;
        const std::optional<Int64> field_id = schemer.getFieldId(file_metadata().schema.at(*idx));
        if (!field_id)
            return schemer.name_mapped_field_ids.empty();
        const auto & names = schemer.column_mapper->getFieldIdToClickHouseName();
        auto name = names.find(*field_id);
        return name != names.end() && name->second == path;
    };

    /// The filter geometry column's `covering.bbox` columns, as raw names (see above).
    auto covering_bbox_columns = [&](const SpatialFilter & sf) -> std::optional<std::array<String, 4>>
    {
        auto geo_it = geo_meta->find(to_raw_geometry_name(sf.geometry_column_name));
        if (geo_it == geo_meta->end() || !geo_it->second.covering_bbox.has_value())
            return std::nullopt;
        const auto & bbox_cov = *geo_it->second.covering_bbox;
        std::array<String, 4> columns{
            bbox_cov.xmin_column, bbox_cov.ymin_column,
            bbox_cov.xmax_column, bbox_cov.ymax_column};
        if (!is_read_under_file_name(geo_it->first) || !std::ranges::all_of(columns, is_read_under_file_name))
            return std::nullopt;
        return columns;
    };

    /// Phase A: inject covering.bbox sub-columns into extended_sample_block BEFORE
    /// SchemaConverter runs, so the bbox primitives get proper idx_in_output_block and stats support.
    VectorWithMemoryTracking<SpatialFilter> all_spatial_filters;
    VectorWithMemoryTracking<SpatialFilter> geostats_spatial_filters;
    /// Tracks bbox column names that Phase A actually injected (not already present in
    /// extended_sample_block). Used in Phase B to suppress data decoding for those columns:
    /// they exist only for row-group statistics, not for query output or filter evaluation.
    UnorderedSetWithMemoryTracking<String> injected_bbox_columns;
    if (options.format.parquet.spatial_filter_push_down && format_filter_info->filter_actions_dag)
    {
        all_spatial_filters = extractSpatialFilters(*format_filter_info->filter_actions_dag, extended_sample_block);

        auto float64 = make_intrusive<DataTypeFloat64>();
        for (const auto & sf : all_spatial_filters)
        {
            auto bbox_cols = covering_bbox_columns(sf);
            /// Skip injection if any bbox column is absent from the actual file schema (stale or
            /// malformed GeoParquet metadata). Checked against raw parquet-side paths. Falls back to
            /// geostats pruning; avoids THERE_IS_NO_COLUMN when
            /// input_format_parquet_allow_missing_columns = 0 with stale metadata.
            /// Skip injection if parent struct column (e.g. "location_bbox") is already in block.
            const bool inject = bbox_cols
                && std::ranges::all_of(*bbox_cols, [&](const String & col) { return schemaHasLeaf(file_metadata(), col); })
                && std::ranges::none_of(*bbox_cols, [&](const String & col)
                {
                    auto dot = col.find('.');
                    return dot != String::npos && extended_sample_block.has(col.substr(0, dot));
                });
            if (!inject)
            {
                SpatialFilter raw_sf = sf;
                raw_sf.geometry_column_name = to_raw_geometry_name(sf.geometry_column_name);
                geostats_spatial_filters.push_back(std::move(raw_sf));
                continue;
            }

            for (const String & col : *bbox_cols)
                if (!extended_sample_block.has(col))
                {
                    extended_sample_block.insert({float64->createColumn(), float64, col});
                    injected_bbox_columns.insert(col);
                }
        }
    }

    extended_sample_block_data_types = extended_sample_block.getDataTypes();
    const auto & row_level_filter = format_filter_info->row_level_filter;
    const auto & prewhere_info = format_filter_info->prewhere_info;

    auto add_prewhere_outputs = [&](const ActionsDAG & actions)
    {
        for (const auto * node : actions.getOutputs())
            if (node->type != ActionsDAG::ActionType::INPUT && sample_block->has(node->result_name))
                schemer.external_columns.push_back(node->result_name);
    };
    if (row_level_filter)
        add_prewhere_outputs(row_level_filter->actions);
    if (prewhere_info)
        add_prewhere_outputs(prewhere_info->prewhere_actions);
    schemer.prepareForReading();
    primitive_columns = std::move(schemer.primitive_columns);
    for (PrimitiveColumnInfo & column_info : primitive_columns)
    {
        column_info.only_for_prewhere = column_info.idx_in_output_block >= sample_block->columns();

        /// The statistics of a column with an unknown or missing column order must be ignored (parquet.thrift). Unlike in
        /// `readMinMaxFromStatistics`, a file without `column_orders` keeps them: older writers do not write it.
        if (file_metadata().__isset.column_orders
            && (column_info.column_idx >= file_metadata().column_orders.size()
                || !file_metadata().column_orders[column_info.column_idx].__isset.TYPE_ORDER))
            column_info.decoder.allow_stats = false;
    }
    total_primitive_columns_in_file = schemer.primitive_column_idx;
    output_columns = std::move(schemer.output_columns);
    /// The conversion may widen the column a lot, e.g. one-byte strings read as `FixedString(256)`.
    for (OutputColumnInfo & info : output_columns)
    {
        if (info.is_missing_column)
        {
            /// The value that `formOutputColumn` fills the column with. The default of a data lake field (e.g. the
            /// `initial-default` of Iceberg) may be much larger than the default value of the type: a long string, or
            /// a non-empty array.
            const std::optional<size_t> value_bytes = defaultValueByteSize(
                *info.output_type, info.missing_column_default ? &*info.missing_column_default : nullptr);
            info.missing_bytes_per_value = static_cast<double>(value_bytes.value_or(0) + sumEnumBytesPerValue(*info.output_type));
            /// E.g. `toJSONString` of a default `JSON` repeats the names of its typed paths in every row.
            info.missing_size_unknown = !value_bytes.has_value();
        }
        /// The names of the values of an `Enum`, which a query may take for each value, e.g. by `toString`. They are
        /// charged to every primitive column under the type with an `Enum`, which is an upper bound.
        if (const size_t enum_bytes_per_value = maxEnumBytesPerValue(*info.output_type))
            for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                primitive_columns.at(i).enum_bytes_per_value
                    = std::max(primitive_columns.at(i).enum_bytes_per_value, static_cast<double>(enum_bytes_per_value));
        /// A variant read as `Variant` (see `decodeVariantColumn`) takes as much as its requested members, which may be
        /// much wider than the binary value they are converted from, e.g. a `FixedString(256)` for a string of one byte.
        /// The widest fixed-size member is counted for every value, with a discriminator and an offset of
        /// `ColumnVariant`: otherwise the read scheduler takes the blocks for small and decodes all of them ahead of
        /// a slow consumer. The variable-size members are not counted: it would not be known what to count.
        if (!info.is_missing_column && info.primitive_start != info.primitive_end)
        {
            if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(removeNullable(info.input_type).get()))
            {
                size_t max_member_bytes = 0;
                for (const DataTypePtr & member : variant_type->getVariants())
                    if (member->haveMaximumSizeOfValue())
                        max_member_bytes = std::max(max_member_bytes, member->getMaximumSizeOfValueInMemory());
                primitive_columns.at(info.primitive_start).cast_bytes_per_value
                    += static_cast<double>(max_member_bytes + sizeof(ColumnVariant::Discriminator) + sizeof(ColumnVariant::Offset));
            }
        }
        if (!info.needs_cast || info.is_missing_column || info.primitive_start == info.primitive_end)
            continue;
        const DataTypePtr output_type = removeNullable(info.output_type);
        if (output_type->haveMaximumSizeOfValue())
            primitive_columns.at(info.primitive_start).cast_bytes_per_value
                += static_cast<double>(output_type->getMaximumSizeOfValueInMemory() + 1);
    }
    parseColumnChunks();
    const auto row_groups_to_read = selectRowGroups(row_group_selection);

    /// Precalculate some column index mappings.

    sample_block_to_output_columns_idx.resize(extended_sample_block.columns());
    for (size_t i = 0; i < output_columns.size(); ++i)
    {
        const auto & idx = output_columns[i].idx_in_output_block;
        if (idx.has_value())
        {
            chassert(!sample_block_to_output_columns_idx.at(*idx).has_value());
            sample_block_to_output_columns_idx.at(*idx) = i;
        }
    }

    if (format_filter_info->min_max_from_statistics)
    {
        min_max_chunk = readMinMaxFromStatistics(row_groups_to_read);
        if (min_max_chunk.has_value())
            return;
    }

    if (format_filter_info->key_condition)
    {
        for (size_t idx_in_output_block : format_filter_info->key_condition->getUsedColumns())
        {
            const auto & output_idx = sample_block_to_output_columns_idx.at(idx_in_output_block);
            /// No file-readable column for this key-condition column: it has no column-chunk
            /// stats, so it cannot prune. Skip it (its range stays the whole universe).
            if (!output_idx.has_value())
                continue;
            const OutputColumnInfo & output_info = output_columns[output_idx.value()];

            if (output_info.is_primitive)
                primitive_columns[output_info.primitive_start].used_by_key_condition = true;
        }
    }

    if (format_filter_info->join_runtime_filter_predicate && options.format.parquet.filter_push_down)
    {
        auto condition = format_filter_info->tryGetJoinRuntimeFilterKeyCondition(*sample_block);
        if (condition && *condition && !(*condition)->alwaysUnknownOrTrue())
        {
            VectorWithMemoryTracking<size_t> used_primitives;
            bool statistics_usable = true;
            for (size_t idx_in_output_block : (*condition)->getUsedColumns())
            {
                const auto & output_idx = sample_block_to_output_columns_idx.at(idx_in_output_block);
                if (!output_idx.has_value())
                    continue;
                const OutputColumnInfo & output_info = output_columns[output_idx.value()];
                if (!output_info.is_primitive)
                    continue;
                if (statisticsKeepStrippedZeroBytes(primitive_columns[output_info.primitive_start], output_info.output_type))
                    statistics_usable = false;
                used_primitives.push_back(output_info.primitive_start);
            }
            if (statistics_usable)
            {
                join_runtime_filter_key_condition = *condition;
                for (size_t primitive_idx : used_primitives)
                    primitive_columns[primitive_idx].used_by_join_runtime_filter = true;
            }
        }
    }

    const auto & rows_to_read = format_filter_info->rows_to_read;
    if (rows_to_read && !std::is_sorted(rows_to_read->begin(), rows_to_read->end()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Rows to read are not sorted");

    /// Phase B: build spatial KeyConditions now that SchemaConverter has set idx_in_output_block
    /// for the injected bbox columns. Also mark those primitives as used_by_key_condition so
    /// getHyperrectangleForRowGroup() reads their min/max stats.
    if (options.format.parquet.spatial_filter_push_down && !all_spatial_filters.empty())
    {
        if (auto ctx = format_filter_info->context.lock())
        {
            for (const auto & sf : all_spatial_filters)
            {
                /// Raw parquet-side bbox paths - matches Phase A, and what extended_sample_block /
                /// primitive_columns[i].name actually use (see comment above on the per-file
                /// column_mapper).
                auto bbox_cols = covering_bbox_columns(sf);
                if (!bbox_cols)
                    continue; // already in geostats_spatial_filters

                auto sc = buildBboxKeyCondition(sf,
                    (*bbox_cols)[0], (*bbox_cols)[1],
                    (*bbox_cols)[2], (*bbox_cols)[3],
                    ctx, extended_sample_block);
                if (!sc)
                    continue;
                spatial_key_conditions.push_back(sc);

                /// Mark bbox primitives so getHyperrectangleForRowGroup reads their stats.
                /// Also record their primitive_columns indices for null_count checks at
                /// row-group pruning time (NULL bbox = unknown extent, must not prune).
                std::array<size_t, 4> bbox_pc_indices = {SIZE_MAX, SIZE_MAX, SIZE_MAX, SIZE_MAX};
                for (size_t bi = 0; bi < 4; ++bi)
                    for (size_t ci = 0; ci < primitive_columns.size(); ++ci)
                    {
                        PrimitiveColumnInfo & pc = primitive_columns[ci];
                        if (pc.name != (*bbox_cols)[bi])
                            continue;
                        if (bbox_pc_indices[bi] == SIZE_MAX)
                            bbox_pc_indices[bi] = ci;
                        pc.used_by_key_condition = true;
                        pc.is_spatial_bbox_column = true;
                        /// Phase A's injected columns are statistics-only: SIZE_MAX is a step
                        /// index ReadManager never matches, so their data is never decoded.
                        if (injected_bbox_columns.contains(pc.name))
                            pc.first_step_to_calculate = SIZE_MAX;
                    }
                spatial_key_condition_bbox_col_indices.push_back(bbox_pc_indices);
            }
        }
        else
        {
            /// Context expired: covering.bbox pruning is unavailable (buildBboxKeyCondition needs
            /// it), so everything falls back to the geospatial_statistics.bbox path and needs the
            /// same query-side -> raw-name translation as above.
            for (auto & sf : all_spatial_filters)
                sf.geometry_column_name = to_raw_geometry_name(sf.geometry_column_name);
            geostats_spatial_filters = std::move(all_spatial_filters);
        }
    }

    /// TopN dynamic filtering: decide whether this file may apply the threshold at all, and locate
    /// the sort column among the primitive columns for skipping row groups by its min/max
    /// statistics against the running threshold (see topKShouldSkipRowGroup).
    if (format_filter_info->top_k_filter)
    {
        auto pos = extended_sample_block.findPositionByName(format_filter_info->top_k_filter->column_name);
        if (pos.has_value())
        {
            const auto & output_idx = sample_block_to_output_columns_idx.at(*pos);
            if (output_idx.has_value())
            {
                const OutputColumnInfo & output_info = output_columns[output_idx.value()];

                /// A column this file does not store is filled with type defaults here, while the
                /// threshold above is produced from whatever the pipeline puts in its place (e.g.
                /// `AddingDefaultsTransform` evaluating the column's `DEFAULT` expression).
                /// Comparing the placeholders against that threshold could drop rows of the
                /// top-K. The reading step already refuses to arm the filter for a column with a
                /// default expression, but "physically read" is only known here, per file.
                top_k_column_is_read = !output_info.is_missing_column;

                /// The row-group statistics shortcut is unsound for a collated `ORDER BY`: Parquet
                /// string `min_value` / `max_value` are bytewise extrema, not extrema in the
                /// query's collation order, so a row group could be skipped while still holding
                /// values that sort before the threshold under the collator. The per-row
                /// `__topKFilter` (which does compare with the collator) stays.
                if (top_k_column_is_read
                    && !format_filter_info->top_k_filter->threshold_tracker->getCollator()
                    && output_info.is_primitive
                    && primitive_columns[output_info.primitive_start].decoder.allow_stats
                    && !statisticsKeepStrippedZeroBytes(primitive_columns[output_info.primitive_start], output_info.output_type))
                    top_k_primitive_idx = output_info.primitive_start;

                if (top_k_column_is_read && format_filter_info->top_k_filter->track_row_group_best_values)
                    top_k_best_value_column_pos = sample_block->findPositionByName(format_filter_info->top_k_filter->column_name);

                /// The dictionary values are compared bytewise, so the column must be read as `String` without conversion.
                if (top_k_primitive_idx.has_value())
                {
                    const PrimitiveColumnInfo & pc = primitive_columns[*top_k_primitive_idx];
                    if (isString(pc.decoded_type) && isString(removeNullable(removeLowCardinality(output_info.output_type)))
                        && pc.max_array_def == 0 && pc.decoder.string_converter && pc.decoder.string_converter->isTrivial()
                        /// Elsewhere the dictionary page is read with the data pages, held from the bound until the row group is read.
                        && (prefetcher.isLocalFile() || prefetcher.isEntireFileInMemory()))
                    {
                        const String & column_name = format_filter_info->top_k_filter->column_name;
                        const auto & prewhere = format_filter_info->prewhere_info;
                        /// The filter pushed down to the source is applied to every row it returns, like PREWHERE.
                        const auto & filter_dag = format_filter_info->filter_actions_dag;
                        top_k_dictionary_bound = (prewhere && prewhere->need_filter
                                && filterRejectsEmptyString(prewhere->prewhere_actions, prewhere->prewhere_column_name, column_name))
                            || (filter_dag && filterRejectsEmptyString(*filter_dag, column_name));
                    }
                }

                /// Page bounds do not enclose the rows in the sort order for `String` (truncated), floats (`nan`) and `UUID` (bytewise).
                if (top_k_primitive_idx.has_value() && options.format.parquet.page_filter_push_down
                    && format_filter_info->top_k_filter->filter_rows)
                {
                    const DataTypePtr & type
                        = extended_sample_block_data_types.at(primitive_columns[*top_k_primitive_idx].idx_in_output_block);
                    const WhichDataType which(removeNullable(removeLowCardinality(type)));
                    top_k_page_skip = !hasTypeThatCanContainFloat(type) && !which.isUUID() && !which.isStringOrFixedString();
                }
            }
        }
    }

    prepareFilterPassCondition();

    /// Populate row_groups. Skip row groups based on column chunk min/max statistics.
    struct RowGroupCandidate
    {
        const parq::RowGroup * meta = nullptr;
        size_t row_group_idx = 0;
        size_t start_global_row_idx = 0;
        std::pair<size_t, size_t> requested_rows_slice {0, 0};
        Hyperrectangle hyperrectangle;
        VectorWithMemoryTracking<UInt8> bounds_may_hide_nan;
        std::optional<Range> top_k_sort_column_range;
    };
    VectorWithMemoryTracking<RowGroupCandidate> candidates;
    bool some_top_k_range_to_read = false;
    size_t total_rows = 0;
    key_condition_column_ranges.clear();
    key_condition_column_ranges_complete = false;
    const bool record_key_condition_ranges = !collect_key_condition_column_ranges.empty()
        && options.format.parquet.filter_push_down && format_filter_info->key_condition && spatial_key_conditions.empty()
        && !rows_to_read;
    if (record_key_condition_ranges)
        for (size_t idx : collect_key_condition_column_ranges)
            if (idx < extended_sample_block.columns())
                key_condition_column_ranges.push_back({.idx = idx, .ranges = {}, .bytes = 0});
    size_t key_condition_column_ranges_bytes = 0;
    const size_t num_row_groups = file_metadata().row_groups.size();
    /// Recording the key condition ranges needs all row groups.
    const VectorWithMemoryTracking<size_t> * first_rows
        = row_groups_to_read.has_value() && !record_key_condition_ranges ? getFirstRows() : nullptr;
    VectorWithMemoryTracking<size_t> selected_row_groups;
    if (first_rows)
    {
        selected_row_groups.reserve(row_groups_to_read->size());
        for (UInt64 row_group_idx : *row_groups_to_read)
            if (row_group_idx < num_row_groups)
                selected_row_groups.push_back(row_group_idx);
        std::sort(selected_row_groups.begin(), selected_row_groups.end());
    }
    const size_t num_row_groups_to_visit = first_rows ? selected_row_groups.size() : num_row_groups;
    for (size_t visit_idx = 0; visit_idx < num_row_groups_to_visit; ++visit_idx)
    {
        const size_t row_group_idx = first_rows ? selected_row_groups[visit_idx] : visit_idx;
        const auto * meta = &file_metadata().row_groups[row_group_idx];
        if (meta->num_rows < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Row group {} has negative row count: {}", row_group_idx, meta->num_rows);
        if (meta->num_rows == 0)
            continue; /// Empty row groups are valid in Parquet; skip them.
        if (numColumnChunks(row_group_idx) != total_primitive_columns_in_file)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Row group {} has unexpected number of columns: {} != {}", row_group_idx, numColumnChunks(row_group_idx), total_primitive_columns_in_file);

        if (first_rows)
            total_rows = (*first_rows)[row_group_idx + 1];
        else
            total_rows += size_t(meta->num_rows); // before potentially skipping the row group

        /// A row group of another bucket is read by another reader. Don't make it go through the stages
        /// of reading (e.g. reading the dictionary page for filtering), only to skip it at the end:
        /// when a file is split between many readers, that would cost more than the reading itself.
        /// When the ranges are recorded, it is skipped after recording them (see below).
        const bool is_read_by_other_reader = row_groups_to_read.has_value() && !row_groups_to_read->contains(row_group_idx);
        if (is_read_by_other_reader && !record_key_condition_ranges)
            continue;

        /// Lazy materialization: skip row groups that contain none of the requested rows.
        std::pair<size_t, size_t> requested_rows_slice {0, 0};
        if (rows_to_read)
        {
            size_t group_start_row = total_rows - size_t(meta->num_rows);
            const auto * begin_it = std::lower_bound(rows_to_read->begin(), rows_to_read->end(), group_start_row);
            const auto * end_it = std::lower_bound(begin_it, rows_to_read->end(), total_rows);
            if (begin_it == end_it)
                continue;
            requested_rows_slice = {size_t(begin_it - rows_to_read->begin()), size_t(end_it - rows_to_read->begin())};
        }

        Hyperrectangle hyperrectangle(extended_sample_block.columns(), Range::createWholeUniverse());
        VectorWithMemoryTracking<UInt8> bounds_may_hide_nan(extended_sample_block.columns(), 0);
        if ((options.format.parquet.filter_push_down && format_filter_info->key_condition)
            || !spatial_key_conditions.empty() || join_runtime_filter_key_condition)
        {
            /// When filter_push_down is disabled, only read bbox column stats to preserve the
            /// escape hatch for malformed non-spatial stats: spatial pruning builds its own
            /// hyperrectangle from the four bbox primitives only.
            bool only_spatial_bbox = !options.format.parquet.filter_push_down || !format_filter_info->key_condition;
            getHyperrectangleForRowGroup(row_group_idx, hyperrectangle, bounds_may_hide_nan, only_spatial_bbox);
        }
        /// `canSkipFile` matches ranges kept by different queries by position, which must be the same row group for every
        /// query: no `continue` that depends on the query may come before this push (hence no recording with `rows_to_read`).
        if (record_key_condition_ranges)
        {
            for (auto & column : key_condition_column_ranges)
            {
                /// The kept ranges cannot say that the bounds hide a NaN, so such a column is kept as unknown.
                const Range range = bounds_may_hide_nan[column.idx] ? Range::createWholeUniverse() : hyperrectangle[column.idx];
                const size_t range_bytes = sizeof(Range) + heapBytesOfField(range.left) + heapBytesOfField(range.right);
                column.ranges.push_back(range);
                column.bytes += range_bytes;
                key_condition_column_ranges_bytes += range_bytes;
            }
            while (key_condition_column_ranges_bytes > max_key_condition_column_ranges_bytes)
            {
                auto largest = std::ranges::max_element(key_condition_column_ranges, {}, &KeyConditionColumnRanges::bytes);
                key_condition_column_ranges_bytes -= largest->bytes;
                key_condition_column_ranges.erase(largest);
            }
        }

        if (is_read_by_other_reader)
            continue;

        if (options.format.parquet.filter_push_down && format_filter_info->key_condition)
        {
            if (!format_filter_info->key_condition->checkInHyperrectangle(
                    hyperrectangle, extended_sample_block_data_types, {}, nullptr, &bounds_may_hide_nan).can_be_true)
                continue;
        }

        if (join_runtime_filter_key_condition
            && !join_runtime_filter_key_condition->checkInHyperrectangle(
                hyperrectangle, extended_sample_block_data_types, {}, nullptr, &bounds_may_hide_nan).can_be_true)
        {
            ++row_groups_pruned_by_join_runtime_filter;
            continue;
        }

        /// Check spatial KeyConditions (covering.bbox column stats via hyperrectangle).
        /// All spatial conditions here come from AND-conjunctive extraction, so if ANY
        /// single condition cannot be satisfied in this row group, the full conjunction
        /// cannot be true — prune the row group.
        /// A spatial condition is skipped when any of its four bbox columns has non-zero or
        /// unknown null_count: NULL bbox means unknown spatial extent and must not be pruned.
        if (!spatial_key_conditions.empty())
        {
            bool prune_by_spatial = false;
            for (size_t sci = 0; sci < spatial_key_conditions.size(); ++sci)
            {
                if (!spatialBboxStatsHaveNoNulls(row_group_idx, sci))
                    continue;
                if (!spatial_key_conditions[sci]->checkInHyperrectangle(
                        hyperrectangle, extended_sample_block_data_types, {}, nullptr, &bounds_may_hide_nan).can_be_true)
                {
                    prune_by_spatial = true;
                    break;
                }
            }
            if (prune_by_spatial)
                continue;
        }

        /// Fallback: geospatial_statistics on the geometry column itself.
        if (!geostats_spatial_filters.empty()
            && rowGroupFailsSpatialFilters(*this, row_group_idx, geostats_spatial_filters))
            continue;

        candidates.push_back(RowGroupCandidate{
            .meta = meta,
            .row_group_idx = row_group_idx,
            .start_global_row_idx = total_rows - size_t(meta->num_rows),
            .requested_rows_slice = requested_rows_slice,
            .hyperrectangle = std::move(hyperrectangle),
            .bounds_may_hide_nan = std::move(bounds_may_hide_nan),
            .top_k_sort_column_range = getTopKSortColumnRange(row_group_idx)});
        if (candidates.back().top_k_sort_column_range.has_value()
            && (!row_groups_to_read.has_value() || row_groups_to_read->contains(row_group_idx)))
            some_top_k_range_to_read = true;
    }

    if (first_rows)
        total_rows = (*first_rows)[num_row_groups];
    key_condition_column_ranges_complete = record_key_condition_ranges;
    if (!only_by_statistics)
        ProfileEvents::increment(ProfileEvents::ParquetRuntimeFilterPrunedRowGroups, row_groups_pruned_by_join_runtime_filter);

    /// TopN dynamic filtering: read first the row groups whose sort column statistics are best for the
    /// threshold, so that it tightens early. Any order is correct when the output order is free.
    if (format_filter_info->top_k_filter && top_k_primitive_idx.has_value() && !rows_to_read
        && !options.format.parquet.preserve_order && candidates.size() > 1 && some_top_k_range_to_read)
    {
        const bool ascending = format_filter_info->top_k_filter->threshold_tracker->getDirection() == 1;

        /// Statistics only: row groups that share the bound on the threshold side gain nothing from reordering.
        bool can_skip = format_filter_info->top_k_filter->filter_rows;
        const auto & first_range = candidates.front().top_k_sort_column_range;
        for (size_t i = 1; !can_skip && i < candidates.size(); ++i)
        {
            const auto & range = candidates[i].top_k_sort_column_range;
            if (!first_range.has_value() || !range.has_value())
            {
                can_skip = true;
                break;
            }
            const Field & a = ascending ? first_range->left : first_range->right;
            const Field & b = ascending ? range->left : range->right;
            can_skip = accurateLess(a, b) || accurateLess(b, a);
        }

        /// The dictionary bound needs the threshold set when the row group starts, so the row groups are started gradually.
        for (size_t i = 0; !can_skip && i < candidates.size(); ++i)
            can_skip = topKRowGroupMayBeBoundedByDictionary(candidates[i].row_group_idx, candidates[i].top_k_sort_column_range);

        if (can_skip)
        {
            std::stable_sort(candidates.begin(), candidates.end(), [ascending](const RowGroupCandidate & a, const RowGroupCandidate & b)
            {
                const auto & a_range = a.top_k_sort_column_range;
                const auto & b_range = b.top_k_sort_column_range;
                if (!a_range.has_value() || !b_range.has_value())
                    return a_range.has_value() && !b_range.has_value();
                return ascending ? accurateLess(a_range->left, b_range->left) : accurateLess(b_range->right, a_range->right);
            });
            row_groups_ordered_by_top_k = true;
        }
    }

    for (RowGroupCandidate & candidate : candidates)
    {
        const auto * meta = candidate.meta;
        RowGroup & row_group = row_groups.emplace_back();
        row_group.meta = meta;
        row_group.need_to_process = !row_groups_to_read.has_value() || row_groups_to_read->contains(candidate.row_group_idx);
        row_group.requested_rows_slice = candidate.requested_rows_slice;
        row_group.row_group_idx = candidate.row_group_idx;
        row_group.start_global_row_idx = candidate.start_global_row_idx;
        row_group.columns.resize(primitive_columns.size());
        row_group.hyperrectangle = std::move(candidate.hyperrectangle);
        row_group.bounds_may_hide_nan = std::move(candidate.bounds_may_hide_nan);
        row_group.top_k_sort_column_range = std::move(candidate.top_k_sort_column_range);
        row_group.filter_passes_all_rows = filterPassesAllRows(row_group.hyperrectangle);
        if (row_group.filter_passes_all_rows && row_group.need_to_process)
            ProfileEvents::increment(ProfileEvents::ParquetRowGroupsFullyMatchingPrewhere);

        for (size_t column_idx = 0; column_idx < primitive_columns.size(); ++column_idx)
        {
            ColumnChunk & column = row_group.columns[column_idx];
            size_t parquet_column_idx = primitive_columns[column_idx].column_idx;
            column.meta = &getColumnChunk(candidate.row_group_idx, parquet_column_idx);

            /// Whether the innermost array element type is nullable.
            /// E.g. Nullable(String) or Array(Nullable(String)).
            /// Does not apply to nullable arrays, e.g. Nullable(Array(String)), because clickhouse
            /// doesn't support them; we convert null arrays to empty arrays, no null map.
            bool is_nullable = !primitive_columns[column_idx].levels.back().is_array;
            /// If column is declared as nullable, but statistics say there are no nulls, don't
            /// waste time converting definition levels into null map.
            bool null_count_is_known_to_be_zero =
                column.meta->meta_data.statistics.__isset.null_count &&
                column.meta->meta_data.statistics.null_count == 0;
            column.need_null_map = is_nullable && !null_count_is_known_to_be_zero;
        }
    }

    if (rows_to_read && !rows_to_read->empty() && rows_to_read->back() >= total_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Requested to read row {} of a parquet file that has only {} rows", rows_to_read->back(), total_rows);

    if (row_groups.empty())
    {
        approx_total_rows_to_read = 0;
        return; // all row groups were skipped
    }

    /// prepareBloomFilterCondition computes the query-constant hashes used by both the bloom filter
    /// and the dictionary filter, so run it if either is enabled.
    /// Not for a reader that only looks at the statistics: it reads neither of them. It still needs the
    /// conditions on the column index below, see `columnIndexCanPruneRows`.
    if (!only_by_statistics && (options.format.parquet.bloom_filter_push_down || options.dictionary_filter_limit_bytes != 0)
        && format_filter_info->key_condition)
        prepareBloomFilterCondition();

    /// `column_index_conditions` points into `conditions`, which must live as long as the reader.
    auto add_column_index_conditions = [&](const decltype(column_conditions) & conditions, bool from_join_runtime_filter)
    {
        for (const auto & [idx_in_output_block, key_condition] : conditions)
        {
            const auto & output_idx = sample_block_to_output_columns_idx.at(idx_in_output_block);
            /// No file-readable column for this key-condition column: it has no page-index
            /// stats, so it cannot prune. Skip it (page-level pruning is disabled for it).
            if (!output_idx.has_value())
                continue;
            const OutputColumnInfo & output_info = output_columns[output_idx.value()];

            if (!output_info.is_primitive || !primitive_columns[output_info.primitive_start].decoder.allow_stats)
                continue;
            primitive_columns[output_info.primitive_start].column_index_conditions.push_back(
                {.condition = key_condition.get(), .spatial_key_condition_idx = SIZE_MAX, .from_join_runtime_filter = from_join_runtime_filter});
        }
    };

    if (options.format.parquet.page_filter_push_down && format_filter_info->key_condition)
    {
        format_filter_info->key_condition->extractSingleColumnConditions(column_conditions, nullptr);
        add_column_index_conditions(column_conditions, /*from_join_runtime_filter=*/ false);
    }

    /// Page-level pruning for spatial bbox columns: extract per-column conditions from each
    /// spatial KeyCondition (covering.bbox) and wire them to the bbox primitive columns.
    /// Bbox columns are hidden auxiliaries — they have no output_columns entry, so we match
    /// primitive_columns directly by idx_in_output_block.
    if (options.format.parquet.page_filter_push_down && !spatial_key_conditions.empty())
    {
        for (size_t sci = 0; sci < spatial_key_conditions.size(); ++sci)
        {
            const size_t prev_size = spatial_column_conditions.size();
            spatial_key_conditions[sci]->extractSingleColumnConditions(spatial_column_conditions, nullptr);
            for (size_t i = prev_size; i < spatial_column_conditions.size(); ++i)
            {
                const auto & [idx_in_output_block, key_condition] = spatial_column_conditions[i];
                for (auto & pc : primitive_columns)
                {
                    if (pc.idx_in_output_block != idx_in_output_block)
                        continue;
                    if (!pc.decoder.allow_stats)
                        break;
                    /// Remember which spatial predicate this single-column condition came from:
                    /// it may only prune a page when all four of that predicate's bbox columns
                    /// are known to be null-free (see `applyColumnIndex`).
                    pc.column_index_conditions.push_back({key_condition.get(), sci});
                    break;
                }
            }
        }
    }

    /// Added last: `applyColumnIndex` counts a page as pruned by the runtime filter only if no other condition ruled it out.
    if (options.format.parquet.page_filter_push_down && join_runtime_filter_key_condition)
    {
        join_runtime_filter_key_condition->extractSingleColumnConditions(join_runtime_filter_column_conditions, nullptr);
        add_column_index_conditions(join_runtime_filter_column_conditions, /*from_join_runtime_filter=*/ true);
    }

    initApproxTotalRowsToRead();

    /// A reader that only looks at the statistics does not read the file, see `serveFromColumnsCacheOnly`.
    if (only_by_statistics)
        return;

    initColumnsCache();
    initializePrefetches();
    cached_column_chunks.clear();
    shared_column_chunks.reset();
}

void Reader::initApproxTotalRowsToRead()
{
    /// TopN, bloom filters, dictionaries and the column index skip row groups or pages later, while the file is read.
    if (format_filter_info->top_k_filter || bloom_filter_condition || join_runtime_filter_key_condition || columnIndexCanPruneRows())
        return;

    size_t rows = 0;
    for (const RowGroup & row_group : row_groups)
    {
        if (!row_group.need_to_process)
            continue;
        if (format_filter_info->rows_to_read)
            rows += row_group.requested_rows_slice.second - row_group.requested_rows_slice.first;
        else
            rows += size_t(row_group.meta->num_rows);
    }
    approx_total_rows_to_read = rows;
}

bool Reader::columnIndexCanPruneRows() const
{
    Hyperrectangle hyperrectangle(extended_sample_block.columns(), Range::createWholeUniverse());
    for (const RowGroup & row_group : row_groups)
    {
        if (!row_group.need_to_process)
            continue;
        for (size_t column_idx = 0; column_idx < primitive_columns.size(); ++column_idx)
        {
            const PrimitiveColumnInfo & column_info = primitive_columns[column_idx];
            const auto & meta = *row_group.columns[column_idx].meta;
            if (column_info.column_index_conditions.empty()
                || !meta.__isset.column_index_offset || !meta.__isset.column_index_length
                || !meta.__isset.offset_index_offset || !meta.__isset.offset_index_length)
                continue;

            /// The same check as `applyColumnIndex` does for a page, with the range of the whole column chunk
            /// in place of the range of the page. The range of a page is inside it, so a condition that
            /// cannot be false for the column chunk is true for every page.
            /// The conditions of a JOIN runtime filter do not count: the rows that they leave are filtered
            /// by the JOIN runtime filter itself, which is cheap, so the index is not worth opening the file for.
            Range & range = hyperrectangle[column_info.idx_in_output_block];
            range = row_group.hyperrectangle[column_info.idx_in_output_block];
            const bool can_be_false = std::ranges::any_of(
                column_info.column_index_conditions,
                [&](const PrimitiveColumnInfo::ColumnIndexCondition & c)
                {
                    return !c.from_join_runtime_filter
                        && c.condition->checkInHyperrectangle(hyperrectangle, extended_sample_block_data_types).can_be_false;
                });
            range = Range::createWholeUniverse();
            if (can_be_false)
                return true;
        }
    }
    return false;
}

static const parq::SchemaElement & getSchemaElement(const parq::FileMetaData & file_metadata, const Reader::PrimitiveColumnInfo & column_info)
{
    return file_metadata.schema.at(column_info.schema_idx);
}

void Reader::prepareBloomFilterCondition()
{
    /// Index in output block -> primitive column info.
    VectorWithMemoryTracking<std::optional<std::pair</*primitive_idx*/ size_t, const parq::SchemaElement *>>>
        bf_eligible_columns(extended_sample_block.columns());
    /// Index in output block -> whether at least one surviving row group can use the dictionary page
    /// for this column. Used below to exempt the exact dictionary filter from the bloom filter's
    /// set-size cap (see hash_many).
    VectorWithMemoryTracking<bool> dict_filter_eligible_columns(extended_sample_block.columns(), false);
    bool any_column_eligible_for_bf = false;
    for (size_t primitive_idx = 0; primitive_idx < primitive_columns.size(); ++primitive_idx)
    {
        const PrimitiveColumnInfo & column_info = primitive_columns[primitive_idx];
        if (!column_info.used_by_key_condition)
            continue;
        if (!column_info.decoder.allow_hash_filters)
            continue;

        /// We hash query constants for any column that has either a bloom filter or a usable
        /// dictionary page in at least one surviving row group, so that the same hashes can later be
        /// looked up in whichever of the two we end up using. The per-row-group decision is made
        /// again in initializePrefetches (via columnChunkCanUseDictionaryFilter and the bloom filter
        /// offset); here we only need to know whether hashing the constants can ever be useful for
        /// this column. Encoding is a per-row-group property - a high-cardinality row group can fall
        /// back to PLAIN (and, unless bloom filters are written, becomes ineligible) while a
        /// low-cardinality one stays dictionary-encoded - so we must scan all row groups rather than
        /// assume the first one is representative, otherwise later row groups silently lose pruning.
        bool any_row_group_eligible = false;
        bool any_row_group_dict_eligible = false;
        for (const RowGroup & row_group : row_groups)
        {
            const parq::ColumnChunk * column_chunk_meta = row_group.columns[primitive_idx].meta;
            bool has_bloom_filter = options.format.parquet.bloom_filter_push_down
                && column_chunk_meta->meta_data.__isset.bloom_filter_offset;
            bool dict_eligible = columnChunkCanUseDictionaryFilter(*column_chunk_meta);
            any_row_group_eligible |= has_bloom_filter || dict_eligible;
            any_row_group_dict_eligible |= dict_eligible;
            /// Dictionary eligibility already implies overall eligibility, so once we have seen it
            /// there is nothing left to learn from the remaining row groups.
            if (any_row_group_dict_eligible)
                break;
        }
        if (!any_row_group_eligible)
            continue;

        bf_eligible_columns[column_info.idx_in_output_block].emplace(primitive_idx, &getSchemaElement(file_metadata(), column_info));
        dict_filter_eligible_columns[column_info.idx_in_output_block] = any_row_group_dict_eligible;
        any_column_eligible_for_bf = true;
    }

    if (any_column_eligible_for_bf)
    {
        bool any_column_uses_bf = false;

        auto hash_one = [&](size_t column_idx, const Field & f) -> std::optional<uint64_t>
        {
            const auto & pair = bf_eligible_columns.at(column_idx);
            if (!pair.has_value())
                return std::nullopt;
            const auto & [primitive_idx, schema_element] = *pair;
            auto hash = parquetTryHashField(f, *schema_element);
            if (!hash.has_value())
                return std::nullopt;

            PrimitiveColumnInfo & column_info = primitive_columns[primitive_idx];
            column_info.use_bloom_filter = true;
            ++column_info.hash_filter_atoms;
            column_info.bloom_filter_hashes.push_back(*hash);
            any_column_uses_bf = true;
            return hash;
        };

        auto hash_many = [&](size_t column_idx, const ColumnPtr & column) -> KeyCondition::BloomFilterData::Hashes
        {
            const auto & pair = bf_eligible_columns.at(column_idx);
            if (!pair.has_value())
                return nullptr;
            /// The `bloom_filter_max_set_size` cutoff exists because a large queried set is unlikely to
            /// be ruled out by a probabilistic bloom filter and would make us read many filter blocks
            /// for nothing. The dictionary filter is exact and reads no extra data per value, so that
            /// rationale does not apply: capping here would silently disable dictionary pruning for
            /// `IN` lists with more than `bloom_filter_max_set_size` elements, which is exactly the
            /// workload this feature targets. So for a column that can use nothing but the bloom filter
            /// we keep the cap (skip entirely); for a dictionary-eligible column we still hash the large
            /// set so the dictionary filter can use it, but must not let the bloom filter probe it.
            bool exceeds_bloom_filter_cap = column->size() > options.bloom_filter_max_set_size;
            if (exceeds_bloom_filter_cap && !dict_filter_eligible_columns[column_idx])
                return nullptr;
            const auto & [primitive_idx, schema_element] = *pair;
            auto hashes = format_filter_info->getOrComputeSetHashes(column, parquetHashKind(*schema_element),
                [&]() -> KeyCondition::BloomFilterData::Hashes
                {
                    auto result = parquetTryHashColumn(column.get(), *schema_element);
                    if (!result.has_value())
                        return nullptr;
                    return KeyCondition::BloomFilterData::makeHashes(std::move(*result));
                });
            if (!hashes)
                return nullptr;

            PrimitiveColumnInfo & column_info = primitive_columns[primitive_idx];
            column_info.use_bloom_filter = true;
            ++column_info.hash_filter_atoms;
            if (!exceeds_bloom_filter_cap)
                /// Register the hashes for bloom-filter prefetching. For an over-cap set we skip this:
                /// the hashes are still returned (and reach the exact dictionary filter via the
                /// query-condition RPN, which reads no extra data per value), but the probabilistic
                /// bloom filter must not read a block per value on row groups that fall back to it.
                /// `initializePrefetches` keeps the bloom filter enabled for the column as long as some
                /// other atom registered hashes here, and `BloomFilterLookup::findAnyHash` treats the
                /// unregistered over-cap hashes as possibly present.
                column_info.bloom_filter_hashes.insert(column_info.bloom_filter_hashes.end(), hashes->begin(), hashes->end());
            any_column_uses_bf = true;
            return hashes;
        };

        bloom_filter_condition.emplace(*format_filter_info->key_condition);
        bloom_filter_condition->prepareBloomFilterData(hash_one, hash_many);

        if (!any_column_uses_bf)
            bloom_filter_condition.reset();
    }
}

std::shared_ptr<const VectorWithMemoryTracking<size_t>> Reader::collectSortedMetadataOffsets()
{
    size_t max_column_chunks = 0;
    for (size_t row_group_idx = 0; row_group_idx < file_metadata().row_groups.size(); ++row_group_idx)
        max_column_chunks = std::max(max_column_chunks, numColumnChunks(row_group_idx));
    ColumnIndices all_column_indices(max_column_chunks);
    iota(all_column_indices.data(), all_column_indices.size(), size_t{0});
    ensureColumnChunks(all_column_indices);

    VectorWithMemoryTracking<size_t> all_offsets;
    all_offsets.reserve(file_metadata().row_groups.size() * file_metadata().schema.size() * 6);
    for (size_t column_idx = 0; column_idx < max_column_chunks; ++column_idx)
    {
        const auto & chunks = column_chunks[column_idx]->chunks;
        for (size_t row_group_idx = 0; row_group_idx < chunks.size(); ++row_group_idx)
        {
            if (column_idx >= numColumnChunks(row_group_idx))
                continue;
            const auto & col = chunks[row_group_idx];
            all_offsets.push_back(col.file_offset);
            if (col.__isset.offset_index_offset)
                all_offsets.push_back(col.offset_index_offset);
            if (col.__isset.column_index_offset)
                all_offsets.push_back(col.column_index_offset);
            if (col.meta_data.__isset.dictionary_page_offset)
                all_offsets.push_back(col.meta_data.dictionary_page_offset);
            all_offsets.push_back(col.meta_data.data_page_offset);
            if (col.meta_data.__isset.bloom_filter_offset)
                all_offsets.push_back(col.meta_data.bloom_filter_offset);
        }
    }
    std::sort(all_offsets.begin(), all_offsets.end());
    return std::make_shared<const VectorWithMemoryTracking<size_t>>(std::move(all_offsets));
}

void Reader::initializePrefetches()
{
    /// Let the reads fetch ahead over the data ranges when the scan reads each of them in full. Not when something can still
    /// skip a registered range, because the read ahead would fetch it anyway:
    ///  * row groups ruled out by a bloom filter, a dictionary filter or the TopN threshold;
    ///  * pages pruned by the column index, by the JOIN runtime filter, or by `rows_to_read`;
    ///  * with PREWHERE or a row-level filter, the column chunks read after the filter, which a selective filter skips.
    ///    A filter over the only column that is read has nothing to skip.
    /// Row groups that `key_condition` rules out by statistics are not registered at all, so a plain WHERE keeps it.
    const bool read_ahead = !format_filter_info->rows_to_read && !format_filter_info->top_k_filter
        && !format_filter_info->join_runtime_filter_predicate
        && ((!format_filter_info->prewhere_info && !format_filter_info->row_level_filter) || primitive_columns.size() == 1)
        && std::ranges::none_of(primitive_columns, &PrimitiveColumnInfo::use_bloom_filter)
        && !columnIndexCanPruneRows();
    bool use_offset_index = options.format.parquet.use_offset_index || format_filter_info->prewhere_info || format_filter_info->row_level_filter
        || format_filter_info->rows_to_read
        || (format_filter_info->top_k_filter && format_filter_info->top_k_filter->filter_rows && top_k_column_is_read)
        || std::any_of(primitive_columns.begin(), primitive_columns.end(), [](const auto & c) { return !c.column_index_conditions.empty(); });
    bool need_to_find_bloom_filter_lengths_the_hard_way = false;
    /// The bytes of the column indexes registered below that `max_read_column_indexes_bytes` can keep.
    size_t column_indexes_to_keep_bytes = 0;

    for (RowGroup & row_group : row_groups)
    {
        /// Initialize prefetches.
        for (size_t column_idx = 0; column_idx < primitive_columns.size(); ++column_idx)
        {
            ColumnChunk & column = row_group.columns[column_idx];

            /// The data pages of a column served from the columns cache are not read. Its bloom filter,
            /// dictionary filter and column index are still used, as they prune row groups and pages
            /// for the other columns too: the dictionary page is read only for the dictionary filter.
            /// The same holds for a column that is skipped together with the filter.
            const bool data_not_read = column.served_from_cache || isSkippedWithFilter(row_group, column_idx);

            /// Dictionary page.
            size_t dict_page_length = 0;
            if (column.meta->meta_data.__isset.dictionary_page_offset)
            {
                size_t start = size_t(column.meta->meta_data.dictionary_page_offset);
                dict_page_length = getDictionaryPageLength(*column.meta);

                /// Dictionary filter. We only enable it if prepareBloomFilterCondition produced query
                /// hashes for this column (use_bloom_filter), i.e. the condition has an equality/IN on
                /// a hashable type; otherwise the dictionary lookup, which relies on those hashes,
                /// couldn't filter anything anyway. This also guarantees that `bloom_filter_condition`
                /// is non-null whenever any column has use_dictionary_filter set.
                if (primitive_columns[column_idx].use_bloom_filter)
                    column.use_dictionary_filter = columnChunkCanUseDictionaryFilter(*column.meta);

                if (top_k_dictionary_bound && column_idx == *top_k_primitive_idx && !column.served_from_cache
                    && topKRowGroupMayBeBoundedByDictionary(row_group.row_group_idx, row_group.top_k_sort_column_range))
                    column.top_k_bound_from_dictionary = true;

                /// For a column with the dictionary filter, the bloom filter is checked first and may
                /// rule the row group out (or make the dictionary filter of this column unnecessary)
                /// before the dictionary page is requested. So don't let the prefetcher piggy-back the
                /// dictionary page onto a nearby read, e.g. of this column's bloom filter: that would
                /// read the page we are trying to avoid. The `Dictionary` and `ColumnData` stages
                /// request it explicitly when it is actually needed (`Prefetcher::startPrefetch` then
                /// allows coalescing it with the other requested ranges again). A page shorter than
                /// `min_bytes_for_seek` can still be read incidentally, which costs less than a seek.
                if (!data_not_read || column.use_dictionary_filter)
                    column.dictionary_page_prefetch = prefetcher.registerRange(
                        start, dict_page_length, /*likely_to_be_used=*/ !column.use_dictionary_filter, read_ahead);
                if (column.top_k_bound_from_dictionary)
                    column.top_k_dictionary_page_prefetch = prefetcher.registerRange(start, dict_page_length, /*likely_to_be_used=*/ false);
            }

            /// Bloom filter.
            /// `PrimitiveColumnInfo::use_bloom_filter` only means "we hashed the query constants for
            /// this column"; it is also set for dictionary filtering, even when bloom filter push-down
            /// is disabled. So we must re-check the setting here, otherwise a row group that is not
            /// dictionary-filter eligible but has a bloom filter would use it despite the user
            /// disabling `input_format_parquet_bloom_filter_push_down`.
            /// `bloom_filter_hashes` is empty when the only query constants for this column come from
            /// `IN` sets larger than `bloom_filter_max_set_size`, which were hashed only for the exact
            /// dictionary filter; a bloom filter over that many values would read a block per value for
            /// little benefit, so we keep it disabled on row groups (like this one) that fall back to
            /// it. If some smaller atom did register hashes, we still enable it for those - the
            /// unregistered over-cap hashes are handled conservatively in `BloomFilterLookup::findAnyHash`.
            /// We prepare the bloom filter even for a dictionary-filter-eligible column that also carries
            /// one, and check it first: it is the cheaper of the two - a 32-byte block per queried value
            /// against a dictionary page of up to `dictionary_filter_limit_bytes` - and it has no false
            /// negatives, so a row group it rules out needs no dictionary page read at all
            /// (`ReadStage::BloomFilterBlocks`, `applyBloomFilters`; the dictionary page of such a
            /// column is registered above as not likely to be used, so it is not read incidentally
            /// together with the bloom filter unless it is shorter than a seek). It is also the fallback for a row
            /// group it does not rule out: the exact dictionary path can still decline at runtime when
            /// its decoded page or value set does not fit the pruning memory budget (see
            /// `decodeDictionaryPage` and `hashDictionaryValues`), and without this the row group would
            /// then be read in full even though its bloom filter could have ruled it out - a regression
            /// from the pre-existing bloom-only behavior.
            /// The bloom filter is built only from the chunk's non-null values, so on a chunk that may
            /// contain nulls read into a non-nullable output it cannot be used at all: with
            /// `input_format_null_as_default` disabled, pruning would suppress the
            /// `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN` exception the read must raise; with it enabled,
            /// nulls decode to the type's default value, which the filter does not contain, so a row
            /// group whose only matches come from nulls would be wrongly skipped. The exact dictionary
            /// filter models both cases (see `hashDictionaryValues`), the probabilistic bloom filter
            /// can't, so keep it disabled for such chunks - both standalone and as the dictionary
            /// filter's fallback.
            bool nullable = primitive_columns[column_idx].levels.back().def > 0;
            bool can_be_null = !column.meta->meta_data.statistics.__isset.null_count
                || column.meta->meta_data.statistics.null_count != 0;
            bool bloom_filter_null_safe = !nullable || !can_be_null || primitive_columns[column_idx].output_nullable;

            if (options.format.parquet.bloom_filter_push_down &&
                primitive_columns[column_idx].use_bloom_filter &&
                !primitive_columns[column_idx].bloom_filter_hashes.empty() &&
                bloom_filter_null_safe &&
                column.meta->meta_data.__isset.bloom_filter_offset)
            {
                /// Have to guess the header size upper bound.
                size_t max_header_length = 256;
                if (!column.meta->meta_data.__isset.bloom_filter_length)
                    need_to_find_bloom_filter_lengths_the_hard_way = true;
                else
                {
                    size_t len = size_t(column.meta->meta_data.bloom_filter_length);
                    max_header_length = std::min(max_header_length, len);
                    column.bloom_filter_data_bytes = len;
                    column.bloom_filter_data_prefetch = prefetcher.registerRange(
                        size_t(column.meta->meta_data.bloom_filter_offset),
                        len, /*likely_to_be_used=*/ false);
                }
                /// bloom_filter_header_prefetch and bloom_filter_data_prefetch overlap, that's ok.
                column.use_bloom_filter = true;
                column.bloom_filter_header_prefetch = prefetcher.registerRange(
                    size_t(column.meta->meta_data.bloom_filter_offset),
                    max_header_length, /*likely_to_be_used=*/ true);
            }

            /// Offset index. A column whose data pages are not read needs it only for the column index.
            if (use_offset_index && (!data_not_read || !primitive_columns[column_idx].column_index_conditions.empty()) &&
                column.meta->__isset.offset_index_offset && column.meta->__isset.offset_index_length)
            {
                /// An offset index read before is kept with the cached footer, already validated.
                auto kept_offset_index = kept_offset_indexes
                    ? kept_offset_indexes->get(row_group.row_group_idx, primitive_columns[column_idx].column_idx) : nullptr;
                if (kept_offset_index)
                {
                    column.offset_index = *kept_offset_index;
                    ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheOffsetIndexHits);
                }
                else
                    column.offset_index_prefetch = prefetcher.registerRange(
                        size_t(column.meta->offset_index_offset),
                        size_t(column.meta->offset_index_length), /*likely_to_be_used*/ true);
            }

            /// Locate the pages holding `rows_to_read` from page headers: cheap in a local file, nothing to skip in one data page.
            if (format_filter_info->rows_to_read && !data_not_read && !column.offset_index_prefetch
                && !column.meta->__isset.offset_index_offset && prefetcher.isLocalFile()
                && primitive_columns[column_idx].levels.back().rep == 0 && !hasOneDataPage(column.meta->meta_data))
                column.locate_pages_from_headers = true;

            /// Column index.
            const bool top_k_pages = top_k_page_skip && column_idx == *top_k_primitive_idx;
            column.use_column_index = (!primitive_columns[column_idx].column_index_conditions.empty() || top_k_pages)
                && (column.offset_index_prefetch || !column.offset_index.page_locations.empty())
                && column.meta->__isset.column_index_offset && column.meta->__isset.column_index_length;
            if (column.use_column_index)
            {
                const size_t column_index_bytes = KeptOffsetIndexes::columnIndexEntryBytes(size_t(column.meta->column_index_length));
                const bool can_keep = column_indexes_to_keep_bytes + column_index_bytes <= max_read_column_indexes_bytes;
                column.kept_column_index = kept_offset_indexes
                    ? kept_offset_indexes->getColumnIndex(row_group.row_group_idx, primitive_columns[column_idx].column_idx) : nullptr;
                if (column.kept_column_index)
                    ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheColumnIndexHits);
                /// With the offset index taken from the cache, this column index would be a read of its own on every read of the file.
                else if (!can_keep && !column.offset_index_prefetch
                         && (primitive_columns[column_idx].column_index_conditions.empty()
                             || (!format_filter_info->join_runtime_filter_reads_uncached_column_index
                                 && std::ranges::all_of(
                                     primitive_columns[column_idx].column_index_conditions,
                                     &PrimitiveColumnInfo::ColumnIndexCondition::from_join_runtime_filter))))
                    column.use_column_index = false;
                else
                {
                    if (can_keep)
                        column_indexes_to_keep_bytes += column_index_bytes;
                    column.column_index_prefetch = prefetcher.registerRange(
                        size_t(column.meta->column_index_offset),
                        size_t(column.meta->column_index_length), /*likely_to_be_used=*/ true);
                }
            }

            /// Data pages.

            if (data_not_read)
                continue;

            if (size_t(column.meta->meta_data.total_compressed_size) < dict_page_length)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Invalid Parquet metadata: the dictionary page of a column chunk is longer than its total compressed size ({} > {})",
                    dict_page_length, size_t(column.meta->meta_data.total_compressed_size));
            column.data_pages_bytes = size_t(column.meta->meta_data.total_compressed_size) - dict_page_length;

            /// Old versions of parquet-mr wrote incorrect total_compressed_size, see PARQUET-816.
            /// Work around it with the same hack as in apache impala: add 100 bytes to the length.
            /// But leave `data_pages_bytes` unchanged because it's used to check whether there are any
            /// more pages to read, and we don't want to start reading a page inside these 100 bytes.
            size_t data_pages_extra_bytes = 0;
            if (file_metadata().created_by == "parquet-mr" && !column.meta->meta_data.__isset.dictionary_page_offset && !column.meta->__isset.offset_index_offset)
            {
                /// No extra bytes if the column chunk of a corrupted file already reaches past the end of the file.
                const size_t file_size = prefetcher.getFileSize();
                const size_t data_page_offset = size_t(column.meta->meta_data.data_page_offset);
                if (data_page_offset <= file_size && column.data_pages_bytes < file_size - data_page_offset)
                    data_pages_extra_bytes = std::min(100uz, file_size - data_page_offset - column.data_pages_bytes);
            }

            /// Lazy materialization reads only the pages containing the requested rows. Don't
            /// attach the entire chunk to a nearby read before we split it at page boundaries.
            const bool read_selected_pages = format_filter_info->rows_to_read
                && (column.offset_index_prefetch || !column.offset_index.page_locations.empty() || column.locate_pages_from_headers);
            column.data_pages_prefetch = prefetcher.registerRange(
                size_t(column.meta->meta_data.data_page_offset),
                column.data_pages_bytes + data_pages_extra_bytes,
                /*likely_to_be_used=*/ !read_selected_pages, read_ahead && data_pages_extra_bytes == 0);
        }
    }

    if (need_to_find_bloom_filter_lengths_the_hard_way)
    {
        /// Parquet metadata is missing information about bloom filter sizes, but we want to know
        /// them (at least an upper bound) in advance, so that Prefetcher can coalesce it with other
        /// reads if it's small.
        /// Bloom filter ends when something else starts (or earlier). So we list all possible
        /// "something else" offsets and do binary search for each bloom filter to find where it ends.
        /// Needs all column chunks, not only the ones we read.
        /// The readers of the buckets of a split file share these offsets: they are the same for all of them.
        std::shared_ptr<const VectorWithMemoryTracking<size_t>> all_offsets_ptr;
        if (shared_column_chunks)
        {
            std::lock_guard lock(shared_column_chunks->bloom_filter_bounds_mutex);
            if (!shared_column_chunks->bloom_filter_bounds)
                shared_column_chunks->bloom_filter_bounds = collectSortedMetadataOffsets();
            all_offsets_ptr = shared_column_chunks->bloom_filter_bounds;
        }
        else
        {
            all_offsets_ptr = collectSortedMetadataOffsets();
        }
        const VectorWithMemoryTracking<size_t> & all_offsets = *all_offsets_ptr;
        for (RowGroup & row_group : row_groups)
        {
            for (ColumnChunk & column : row_group.columns)
            {
                if (!column.use_bloom_filter)
                    continue;
                chassert(column.meta->meta_data.__isset.bloom_filter_offset);
                size_t offset = size_t(column.meta->meta_data.bloom_filter_offset);
                auto it = std::upper_bound(all_offsets.begin(), all_offsets.end(), offset);
                size_t end = it == all_offsets.end() ? prefetcher.getFileSize() : *it;

                column.bloom_filter_data_bytes = end - offset;
                column.bloom_filter_data_prefetch = prefetcher.registerRange(
                    offset, end - offset, /*likely_to_be_used=*/ false);
            }
        }
    }

    prefetcher.finalizeRanges();
}

bool Reader::addSteps(FileSteps & file_steps)
{
    const auto & row_level_filter = format_filter_info->row_level_filter;
    const auto & prewhere_info = format_filter_info->prewhere_info;
    UnorderedSetWithMemoryTracking<size_t> prewhere_output_column_idxs;
    auto & steps = file_steps.steps;
    for (const auto & pc : primitive_columns)
        file_steps.first_step_to_calculate.push_back(pc.first_step_to_calculate == SIZE_MAX ? SIZE_MAX : 0);

    /// TODO [parquet]: Steps run one after another, each after all of its columns are decoded.
    ///     Single-column steps could instead run in parallel, as soon as their column is decoded.

    /// Convert ActionsDAG to ExpressionActions.
    /// Query settings, so that the steps honor e.g. short_circuit_function_evaluation.
    ExpressionActionsSettings actions_settings;
    if (auto context = format_filter_info->context.lock())
        actions_settings = ExpressionActionsSettings(context);

    /// Slots of the intermediates the steps of the current `add_step` call pass to each other.
    UnorderedMapWithMemoryTracking<String, size_t> intermediate_slots;

    auto to_actions = [&] (const ActionsDAG & dag)
    {
        return std::make_shared<ExpressionActions>(dag.clone(), actions_settings);
    };

    auto add_single_step = [&] (ExpressionActionsPtr actions, const String & filter_column_name, bool needs_filter, size_t step_idx)
    {
        Step step { .actions = std::move(actions) };
        if (needs_filter)
            step.filter_column_name = filter_column_name;

        /// Find inputs in extended sample block.
        for (const auto & col : step.actions->getRequiredColumnsWithTypes())
        {
            if (auto it = intermediate_slots.find(col.name); it != intermediate_slots.end())
            {
                chassert(prewhere_output_column_idxs.contains(it->second));
                step.input_idxs.push_back(it->second);
                continue;
            }
            size_t idx_in_output_block = extended_sample_block.getPositionByName(col.name, /* case_insensitive= */ false);
            const auto & output_idx = sample_block_to_output_columns_idx.at(idx_in_output_block);
            if (output_idx.has_value())
            {
                OutputColumnInfo & output_info = output_columns[output_idx.value()];
                output_info.step_idx = step_idx + 1;

                for (size_t primitive_idx = output_info.primitive_start; primitive_idx < output_info.primitive_end; ++primitive_idx)
                    if (file_steps.first_step_to_calculate[primitive_idx] == 0)
                        file_steps.first_step_to_calculate[primitive_idx] = steps.size() + 1;
            }
            else
            {
                if (!prewhere_output_column_idxs.contains(idx_in_output_block))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "PREWHERE appears to use its own output as input: column '{}' (idx {})",
                        col.name, idx_in_output_block);
            }
            step.input_idxs.push_back(idx_in_output_block);
        }

        /// Find outputs in sample block.
        for (const auto * node : step.actions->getActionsDAG().getOutputs())
        {
            if (auto it = intermediate_slots.find(node->result_name); it != intermediate_slots.end())
            {
                /// A later step that passes it through does not write it again.
                if (prewhere_output_column_idxs.insert(it->second).second)
                    step.idxs_in_output_block.emplace_back(node->result_name, it->second);
                continue;
            }
            auto idx = extended_sample_block.findPositionByName(node->result_name);
            /// Note: prewhere output may also be an input, if it's just passed through.
            if (idx.has_value() && !sample_block_to_output_columns_idx.at(*idx).has_value() && !prewhere_output_column_idxs.contains(*idx))
            {
                step.idxs_in_output_block.emplace_back(node->result_name, *idx);
                prewhere_output_column_idxs.insert(*idx);
            }
        }

        steps.push_back(std::move(step));
    };

    auto add_step
        = [&](const ActionsDAG & dag, const String & filter_column_name, bool needs_filter, const AdaptivePrewhereStepOrder::Plan * plan)
    {
        PrewhereExprInfo prewhere_expr_info;
        bool success = false;
        VectorWithMemoryTracking<NameAndTypePair> new_intermediates;

        /// The per-condition split only registers kept prewhere outputs while filtering, so it is
        /// used only when needs_filter is true; otherwise fall through to the single step below.
        if (needs_filter)
        {
            if (plan)
            {
                prewhere_expr_info = plan->prewhere;
                success = true;
            }
            else
            {
                auto prewhere_info_patched = std::make_shared<PrewhereInfo>(dag.clone(), filter_column_name);
                prewhere_info_patched->need_filter = needs_filter;

                success = tryBuildPrewhereSteps(
                    prewhere_info_patched,
                    actions_settings,
                    prewhere_expr_info,
                    /*force_short_circuit_execution*/ false);
            }

            /// A step may read an original prewhere input, a prewhere output of an earlier step, or an earlier
            /// step's column named like no column of `extended_sample_block`; anything else falls back to one step.
            NameSet addressable_columns;
            for (const auto & col : dag.getRequiredColumns())
                addressable_columns.insert(col.name);
            NameSet unslotted_outputs;

            for (const auto & step : prewhere_expr_info.steps)
            {
                if (!success)
                    break;
                for (const auto & col : step->actions->getActionsDAG().getRequiredColumns())
                {
                    if (addressable_columns.contains(col.name))
                        continue;
                    if (!unslotted_outputs.contains(col.name))
                    {
                        success = false;
                        break;
                    }
                    new_intermediates.push_back(col);
                    addressable_columns.insert(col.name);
                }
                if (!success)
                    break;

                /// A column of `extended_sample_block` is addressable only through a prewhere-output slot,
                /// never through a file column that has the same name.
                for (const auto * node : step->actions->getActionsDAG().getOutputs())
                {
                    auto idx = extended_sample_block.findPositionByName(node->result_name);
                    if (!idx.has_value())
                        unslotted_outputs.insert(node->result_name);
                    else if (!sample_block_to_output_columns_idx.at(*idx).has_value())
                        addressable_columns.insert(node->result_name);
                }
            }
        }

        /// The slots of the intermediates are made for the planned order: a moved order that needs one isn't made.
        if (!new_intermediates.empty() && &file_steps != &planned_file_steps)
            success = false;

        if (success)
        {
            for (const auto & column : new_intermediates)
            {
                intermediate_slots.emplace(column.name, extended_sample_block.columns() + prewhere_intermediates.size());
                prewhere_intermediates.push_back(column);
            }

            /// Add all steps separately.
            for (size_t i = 0; i < prewhere_expr_info.steps.size(); ++i)
            {
                auto filter = prewhere_expr_info.steps[i];
                add_single_step(filter->actions, filter->filter_column_name, true, i);
                if (plan && plan->measured_steps.at(i))
                    steps.back().measured = &*plan->measured_steps[i];
            }

            intermediate_slots.clear();
        }
        else
        {
            /// Execute everything as one large step
            add_single_step(to_actions(dag), filter_column_name, needs_filter, 0);
        }
        return success;
    };

    /// TopN dynamic filtering: drop rows that cannot enter the query's top-K heap by comparing
    /// the sort column against the running threshold (all-pass until the heap fills). Added as
    /// the first step: the comparison is cheap, and once the threshold is set it is usually the
    /// most selective of the filters, so the later steps' columns are then read only for the few
    /// surviving rows (with whole pages skipped where possible).
    if (const auto top_k_column = topKFilterStepColumn())
    {
        const auto & top_k = *format_filter_info->top_k_filter;
        const auto & col = extended_sample_block.getByPosition(*top_k_column);
        ActionsDAG dag({NameAndTypePair(col.name, col.type)});
        const auto & filter_node = dag.addFunction(
            createInternalFunctionTopKFilterResolver(top_k.threshold_tracker), {dag.getInputs().front()}, {});
        dag.getOutputs().push_back(&filter_node);
        add_single_step(to_actions(dag), filter_node.result_name, /*needs_filter=*/ true, /*step_idx=*/ 0);
    }

    if (row_level_filter)
        add_step(row_level_filter->actions, row_level_filter->column_name, true, /*plan=*/ nullptr);
    const size_t first_prewhere_step = steps.size();
    const bool split_steps_added = prewhere_info
        && add_step(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, prewhere_info->need_filter, file_steps.plan.get());
    for (size_t i = first_prewhere_step; i < steps.size(); ++i)
    {
        steps[i].is_query_filter = true;
        /// Otherwise the step could not be left out, see `prepareFilterPassCondition`. An intermediate slot is read
        /// only by the later steps of the same PREWHERE, which are left out with it.
        chassert(!filter_pass_condition
            || (steps[i].filter_column_name.has_value()
                && std::ranges::all_of(steps[i].idxs_in_output_block,
                    [&](const auto & output) { return output.second >= extended_sample_block.columns(); })));
    }

    /// Assert that we found all columns of the sample block, either in the file or in prewhere outputs.
    for (size_t i = 0; i < sample_block_to_output_columns_idx.size(); ++i)
    {
        /// Column must appear in exactly one of {output_columns, prewhere output}.
        if (sample_block_to_output_columns_idx[i].has_value() == prewhere_output_column_idxs.contains(i))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column in sample block: {}", extended_sample_block.getByPosition(i).name);
    }

    /// A primitive whose output slot is past `sample_block` is discarded by `applyPrewhere` after the
    /// last step, and no step above claimed this one, so nothing can read it. Never schedule it:
    /// the main step would decode into a slot that is already gone.
    for (size_t i = 0; i < primitive_columns.size(); ++i)
        if (file_steps.first_step_to_calculate[i] == 0
            && primitive_columns[i].idx_in_output_block < extended_sample_block.columns()
            && primitive_columns[i].idx_in_output_block >= sample_block->columns())
            file_steps.first_step_to_calculate[i] = SIZE_MAX;

    chooseColumnDecodedAsReplicated(file_steps);
    return split_steps_added;
}

void Reader::preparePrewhere()
{
    const auto & row_level_filter = format_filter_info->row_level_filter;
    const auto & prewhere_info = format_filter_info->prewhere_info;

    prewhere_step_order = format_filter_info->getPrewhereStepOrder();
    if (prewhere_step_order)
        planned_file_steps.plan = prewhere_step_order->getPlannedPlan(getColumnsReadAsStored(prewhere_info->prewhere_actions));
    /// Nothing to choose: the step order has no plan for this file's columns, the PREWHERE runs as one step, or no step can move.
    if (!addSteps(planned_file_steps) || !planned_file_steps.plan || planned_file_steps.plan->segments.empty())
        prewhere_step_order = nullptr;
    for (size_t i = 0; i < primitive_columns.size(); ++i)
        primitive_columns[i].first_step_to_calculate = planned_file_steps.first_step_to_calculate[i];

    /// Push down substring search conditions from PREWHERE into string decoding: values that do not
    /// match are decoded as empty strings without copying their data (see `StringValueFilter`).
    /// This is allowed only when PREWHERE is guaranteed to filter out the non-matching rows
    /// (`need_filter`), so that the replaced values can never appear in the output. Only columns
    /// decoded for prewhere steps can benefit: the remaining columns are decoded after the filter
    /// is applied, i.e. only for the rows that passed it.
    if (options.format.parquet.apply_string_filters && prewhere_info && prewhere_info->need_filter)
    {
        if (auto filters = extractStringValueFilters(
                prewhere_info->prewhere_actions,
                prewhere_info->prewhere_column_name,
                row_level_filter ? &row_level_filter->actions : nullptr))
        {
            /// The columns written to the columns cache in at least one row group, see `initColumnsCache`.
            /// The writes are planned before this point; later they can only be cancelled.
            VectorWithMemoryTracking<bool> columns_written_to_cache;
            if (columns_cache_writes_possible)
            {
                columns_written_to_cache.assign(extended_sample_block.columns(), false);
                for (const RowGroup & row_group : row_groups)
                    for (size_t idx = 0; idx < row_group.columns_cache_writes.size(); ++idx)
                        if (row_group.columns_cache_writes[idx].active)
                            columns_written_to_cache[idx] = true;
            }

            for (auto & pc : primitive_columns)
            {
                if (pc.first_step_to_calculate == 0 || pc.first_step_to_calculate == SIZE_MAX)
                    continue;
                if (pc.idx_in_output_block >= extended_sample_block.columns())
                    continue;
                /// Only plain String leaves, not inside arrays, decoded without conversion.
                if (pc.max_array_def != 0 || !pc.decoder.string_converter || !pc.decoder.string_converter->isTrivial())
                    continue;
                /// A column decoded with the filter has empty strings in place of the values that
                /// don't match, so it must not be written to the columns cache. It is still filtered
                /// by PREWHERE: the row groups served from the cache are not decoded at all.
                if (!columns_written_to_cache.empty() && columns_written_to_cache[pc.idx_in_output_block])
                    continue;

                auto it = filters->find(extended_sample_block.getByPosition(pc.idx_in_output_block).name);
                if (it != filters->end())
                    pc.string_value_filter = it->second;
            }
        }
    }
}

void Reader::chooseColumnDecodedAsReplicated(FileSteps & file_steps)
{
    const auto & steps = file_steps.steps;
    /// `decode_dictionary_as_replicated`: the last step's single input, a plain column no other step reads.
    if (steps.empty() || steps.back().input_idxs.size() != 1
        || steps.back().input_idxs[0] >= extended_sample_block.columns()
        || QueryPlanOptimizations::isSensitiveToEvaluationCount(steps.back().actions->getActionsDAG()))
        return;
    const auto & output_idx = sample_block_to_output_columns_idx.at(steps.back().input_idxs[0]);
    if (!output_idx.has_value())
        return;
    const OutputColumnInfo & output_info = output_columns.at(*output_idx);
    if (!output_info.is_primitive || output_info.is_missing_column || output_info.needs_cast || output_info.nullable_group
        || output_info.primitive_start + 1 != output_info.primitive_end)
        return;
    PrimitiveColumnInfo & pc = primitive_columns.at(output_info.primitive_start);
    /// A column that can be written to the columns cache is decoded as a full column,
    /// so that the cache does not get a `ColumnReplicated`.
    if (columns_cache_writes_possible && columns_cache_identities.at(pc.idx_in_output_block) != 0)
        return;
    if (file_steps.first_step_to_calculate.at(output_info.primitive_start) == steps.size() && !pc.output_nullable && !pc.group_nullable
        && pc.levels.back().rep == 0 && isLazyReplicationUseful(pc.decoded_type->createColumn()))
    {
        file_steps.decode_dictionary_as_replicated = &pc;
        for (const auto & node : steps.back().actions->getActionsDAG().getNodes())
        {
            /// A function whose result is already known is not executed.
            if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
                continue;
            DataTypesWithConstInfo arguments;
            arguments.reserve(node.children.size());
            for (const auto * child : node.children)
                arguments.push_back({child->result_type, child->column && isColumnConst(*child->column)});
            if (!node.function_base || node.function_base->canThrow(arguments))
            {
                file_steps.last_step_can_throw = true;
                break;
            }
        }
    }
}

void Reader::processBloomFilterHeader(ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    auto data = prefetcher.getRangeData(column.bloom_filter_header_prefetch);
    size_t header_size = deserializeThriftStruct(column.bloom_filter_header, data.data(), data.size());

    if (!column.bloom_filter_header.algorithm.__isset.BLOCK ||
        !column.bloom_filter_header.hash.__isset.XXHASH ||
        !column.bloom_filter_header.compression.__isset.UNCOMPRESSED)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported bloom filter format. Use setting input_format_parquet_bloom_filter_push_down=0 to ignore.");

    /// Parquet bloom filter is sharded into 32-byte blocks using the upper half of the hash bits.
    /// Here we take the set of hashes we're looking for and map it to the set of blocks to read.

    const size_t bytes_per_block = 32;
    if (column.bloom_filter_header.numBytes <= 0 || column.bloom_filter_header.numBytes % bytes_per_block != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bloom filter size.");
    /// The bitset must fit in the bloom filter byte range the file declared, otherwise the block
    /// subranges below would point outside the data we fetched.
    if (header_size > column.bloom_filter_data_bytes ||
        size_t(column.bloom_filter_header.numBytes) > column.bloom_filter_data_bytes - header_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Bloom filter bitset of {} bytes doesn't fit in {} bytes of bloom filter "
            "data (including a {}-byte header) at offset {}. Use setting input_format_parquet_bloom_filter_push_down=0 to ignore.",
            column.bloom_filter_header.numBytes, column.bloom_filter_data_bytes, header_size, column.meta->meta_data.bloom_filter_offset);
    size_t num_blocks = size_t(column.bloom_filter_header.numBytes) / bytes_per_block;

    const auto & hashes = column_info.bloom_filter_hashes;
    VectorWithMemoryTracking<size_t> block_idxs;
    block_idxs.reserve(hashes.size());
    for (UInt64 h : column_info.bloom_filter_hashes)
    {
        /// Calculate block index as described in
        /// https://parquet.apache.org/docs/file-format/bloomfilter/
        size_t block_idx = ((h >> 32) * num_blocks) >> 32;
        block_idxs.push_back(block_idx);
    }

    std::sort(block_idxs.begin(), block_idxs.end());
    block_idxs.erase(std::unique(block_idxs.begin(), block_idxs.end()), block_idxs.end());

    VectorWithMemoryTracking<std::pair</*global_offset*/ size_t, /*length*/ size_t>> subranges;
    subranges.reserve(block_idxs.size());
    size_t base_offset = column.meta->meta_data.bloom_filter_offset + header_size;
    for (size_t block_idx : block_idxs)
        subranges.emplace_back(base_offset + block_idx * bytes_per_block, bytes_per_block);

    VectorWithMemoryTracking<PrefetchHandle> prefetches;
    if (!subranges.empty()) // can be empty e.g. if `WHERE x IN ()`
        prefetches = prefetcher.splitRange(std::move(column.bloom_filter_data_prefetch), subranges, /*likely_to_be_used*/ false);

    column.bloom_filter_blocks.reserve(block_idxs.size());
    for (size_t i = 0; i < block_idxs.size(); ++i)
    {
        BloomFilterBlock & block = column.bloom_filter_blocks.emplace_back();
        block.block_idx = block_idxs[i];
        block.prefetch = std::move(prefetches[i]);
    }
}

bool Reader::decodeDictionaryPage(
    ColumnChunk & column, const PrimitiveColumnInfo & column_info,
    const PruningMemoryReservation & reservation, size_t * held_reserved_bytes, bool for_top_k_bound)
{
    if (held_reserved_bytes)
        *held_reserved_bytes = 0;

    const bool build_string_value_filter_mask = !for_top_k_bound;
    auto data = prefetcher.getRangeData(
        for_top_k_bound && column.top_k_dictionary_page_prefetch ? column.top_k_dictionary_page_prefetch : column.dictionary_page_prefetch);
    const char * data_ptr = data.data();
    const char * data_end = data.data() + data.size();
    auto [header, page_data] = decodeAndCheckPageHeader(data_ptr, data_end);

    if (header.type != parq::PageType::DICTIONARY_PAGE)
    {
        if (column.meta->meta_data.__isset.dictionary_page_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected dictionary page type: {}", thriftToString(header.type));

        /// Parquet metadata didn't specifically say that this byte range is a dictionary page.
        return false;
    }

    /// Dictionary-filter pruning path: bound the decoded dictionary size *before* it is decoded and
    /// used, and reserve it live so several row groups pruning in parallel cannot collectively overshoot
    /// the watermark. `columnChunkCanUseDictionaryFilter` only limits the compressed on-disk dictionary
    /// page (`dictionary_filter_limit_bytes`, 1 MiB by default); a highly compressible dictionary can
    /// still decompress to many times that. On the pruning path (`Dictionary` stage)
    /// `reservation` is a live handle on the shared stage budget - the reader's memory high watermark
    /// minus what the stage already holds (the decoded dictionaries and value sets other row groups are
    /// holding right now, plus this batch's not-yet-flushed pruning memory; see
    /// `ReadManager::pruningMemoryReservation` and `PruningMemoryReservation`). We reserve the decoded
    /// footprint against it before decoding, so a dictionary that would push the pruning stage past the
    /// watermark is rejected before `Dictionary::decode` allocates anything and the caller falls back to
    /// a full scan (a missed optimization, never a wrong result). The complementary cap on the decoded
    /// value set built from the dictionary lives in `hashDictionaryValues`. A default (unbounded)
    /// reservation means the data-read path, where the dictionary is decoded lazily and throttled by the
    /// normal column-data memory accounting.
    bool bounded = reservation.isBounded();
    size_t reserved_bytes = 0;
    if (bounded)
    {
        /// Worst-case pre-decode gate. `Dictionary::decode` allocates per-entry state *on top of* the
        /// decompressed page bytes - a `StringPlain` offsets array, or a fully decoded `col` for types
        /// that need conversion - so the true footprint can be several times the page payload (e.g. a
        /// bit-packed dictionary decoded into a wider column). `Dictionary::decodedFootprintUpperBound`
        /// predicts that footprint from the page header before anything is allocated, so an oversized
        /// dictionary is rejected *before* `decode` transiently materializes it, and the pruning path
        /// never overshoots the budget even momentarily. If it does not fit, skip it and let the caller
        /// fall back to a full scan; the dictionary is re-decoded later, unbounded and throttled, on the
        /// data-read path if the column is actually read.
        if (header.compressed_page_size < 0 || header.uncompressed_page_size < 0
            || header.dictionary_page_header.num_values < 0
            || !isValidThriftEnum(column.meta->meta_data.codec, parq::_CompressionCodec_VALUES_TO_NAMES))
            return false; /// Malformed header sizes or codec; the data-read path (unbounded) surfaces the error.
        /// The size of the payload `Dictionary::decode` will see, which is what the bound is about:
        /// `decodeDictionaryPageImpl` decompresses a compressed chunk into a `decompressed_buf` of
        /// exactly `uncompressed_page_size` bytes, while for an `UNCOMPRESSED` chunk it points the
        /// dictionary straight at the first `compressed_page_size` prefetched bytes. Never the larger
        /// of the two: the compressed frame is held by `dictionary_page_prefetch` and is already
        /// charged to the pruning stage, so charging it here as well would double-count it and make a
        /// row group whose decoded dictionary fits the budget fall back to a full scan. A codec is
        /// free to expand an incompressible page (`compressed_page_size > uncompressed_page_size`),
        /// and our own writer does not fall back to `UNCOMPRESSED` when it does.
        size_t page_bytes = column.meta->meta_data.codec == parq::CompressionCodec::UNCOMPRESSED
            ? size_t(header.compressed_page_size)
            : size_t(header.uncompressed_page_size);
        reserved_bytes = Dictionary::decodedFootprintUpperBound(
            column.meta->meta_data.codec, header.dictionary_page_header.encoding, column_info.decoder,
            size_t(header.dictionary_page_header.num_values), page_bytes, *column_info.decoded_type,
            build_string_value_filter_mask && column_info.string_value_filter != nullptr && column_info.string_value_filter->isEnabled());
        if (!reservation.tryReserve(reserved_bytes))
            return false;
    }

    /// Release the reservation on every early-out below; only the successful path keeps the actual
    /// decoded footprint reserved (reduced from the predicted upper bound) and hands it to the caller
    /// via `*held_reserved_bytes`, to be released in `ReadManager::clearColumnChunk`.
    bool committed = false;
    SCOPE_EXIT({ if (bounded && !committed) reservation.release(reserved_bytes); });

    try
    {
        decodeDictionaryPageImpl(header, page_data, column, column_info, build_string_value_filter_mask);
    }
    catch (...)
    {
        /// `decodeDictionaryPageImpl` can throw after it has already allocated into
        /// `column.dictionary` (the decompression buffer, offsets, a partially decoded `col`).
        /// Free those buffers while the reservation is still held, so the shared pruning budget
        /// never undercounts live memory: the SCOPE_EXIT above releases `reserved_bytes` during
        /// unwinding, and other pruning tasks may keep running and reserving until the exception
        /// is published after the batch unwinds (see `ReadManager::runBatchOfTasks`).
        column.dictionary.reset();
        throw;
    }

    if (bounded)
    {
        /// `decodedFootprintUpperBound` is a true upper bound on the memory actually held
        /// (`Dictionary::allocatedBytes`), because it accounts for the `PODArray` capacity rounding and
        /// padding on top of the logical sizes (see the helper). Reconcile the live reservation down to
        /// the real footprint so the amount charged to the shared budget matches what was really
        /// allocated: normally the dictionary is smaller than predicted and we release the difference.
        /// The grow branch is a defensive backstop in case the prediction ever drifts below the real
        /// footprint: reserve the extra and fall back to a full scan if it no longer fits the budget.
        size_t actual_bytes = column.dictionary.allocatedBytes();
        if (actual_bytes > reserved_bytes)
        {
            if (!reservation.tryReserve(actual_bytes - reserved_bytes))
            {
                /// Does not fit the remaining budget: drop the dictionary and let the caller fall back to
                /// a full scan. The `reserved_bytes` reserved before decoding are freed by the SCOPE_EXIT.
                column.dictionary.reset();
                return false;
            }
        }
        else
        {
            reservation.release(reserved_bytes - actual_bytes);
        }
        /// Now holding exactly `actual_bytes`; hand it to the caller to release in `clearColumnChunk`.
        reserved_bytes = actual_bytes;
        if (held_reserved_bytes)
            *held_reserved_bytes = actual_bytes;
    }

    committed = true;
    return true;
}

void Reader::decodeDictionaryPageImpl(
    const parq::PageHeader & header, std::span<const char> data, ColumnChunk & column, const PrimitiveColumnInfo & column_info,
    bool build_string_value_filter_mask)
{
    chassert(header.type == parq::PageType::DICTIONARY_PAGE);

    size_t compressed_page_size = size_t(header.compressed_page_size);
    if (header.compressed_page_size < 0 || compressed_page_size > data.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Dictionary page size out of bounds: {} > {}", header.compressed_page_size, data.size());
    data = data.subspan(0, size_t(header.compressed_page_size));

    checkThriftEnum(column.meta->meta_data.codec, parq::_CompressionCodec_VALUES_TO_NAMES, "compression codec");
    auto codec = column.meta->meta_data.codec;
    if (codec != parq::CompressionCodec::UNCOMPRESSED)
    {
        if (header.uncompressed_page_size < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative uncompressed dictionary page size");
        size_t uncompressed_size = size_t(header.uncompressed_page_size);
        auto & buf = column.dictionary.decompressed_buf;
        buf.resize(uncompressed_size);
        decompress(data.data(), data.size(), buf.size(), codec, buf.data());
        data = std::span(buf.data(), buf.size());
    }

    /// Signed i32 from the thrift header; a negative count would sign-extend to a huge size_t and
    /// drive a huge `reserve`/`resize` inside Dictionary::decode.
    if (header.dictionary_page_header.num_values < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Negative number of values in dictionary page");
    column.dictionary.decode(header.dictionary_page_header.encoding, column_info.decoder, size_t(header.dictionary_page_header.num_values), data, *column_info.decoded_type);

    /// Check the string filter from PREWHERE once per dictionary entry: the rows referencing
    /// non-matching entries then materialize empty strings without copying the data.
    /// Once the shared filter has disabled itself (it turned out to be non-selective), the mask
    /// would never be consulted, so do not pay for the dictionary scan and the mask allocation.
    /// The mask is used only for the non-null rows, so nulls must not be credited with skipped bytes.
    /// If the column is read for a later `PREWHERE` step, the earlier steps may have already filtered out
    /// most rows, and the mask is consulted only for the rows that passed them. Their number is not known
    /// when the dictionary is decoded (it is shared by all row subgroups), so do not credit the mask with
    /// the rows of the column chunk at all, only with one row per entry.
    if (build_string_value_filter_mask && column_info.string_value_filter && column_info.string_value_filter->isEnabled())
    {
        Int64 non_null_values = 0;
        if (column_info.first_step_to_calculate == 1)
        {
            const auto & meta_data = column.meta->meta_data;
            non_null_values = std::max<Int64>(0, meta_data.num_values);
            if (meta_data.statistics.__isset.null_count)
                non_null_values -= std::clamp<Int64>(meta_data.statistics.null_count, 0, non_null_values);
        }
        column.dictionary.buildStringValueFilterMask(*column_info.string_value_filter, size_t(non_null_values));
    }
}

NO_SANITIZE_UNSIGNED_OVERFLOW
bool Reader::BloomFilterLookup::findAnyHash(const VectorWithMemoryTracking<uint64_t> & hashes)
{
    probed = true;
    bool res = probe(hashes);
    found |= res;
    return res;
}

bool Reader::BloomFilterLookup::probe(const VectorWithMemoryTracking<uint64_t> & hashes)
{
    size_t num_blocks = size_t(column.bloom_filter_header.numBytes) / 32;
    for (size_t h : hashes)
    {
        size_t block_idx = ((h >> 32) * num_blocks) >> 32;
        auto it = std::partition_point(column.bloom_filter_blocks.begin(), column.bloom_filter_blocks.end(), [&](const BloomFilterBlock & block) { return block.block_idx < block_idx; });
        /// This value's block was not prefetched. That happens for values from an `IN` set larger than
        /// `bloom_filter_max_set_size`: such sets are hashed only for the exact dictionary filter and
        /// deliberately kept out of `bloom_filter_hashes` (see prepareBloomFilterCondition), so probing
        /// them here would read one filter block per value for little benefit. A bloom filter can only
        /// ever rule a value out, so a value we did not probe must be treated as possibly present.
        if (it == column.bloom_filter_blocks.end() || it->block_idx != block_idx)
            return true;

        auto data = prefetcher.getRangeData(it->prefetch);

        /// https://parquet.apache.org/docs/file-format/bloomfilter/
        static constexpr UInt32 salt[8] = {0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU, 0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};
        bool miss = false;
        for (size_t i = 0; i < 8; ++i)
        {
            size_t bit_idx = common::mulIgnoreOverflow(UInt32(h), salt[i]) >> 27;
            UInt32 word = unalignedLoadLittleEndian<UInt32>(data.data() + i * 4);
            if (!(word & (1u << bit_idx)))
            {
                miss = true;
                break;
            }
        }
        if (!miss)
            return true;
    }
    return false;
}

bool Reader::columnChunkCanUseDictionaryFilter(const parq::ColumnChunk & column_meta) const
{
    if (options.dictionary_filter_limit_bytes == 0)
        return false;
    /// We deliberately require a declared `dictionary_page_offset`. Some legacy writers omit it and
    /// point `data_page_offset` at the dictionary page instead (the "undeclared dictionary page"
    /// shape handled in `initializeDataPage`); dictionary filtering stays disabled for those files.
    /// Determining the dictionary page's byte range in that shape needs the offset index (its page
    /// locations), which is not available at this pruning stage, and such files also typically lack
    /// the `encoding_stats` that this check requires below. The cost of the limitation is only a
    /// missed optimization (a full row-group scan), never a wrong result.
    if (!column_meta.meta_data.__isset.dictionary_page_offset)
        return false;
    size_t dict_page_length = getDictionaryPageLength(column_meta);
    /// The limit is the maximum dictionary page size for which pruning applies, so the boundary is
    /// inclusive: a dictionary page of exactly `dictionary_filter_limit_bytes` is still eligible.
    if (dict_page_length > options.dictionary_filter_limit_bytes)
        return false;
    /// We can only use the dictionary if it holds the complete set of column values, i.e. all data
    /// pages are dictionary-encoded. Without encoding stats we can't tell, so we don't risk it.
    if (!column_meta.meta_data.__isset.encoding_stats)
        return false;
    /// Require positive proof, not just the absence of a contradiction: there must be at least one
    /// non-empty data page and every non-empty data page must use a dictionary encoding. A present
    /// but incomplete list (empty, or describing only the dictionary page and no data pages) does
    /// not prove anything - the column chunk could still contain plain data pages whose values are
    /// not in the dictionary, and pruning from such an incomplete value set would silently drop
    /// matching rows. Empty data pages (count == 0) carry no values, so their encoding is irrelevant.
    bool has_dictionary_data_page = false;
    for (const parq::PageEncodingStats & s : column_meta.meta_data.encoding_stats)
    {
        /// An empty entry (`count == 0`) describes no pages, so nothing about it - neither its
        /// `page_type` nor its `encoding` - is relevant to eligibility. Skip it before validating those
        /// Thrift enums, otherwise a garbage enum value on an advisory empty entry would turn a file
        /// that reads fine (with a full scan) into a hard `INCORRECT_DATA` failure under the default-on
        /// dictionary filter. A negative count is corrupted metadata, but `encoding_stats` is only
        /// advisory input to this eligibility check, so it must not fail the whole read either: like
        /// the unrecognized enum values below, it just makes the chunk ineligible for the optimization.
        if (s.count < 0)
            return false;
        if (s.count == 0)
            continue;
        /// The remaining fields come from Thrift metadata, so a malformed file can carry out-of-range
        /// enum values just like `PageHeader` can. Unlike `PageHeader` (which we must decode to read the
        /// page itself), `encoding_stats` is only advisory input to this optimization's eligibility
        /// check - the page stream may still be perfectly readable via a full scan even if this metadata
        /// is garbage. So an unrecognized value here must not throw and fail the whole read; it should
        /// just make the chunk ineligible for the optimization, the same way a missing `encoding_stats`
        /// does. We read the underlying integer via `memcpy` (in `isValidThriftEnum`), avoiding the
        /// `-fsanitize=enum` undefined behavior of loading an out-of-range enumerator.
        if (!isValidThriftEnum(s.page_type, parq::_PageType_VALUES_TO_NAMES))
            return false;
        if (s.page_type != parq::PageType::DATA_PAGE && s.page_type != parq::PageType::DATA_PAGE_V2)
            continue;
        if (!isValidThriftEnum(s.encoding, parq::_Encoding_VALUES_TO_NAMES))
            return false;
        if (s.encoding != parq::Encoding::PLAIN_DICTIONARY && s.encoding != parq::Encoding::RLE_DICTIONARY)
            return false;
        has_dictionary_data_page = true;
    }
    return has_dictionary_data_page;
}

/// The value set of one column chunk's dictionary, prepared for lookups: the hashes of all
/// dictionary values, sorted lazily (see `containsAny`). `default_value_hash` stands for the values the
/// dictionary does not hold: nulls decoded as the type's default under `input_format_null_as_default`
/// (see `hashDictionaryValues`). It is kept out of `hashes` so the vector stays exactly the
/// allocation `parquetTryHashColumn` made, which the pruning-memory reservation accounts for;
/// appending would regrow the vector geometrically past the reserved amount.
struct DictionaryValueHashes
{
    VectorWithMemoryTracking<UInt64> hashes;
    std::optional<UInt64> default_value_hash;
    bool sorted = false;
    size_t scanned_probes = 0;

    /// Whether any of `probes` is among the dictionary's values.
    /// `only_atom`: no other atom of the condition probes this column chunk.
    /// Sorting costs about log2(n) scans, so the first max(8, log2(n)) probes scan the unsorted `hashes`.
    ///
    /// For a sorted probe sequence - which is what `KeyCondition::BloomFilterData::makeHashes` produces -
    /// this is an intersection of two sorted sequences rather than a sequence of independent binary
    /// searches: every probe continues where the previous one stopped. A handful of query constants
    /// then costs a binary search each, while a large probe set degrades to a linear merge of the two
    /// sequences instead of `probes.size()` full-height searches over the whole vector. That matters
    /// because a probe set is not always small: `prepareBloomFilterCondition` deliberately keeps
    /// hashing `IN` sets that are over the bloom filter's cap, so that the exact dictionary filter can
    /// still prune them, which means `findAnyHash` can be called with thousands of probes for one
    /// column chunk.
    bool containsAny(const VectorWithMemoryTracking<UInt64> & probes, bool only_atom)
    {
        chassert(std::is_sorted(probes.begin(), probes.end()));
        if (default_value_hash && std::binary_search(probes.begin(), probes.end(), *default_value_hash))
            return true;

        const size_t max_scanned_probes = std::max<size_t>(8, static_cast<size_t>(std::bit_width(hashes.size())));

        /// Searching the probes for each dictionary value needs no sort; several atoms on one column share one sort instead.
        if (probes.size() > hashes.size() || (only_atom && probes.size() > max_scanned_probes))
        {
            for (UInt64 hash : hashes)
                if (std::binary_search(probes.begin(), probes.end(), hash))
                    return true;
            return false;
        }

        if (!sorted)
        {
            if (scanned_probes + probes.size() <= max_scanned_probes)
            {
                scanned_probes += probes.size();
                for (UInt64 probe : probes)
                    if (std::find(hashes.begin(), hashes.end(), probe) != hashes.end())
                        return true;
                return false;
            }
            std::sort(hashes.begin(), hashes.end());
            sorted = true;
        }

        auto it = hashes.begin();
        UInt64 previous_probe = 0;
        for (UInt64 probe : probes)
        {
            if (probe < previous_probe)
                it = hashes.begin();
            previous_probe = probe;
            it = std::lower_bound(it, hashes.end(), probe);
            /// `it` at the end means no dictionary value is >= this probe: every later probe that is
            /// not smaller searches an empty range, and a smaller one restarts from the beginning.
            if (it != hashes.end() && *it == probe)
                return true;
        }
        return false;
    }
};

static MutableColumnPtr materializeDictionary(Dictionary & dictionary, const IDataType & type)
{
    auto indexes = ColumnUInt32::create(dictionary.count);
    iota(indexes->getData().data(), indexes->getData().size(), UInt32(0));
    auto values = type.createColumn();
    values->reserve(dictionary.count);
    /// One entry per distinct value says nothing about scan frequency, so it must not feed `StringValueFilter` statistics.
    dictionary.index(*indexes, *values, /*use_string_value_filter*/ false);
    return values;
}

/// Hash all values of an already-decoded dictionary the same way query constants are hashed for
/// bloom filters, so the two can be compared. Returns nullopt if the values can't be hashed (in
/// which case the dictionary can't be used for filtering).
static std::optional<DictionaryValueHashes> hashDictionaryValues(
    const parq::FileMetaData & file_metadata, const ReadOptions & options,
    Reader::ColumnChunk & column, const Reader::PrimitiveColumnInfo & column_info, const IDataType & output_block_type,
    const PruningMemoryReservation & reservation, size_t & held_pruning_bytes)
{
    held_pruning_bytes = 0;
    chassert(column.dictionary.isInitialized());
    size_t count = column.dictionary.count;

    /// The eligibility check in `columnChunkCanUseDictionaryFilter` bounds only the *compressed*
    /// on-disk dictionary page (`dictionary_filter_limit_bytes`, 1 MiB by default), not the decoded
    /// value set we are about to build here. A highly compressible dictionary can stay under that
    /// limit yet decode to many times more, and constructing the value set below (a materialized
    /// column of all values and a vector of their hashes) then allocates that much transient
    /// memory - potentially for several row groups in parallel during pruning. Charge it to
    /// the shared pruning-stage budget (`reservation`): the reader's memory high watermark minus what
    /// the pruning stage already holds - the decoded dictionaries charged in `ReadManager::runTask`,
    /// plus the value sets already reserved by other dictionary lookups, whether earlier in this same
    /// row-group filter evaluation or concurrently on another worker thread. Because the reservation is
    /// held live in the shared `Dictionary` stage counter (see
    /// `PruningMemoryReservation`), neither a predicate over several dictionary-filtered columns nor
    /// several row groups pruning in parallel can let each value set use the full budget and
    /// collectively overshoot the watermark. If the reservation would exceed the budget, skip the
    /// optimization and fall back to a full scan (reported as "can't rule out a match", the same as an
    /// unhashable type below). The watermark scales down automatically when the query has little memory
    /// to spare (see FormatFactory). This is the decoded-value-set cap the compressed-page limit alone
    /// cannot provide; the decoded dictionary *page* itself is capped against the same budget before it
    /// is used, in `decodeDictionaryPage` on the pruning path.
    /// `estimated_value_set_bytes` must be an upper bound on the peak transient memory allocated below,
    /// so that once the reservation succeeds the value set is guaranteed to stay within budget while it
    /// is built. The `hashes` vector (allocated at exactly `count` capacity by `parquetTryHashColumn`, so
    /// exactly `count * sizeof(UInt64)`) is always built in place (and sorted in place, if at all); the
    /// hashing itself allocates nothing on top - `parquetTryHashColumn` hashes string values in place
    /// from the column's buffers rather than copying each into a `Field` scratch string, and every other
    /// hashable type is stored inline in `Field`. When
    /// the dictionary is not already an `IColumn` (FixedSize / StringPlain modes) the values are first
    /// materialized into a fresh column of `count` values plus an identity `indexes` vector: a
    /// `ColumnString` there reserves only its UInt64 offsets (exactly, via `reserve_exact`) and grows
    /// its `chars` buffer geometrically (up to ~2x the final size) as `insertData` appends, so count
    /// twice the *exact total* value bytes for the payload plus a UInt64 per-value offset. The total
    /// must not be derived from `getAverageValueSize`: flooring its fractional mean and multiplying
    /// back by `count` understates a mixed-length string dictionary by up to `count` bytes. The
    /// `Mode::Column` path hashes the already-decoded (and already-charged) column in place, so it
    /// needs none of the materialization terms.
    size_t per_value_bytes = sizeof(UInt64);    /// `hashes` vector
    size_t materialized_payload_bytes = 0;
    if (column.dictionary.mode != Dictionary::Mode::Column)
    {
        /// Exact total value bytes of the dictionary: `StringPlain` stores each value with a 4-byte
        /// length prefix in `data`, fixed-size modes store `value_size` bytes per value.
        size_t total_value_bytes = column.dictionary.mode == Dictionary::Mode::StringPlain
            ? column.dictionary.data.size() - 4 * count
            : count * column.dictionary.value_size;
        materialized_payload_bytes = 2 * total_value_bytes;    /// materialized column payload, incl. geometric chars growth
        per_value_bytes +=
            sizeof(UInt64)      /// materialized `ColumnString` offsets (0 for fixed types; counted conservatively)
            + sizeof(UInt32);   /// identity `indexes`
    }
    size_t estimated_value_set_bytes = count * per_value_bytes + materialized_payload_bytes;
    /// Reserve the peak footprint before allocating anything. If it does not fit, skip pruning.
    if (!reservation.tryReserve(estimated_value_set_bytes))
        return std::nullopt;
    /// Release the whole reservation on every early-out below; only the successful path keeps the
    /// persistent part reserved (reduced to the actual `hashes` buffer) and hands it to the caller
    /// via `held_pruning_bytes` (see `DictionaryLookup`, which releases it when the value set is freed).
    bool committed = false;
    SCOPE_EXIT({ if (!committed) reservation.release(estimated_value_set_bytes); });

    /// Hash the dictionary values the same way query constants are hashed (see prepareBloomFilterCondition).
    const parq::SchemaElement & schema_element = getSchemaElement(file_metadata, column_info);
    std::optional<VectorWithMemoryTracking<uint64_t>> hashes;
    if (column.dictionary.mode == Dictionary::Mode::Column)
    {
        /// The values already exist as a decoded column (built from `column_info.decoded_type`, same
        /// as `values` below), so hash it in place instead of materializing an identical second copy.
        hashes = parquetTryHashColumn(column.dictionary.col.get(), schema_element);
    }
    else
    {
        /// FixedSize / StringPlain dictionaries hold raw bytes rather than an `IColumn`, so we must
        /// materialize the values into a column of the decoded type before hashing.
        hashes = parquetTryHashColumn(materializeDictionary(column.dictionary, *column_info.decoded_type).get(), schema_element);
    }
    if (!hashes.has_value())
        return std::nullopt;

    DictionaryValueHashes value_hashes;
    value_hashes.hashes = std::move(*hashes);
    hashes.reset();
    /// The vector is searched in place (see `DictionaryValueHashes::containsAny`), which needs no extra
    /// memory, unlike a hash table of the values, whose buffer (a power-of-two sized to a maximum fill
    /// factor of 0.5) would hold up to ~4 cells per value on top of this vector - several times the
    /// footprint for a value set that is built once per column chunk and probed a handful of times.

    /// The dictionary holds only the non-null values of the column chunk, so we must account for how
    /// nulls are read into the output, mirroring the conservative null handling of the min/max path in
    /// `adjustRangeFromIndexIfNeeded`.
    bool nullable = column_info.levels.back().def > 0;
    bool can_be_null = !column.meta->meta_data.statistics.__isset.null_count
        || column.meta->meta_data.statistics.null_count != 0;
    if (nullable && can_be_null && !column_info.output_nullable)
    {
        if (options.format.null_as_default)
        {
            /// Under `input_format_null_as_default`, null values are decoded as the requested type's default
            /// value, which is not in the dictionary; without accounting for it we'd wrongly skip a
            /// row group whose nulls match the queried default (e.g. `WHERE x = 0` over an optional
            /// column read as non-nullable `UInt64`). So add the default value's hash.
            auto default_hash = parquetTryHashField(output_block_type.getDefault(), schema_element);
            /// If the default value can't be hashed, we can't rule out a match.
            if (!default_hash.has_value())
                return std::nullopt;
            value_hashes.default_value_hash = default_hash;
        }
        else
        {
            /// Reading a null into a non-nullable column raises `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN`
            /// during decoding. Skipping the row group would suppress that error and change the query
            /// result, so we must not prune: report that we can't rule out a match.
            return std::nullopt;
        }
    }

    /// The value set is kept alive (in its `DictionaryLookup`) until this whole row-group filter
    /// evaluation finishes, so keep its persistent footprint - the `hashes` buffer - reserved
    /// against the shared budget and hand the amount to the caller to release when the value set is
    /// freed. The transient `indexes`/`values` allocations were already freed by leaving their scope
    /// above, so release that part of the reservation now: a second dictionary-filtered column, or
    /// another row group pruning in parallel, then sees only the persistent part still held, keeping
    /// the combined footprint within the watermark without over-reserving for the transients. The
    /// estimate above covers the buffer exactly (`parquetTryHashColumn` reserves exactly `count`
    /// elements); the grow branch is a defensive backstop (mirroring `decodeDictionaryPage`) in case
    /// the two ever drift apart, falling back to a full scan if the correction no longer fits the
    /// budget.
    /// The vector must be exactly what `parquetTryHashColumn` allocated: the default value hash above
    /// is kept in a separate field precisely so that nothing is appended here, which would grow the
    /// vector geometrically past the reservation (and, for a dictionary whose reservation is nothing
    /// but the vector - the `Mode::Column` path - past the whole budget).
    chassert(value_hashes.hashes.size() == count);
    size_t persistent_bytes = value_hashes.hashes.capacity() * sizeof(UInt64);
    if (persistent_bytes > estimated_value_set_bytes)
    {
        if (!reservation.tryReserve(persistent_bytes - estimated_value_set_bytes))
            return std::nullopt;
    }
    else
    {
        reservation.release(estimated_value_set_bytes - persistent_bytes);
    }
    held_pruning_bytes = persistent_bytes;
    committed = true;

    return value_hashes;
}

struct Reader::DictionaryLookup : public KeyCondition::BloomFilter
{
    Reader & reader;
    ColumnChunk & column;
    const PrimitiveColumnInfo & column_info;
    /// The budget shared by every dictionary lookup in one `applyBloomAndDictionaryFilters` call and,
    /// through its shared stage counter, by every row group pruning in parallel. Each built value set's
    /// persistent footprint is charged here (in `hashDictionaryValues`) and released when this lookup is
    /// destroyed (at the end of the evaluation).
    PruningMemoryReservation reservation;
    size_t reserved_bytes = 0;

    bool computed = false;
    std::optional<DictionaryValueHashes> value_hashes;

    /// Bloom filter of the same column chunk, kept as a fallback for when the exact dictionary value set
    /// can't be built within the pruning memory budget (see `hashDictionaryValues`). Without it such a
    /// chunk would be read in full even though its bloom filter could rule it out. Null when the chunk
    /// has no bloom filter (see `initializePrefetches`).
    std::unique_ptr<BloomFilterLookup> bloom_fallback;

    DictionaryLookup(Reader & reader_, ColumnChunk & column_, const PrimitiveColumnInfo & column_info_, PruningMemoryReservation reservation_)
        : reader(reader_), column(column_), column_info(column_info_), reservation(reservation_) {}

    ~DictionaryLookup() override
    {
        /// Free the value set before releasing the reservation that covers it, so a concurrent pruning
        /// task never observes this budget as free while `value_hashes` is still allocated (members are
        /// destroyed only after this body runs, so the release must clear it explicitly first).
        value_hashes.reset();
        reservation.release(reserved_bytes);
    }

    bool findAnyHash(const VectorWithMemoryTracking<uint64_t> & hashes) override;
};

bool Reader::DictionaryLookup::findAnyHash(const VectorWithMemoryTracking<uint64_t> & hashes)
{
    if (!computed)
    {
        value_hashes = hashDictionaryValues(
            reader.file_metadata(), reader.options, column, column_info,
            *reader.extended_sample_block_data_types.at(column_info.idx_in_output_block), reservation, reserved_bytes);
        computed = true;
    }
    /// If the dictionary values couldn't be hashed (e.g. the value set didn't fit the pruning budget),
    /// fall back to the column chunk's bloom filter if it has one; otherwise we can't rule out a match.
    if (!value_hashes.has_value())
        return bloom_fallback ? bloom_fallback->findAnyHash(hashes) : true;
    return value_hashes->containsAny(hashes, /*only_atom=*/ column_info.hash_filter_atoms <= 1);
}

bool Reader::applyBloomFilters(RowGroup & row_group)
{
    KeyCondition::ColumnIndexToBloomFilter filter_map;
    VectorWithMemoryTracking<std::pair<ColumnChunk *, const BloomFilterLookup *>> lookups;
    for (size_t i = 0; i < row_group.columns.size(); ++i)
    {
        ColumnChunk & column = row_group.columns[i];
        /// Same condition as the `else if` bloom branch of `applyBloomAndDictionaryFilters`, including
        /// the chunks whose blocks were not prefetched - `findAnyHash` reports those as possibly
        /// present, which is what a bloom filter with no blocks to probe has to say.
        if (column.use_bloom_filter)
        {
            auto lookup = std::make_unique<BloomFilterLookup>(prefetcher, column);
            const BloomFilterLookup * lookup_ptr = lookup.get();
            if (filter_map.emplace(primitive_columns[i].idx_in_output_block, std::move(lookup)).second)
                lookups.emplace_back(&column, lookup_ptr);
        }
    }
    if (!bloom_filter_condition->checkInHyperrectangle(
            row_group.hyperrectangle, extended_sample_block_data_types, filter_map, nullptr,
            &row_group.bounds_may_hide_nan).can_be_true)
        return false;

    /// The row group survives, but some branch of the condition may already be dead: in `a = 1 OR b = 2`
    /// the bloom filter of `a` can prove `a = 1` false while `b = 2` stays unresolved. The exact
    /// dictionary filter of `a` would only confirm the miss for every atom its bloom filter ruled out,
    /// so reading its dictionary page is wasted. Let the next pass use `a`'s bloom filter instead; the
    /// result of the condition stays the same, because the bloom filter answers no worse than the
    /// dictionary would for each atom it was asked about.
    for (const auto & [column, lookup] : lookups)
        if (column->use_dictionary_filter && lookup->probed && !lookup->found)
            column->use_dictionary_filter = false;
    return true;
}

bool Reader::applyBloomAndDictionaryFilters(RowGroup & row_group, PruningMemoryReservation reservation)
{
    /// A single budget shared by every dictionary lookup in this row-group filter evaluation, and -
    /// because it charges the shared `Dictionary` stage counter - by every row group
    /// pruning in parallel on other worker threads. Each lookup's value set stays alive (in its
    /// `DictionaryLookup`) until the evaluation finishes, so without shared accounting a predicate over
    /// several dictionary-filtered columns, or several concurrent row groups, would let each value set
    /// use the full budget and collectively overshoot the watermark. Copied into each `DictionaryLookup`
    /// (all copies point at the same atomic stage counter); watermark 0 means unbounded (see
    /// `ReadManager::pruningMemoryReservation` and `PruningMemoryReservation`).
    KeyCondition::ColumnIndexToBloomFilter filter_map;
    for (size_t i = 0; i < row_group.columns.size(); ++i)
    {
        ColumnChunk & column = row_group.columns[i];
        /// The exact dictionary filter takes precedence over the bloom filter. Both can be set for the
        /// same column chunk (see initializePrefetches): the bloom filter is then kept only as a runtime
        /// fallback for when the dictionary path declines because its value set does not fit the pruning
        /// memory budget. `decodeDictionaryPage` failing earlier (in `ReadManager::runTask`) clears
        /// `use_dictionary_filter`, so that case is handled by the `else if` bloom branch below.
        /// This runs only on the row groups `applyBloomFilters` did not already rule out, so preferring
        /// the dictionary here costs nothing: such a row group is going to be read anyway - which needs
        /// the dictionary page regardless - unless the dictionary rules it out exactly, which is
        /// precisely a bloom filter false positive.
        if (column.use_dictionary_filter)
        {
            auto lookup = std::make_unique<DictionaryLookup>(*this, column, primitive_columns[i], reservation);
            if (column.use_bloom_filter && !column.bloom_filter_blocks.empty())
                lookup->bloom_fallback = std::make_unique<BloomFilterLookup>(prefetcher, column);
            filter_map.emplace(primitive_columns[i].idx_in_output_block, std::move(lookup));
        }
        else if (column.use_bloom_filter)
            filter_map.emplace(
                primitive_columns[i].idx_in_output_block,
                std::make_unique<BloomFilterLookup>(prefetcher, column));
    }
    /// We use both the min/max statistics and bloom/dictionary filters. For the case where condition
    /// has something like `x < 42 OR y = 1337`, where `x < 42` is ruled out by min/max, and
    /// `y = 1337` is ruled out by the filter.
    /// (I'm guessing this hardly ever comes up in practice, but it was easy enough to support.)
    return bloom_filter_condition->checkInHyperrectangle(
        row_group.hyperrectangle, extended_sample_block_data_types, filter_map, nullptr,
        &row_group.bounds_may_hide_nan).can_be_true;
}

void Reader::applyColumnIndex(ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowGroup & row_group)
{
    try
    {
        chassert(column.use_column_index);
        const bool is_top_k_column = top_k_page_skip && &column_info == &primitive_columns[*top_k_primitive_idx];
        chassert(!column_info.column_index_conditions.empty() || is_top_k_column);

        auto data = column.kept_column_index ? std::span<const char>(*column.kept_column_index)
                                             : prefetcher.getRangeData(column.column_index_prefetch);
        parq::ColumnIndex column_index;
        deserializeThriftStruct(column_index, data.data(), data.size());

        size_t num_pages = column.offset_index.page_locations.size();
        if (column_index.min_values.size() != num_pages || column_index.max_values.size() != num_pages ||
            (column_index.null_pages.size() != num_pages && !column_index.null_pages.empty()) ||
            (column_index.__isset.null_counts && column_index.null_counts.size() != num_pages) ||
            (column_index.__isset.nan_counts && column_index.nan_counts.size() != num_pages))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected number of pages: {} null_pages, {} null_counts, {} nan_counts, {} min_values, {} max_values, {} pages in offset index", column_index.null_pages.size(), column_index.null_counts.size(), column_index.nan_counts.size(), column_index.min_values.size(), column_index.max_values.size(), num_pages);

        if (max_read_column_indexes_bytes && !column.kept_column_index)
        {
            size_t bytes = KeptOffsetIndexes::entryBytes(data);
            std::lock_guard lock(read_offset_indexes_mutex);
            if (read_column_indexes_bytes + bytes <= max_read_column_indexes_bytes)
            {
                read_offset_indexes.push_back(
                    {.row_group_idx = row_group.row_group_idx,
                     .column_idx = column_info.column_idx,
                     .column_index = std::make_shared<const StringWithMemoryTracking>(data.data(), data.size())});
                read_column_indexes_bytes += bytes;
            }
        }

        /// The Range must be in terms of the type that checkInHyperrectangle compares it
        /// against, which may differ from decoded_type - see cast_stats_to_output_type.
        const IDataType & output_block_type = *extended_sample_block_data_types.at(column_info.idx_in_output_block);

        Hyperrectangle hyperrectangle(extended_sample_block.columns(), Range::createWholeUniverse());
        VectorWithMemoryTracking<UInt8> bounds_may_hide_nan(extended_sample_block.columns(), 0);
        size_t prev_row_idx = 0; // start of the latest range of rows that pass filter
        size_t pruned_pages = 0;
        size_t pruned_pages_by_join_runtime_filter = 0;

        /// TopN: a page whose sort column minimum (ascending) or maximum (descending) is beyond the threshold holds no row of the result.
        const ITopKThresholdTracker * top_k_tracker = is_top_k_column && format_filter_info->top_k_filter->threshold_tracker->isSet()
            ? format_filter_info->top_k_filter->threshold_tracker.get()
            : nullptr;
        const bool top_k_ascending = top_k_tracker && top_k_tracker->getDirection() == 1;
        const bool nullable_column = column_info.levels.back().def > 0;
        size_t pruned_pages_by_top_k = 0;

        for (size_t page_idx = 0; page_idx < num_pages; ++page_idx)
        {
            Range & range = hyperrectangle[column_info.idx_in_output_block];
            range = Range::createWholeUniverse();
            bounds_may_hide_nan[column_info.idx_in_output_block] = 0;

            const auto start_row = column.offset_index.page_locations[page_idx].first_row_index;
            const auto end_row = page_idx + 1 < num_pages
                ? column.offset_index.page_locations[page_idx + 1].first_row_index
                : row_group.meta->num_rows;
            chassert(end_row > start_row); // validated in decodeOffsetIndex

            bool always_null = !column_index.null_pages.empty() && column_index.null_pages[page_idx];
            bool can_be_null = !column_index.__isset.null_counts || column_index.null_counts[page_idx] != 0;

            /// Polars before 2.1 can mark a page containing NaN as all NULL despite fewer NULLs than rows.
            /// Neither the flag nor the bounds are reliable for this page.
            if (always_null && column_index.__isset.null_counts
                && column_index.null_counts[page_idx] < end_row - start_row)
                continue;

            bounds_may_hide_nan[column_info.idx_in_output_block] = !(nullable_column && always_null)
                && typeMayHoldNaN(output_block_type)
                && !(column_index.__isset.nan_counts && column_index.nan_counts[page_idx] == 0);

            setRangeFromStatistics(
                range, column_info, output_block_type,
                &column_index.min_values[page_idx], &column_index.max_values[page_idx],
                always_null, can_be_null);

            /// All conjunctive predicates on this column (e.g. two `pointInPolygon` calls sharing
            /// the same bbox column) must agree the page can match; any one of them ruling it out
            /// is enough to prune, so an unproductive later `checkInHyperrectangle` call is skipped.
            const auto first_failed = std::ranges::find_if_not(
                column_info.column_index_conditions,
                [&](const PrimitiveColumnInfo::ColumnIndexCondition & c)
                {
                    /// A `covering.bbox` predicate may only prune when the full bbox is known for
                    /// every row the page covers. A NULL bbox means unknown spatial extent, and
                    /// min/max statistics describe the non-null values only, so the predicate can
                    /// come out false while a NULL-bbox row still matches. Page boundaries are
                    /// per column, so it is not enough that this column's page is null-free: a
                    /// sibling bbox column may hold NULLs on the very rows this page covers.
                    /// Require the same four-column guarantee the row-group path checks, plus
                    /// this page's own null counts (which also fail closed when the column index
                    /// omits `null_counts` or contradicts itself with an all-null page).
                    if (c.spatial_key_condition_idx != SIZE_MAX
                        && (can_be_null || always_null
                            || !spatialBboxStatsHaveNoNulls(row_group.row_group_idx, c.spatial_key_condition_idx)))
                        return true;
                    return c.condition->checkInHyperrectangle(
                        hyperrectangle, extended_sample_block_data_types, {}, nullptr, &bounds_may_hide_nan).can_be_true;
                });

            /// The bounds describe only the non-null values, and the null rows of a page may belong to the top-K.
            bool pruned_by_top_k = false;
            if (first_failed == column_info.column_index_conditions.end() && top_k_tracker && !always_null
                && !(nullable_column && can_be_null))
            {
                /// Not `range`: one of its bounds may be an infinity, and then the other one does not enclose the page.
                auto page_range = decodeExactStatisticsRange(
                    column_info, column_index.min_values[page_idx], column_index.max_values[page_idx], output_block_type);
                if (page_range && adjustRangeFromIndexIfNeeded(*page_range, column_info, /*can_be_null=*/ false))
                {
                    const Field & boundary = top_k_ascending ? page_range->left : page_range->right;
                    pruned_by_top_k = !top_k_tracker->isValueInsideThreshold(boundary);
                }
            }

            if (first_failed != column_info.column_index_conditions.end() || pruned_by_top_k)
            {
                if (static_cast<size_t>(start_row) > prev_row_idx)
                    column.row_ranges_after_column_index.emplace_back(prev_row_idx, start_row);
                prev_row_idx = end_row;
                ++pruned_pages;
                if (pruned_by_top_k)
                    ++pruned_pages_by_top_k;
                else if (first_failed->from_join_runtime_filter)
                    ++pruned_pages_by_join_runtime_filter;
            }
        }

        if (size_t(row_group.meta->num_rows) > prev_row_idx)
            column.row_ranges_after_column_index.emplace_back(prev_row_idx, row_group.meta->num_rows);

        if (pruned_pages)
            ProfileEvents::increment(ProfileEvents::ParquetPrunedPages, pruned_pages);
        if (pruned_pages_by_top_k)
            ProfileEvents::increment(ProfileEvents::ParquetTopKPrunedPages, pruned_pages_by_top_k);
        if (pruned_pages_by_join_runtime_filter)
        {
            pages_pruned_by_join_runtime_filter += pruned_pages_by_join_runtime_filter;
            ProfileEvents::increment(ProfileEvents::ParquetRuntimeFilterPrunedPages, pruned_pages_by_join_runtime_filter);
        }
    }
    catch (Exception & e)
    {
        /// A `covering.bbox` column that only carries spatial conditions was injected for this
        /// optimization alone: it is neither an output column nor part of the query's own filter.
        /// The column index of a column that only JOIN runtime filter conditions or the TopN page skip use is read for them alone too.
        /// Malformed page statistics for them must fail closed (no page pruning for this column)
        /// rather than abort the read, matching `getHyperrectangleForRowGroup`. A column the
        /// query itself filters on has static conditions too and keeps throwing.
        /// Running out of memory is not malformed statistics and keeps throwing too.
        const bool only_optional_conditions = std::ranges::all_of(
            column_info.column_index_conditions,
            [](const PrimitiveColumnInfo::ColumnIndexCondition & c)
            { return c.spatial_key_condition_idx != SIZE_MAX || c.from_join_runtime_filter; });
        const bool only_join_runtime_filter_conditions = std::ranges::all_of(
            column_info.column_index_conditions, &PrimitiveColumnInfo::ColumnIndexCondition::from_join_runtime_filter);
        if (only_optional_conditions && (column_info.is_spatial_bbox_column || only_join_runtime_filter_conditions)
            && e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
        {
            column.row_ranges_after_column_index.clear();
            if (row_group.meta->num_rows > 0)
                column.row_ranges_after_column_index.emplace_back(0, size_t(row_group.meta->num_rows));
            return;
        }
        e.addMessage("in column index; use input_format_parquet_page_filter_push_down=0 to ignore");
        throw;
    }
}

void Reader::setRangeFromStatistics(
    Range & range, const PrimitiveColumnInfo & column_info, const IDataType & output_block_type,
    const std::string * min, const std::string * max, bool always_null, bool can_be_null) const
{
    bool nullable = column_info.levels.back().def > 0;
    bool null_as_default = options.format.null_as_default && !column_info.output_nullable;

    if (nullable && always_null)
    {
        /// Single-point range containing either the default value or one of the infinities.
        if (null_as_default)
            range.right = range.left = output_block_type.getDefault();
        else
            range.right = range.left;
        return;
    }

    const bool stats_usable
        = (!min || !max || !column_info.decoder.statsInverted(*min, *max))
        && (!min || column_info.decoder.decodeField(*min, /*is_max=*/ false, *column_info.decoded_type, output_block_type, range.left))
        && (!max || column_info.decoder.decodeField(*max, /*is_max=*/ true, *column_info.decoded_type, output_block_type, range.right));

    if (!stats_usable || !adjustRangeFromIndexIfNeeded(range, column_info, can_be_null))
        range = Range::createWholeUniverse();
}

bool Reader::adjustRangeFromIndexIfNeeded(Range & range, const PrimitiveColumnInfo & column_info, bool can_be_null) const
{
    if (accurateLess(range.right, range.left))
        return false;

    bool nullable = column_info.levels.back().def > 0;
    bool null_as_default = options.format.null_as_default && !column_info.output_nullable;

    if (nullable && can_be_null)
    {
        if (null_as_default)
        {
            /// Note: the default of the output block type, not of output_type, because the range
            /// is in terms of the former - see cast_stats_to_output_type.
            Field default_value = extended_sample_block_data_types.at(column_info.idx_in_output_block)->getDefault();
            /// Make sure the range contains the default value.
            if (!range.left.isNull() && accurateLess(default_value, range.left))
                range.left = default_value;
            if (!range.right.isNull() && accurateLess(range.right, default_value))
                range.right = default_value;
        }
        else
        {
            /// Make sure the range includes NULL.
            /// In Range, NULL is represented as infinity (positive or negative, doesn't matter).
            /// So, make sure the range reaches infinity on at least one side.
            /// We arbitrarily picked negative rather than positive infinity.
            if (!range.left.isNull() && !range.right.isNull())
                range.left = NEGATIVE_INFINITY;
        }
    }
    else
    {
        /// If the column doesn't have nulls, exclude both infinities.
        if (range.left.isNull())
            range.left_included = false;
        if (range.right.isNull())
            range.right_included = false;
    }
    return true;
}

void Reader::intersectColumnIndexResultsAndInitSubgroups(RowGroup & row_group)
{
    const auto & rows_to_read = format_filter_info->rows_to_read;

    VectorWithMemoryTracking<std::pair<size_t, size_t>> row_ranges;
    size_t num_rows = 0;
    {
        /// Do a sweep to find the intersection of all per-column row sets.
        VectorWithMemoryTracking<std::pair<size_t, /*sign*/ int>> events;

        /// Add an extra row set representing the whole row group so that we don't need a separate
        /// code path for when column index is not used.
        int num_range_sets = 1;
        events.emplace_back(0, +1);
        events.emplace_back(size_t(row_group.meta->num_rows), -1);

        if (rows_to_read)
        {
            /// Lazy materialization: one coarse range covering the requested rows of this row group.
            /// The subgroup filters below and `determinePagesToPrefetch` use the exact row set.
            const auto [slice_begin, slice_end] = row_group.requested_rows_slice;
            chassert(slice_begin < slice_end); // row groups with no requested rows are skipped in prefilterAndInitRowGroups
            num_range_sets += 1;
            events.emplace_back((*rows_to_read)[slice_begin] - row_group.start_global_row_idx, +1);
            events.emplace_back((*rows_to_read)[slice_end - 1] - row_group.start_global_row_idx + 1, -1);
        }

        for (auto & col : row_group.columns)
        {
            if (!col.use_column_index)
                continue;
            if (col.row_ranges_after_column_index.empty())
                /// Whole row group was filtered out, leave `subgroups` empty.
                return;

            num_range_sets += 1;
            size_t prev_end = 0;
            for (size_t i = 0; i < col.row_ranges_after_column_index.size(); ++i)
            {
                const auto [start, end] = col.row_ranges_after_column_index[i];
                chassert(start < end);
                chassert(!i || start > prev_end);
                prev_end = end;  /// NOLINT(clang-analyzer-deadcode.DeadStores)

                events.emplace_back(start, +1);
                events.emplace_back(end, -1);
            }

            col.row_ranges_after_column_index = {}; // free some memory
        }

        /// (Important that -1 comes before +1, otherwise we'd get empty ranges in the output.)
        std::sort(events.begin(), events.end());
        int coverage = 0;
        for (size_t i = 0; i < events.size(); ++i)
        {
            coverage += events[i].second;
            chassert(coverage >= 0 && coverage <= num_range_sets);
            if (coverage == num_range_sets)
            {
                row_ranges.emplace_back(events[i].first, events.at(i + 1).first);

                chassert(row_ranges.back().second > row_ranges.back().first);
                chassert(row_ranges.size() == 1 || row_ranges.back().first > row_ranges[row_ranges.size() - 2].second);
                num_rows += row_ranges.back().second - row_ranges.back().first;
            }
        }
    }
    if (num_rows == 0)
        return;

    /// A column of a row group is served from the columns cache only with all its chunks, and a chunk is written
    /// only whole, see `addToColumnsCacheWrite` and `flushColumnsCacheWrites`. So when the column index (or the range
    /// of the rows that lazy materialization asks for) leaves only a part of the row group, none of its columns can
    /// be written. The writes are dropped here, before they decide how the row group is read (see below): it would
    /// be decoded in whole chunks of the cache, which are larger blocks than the settings ask for (65536 strings of
    /// 1 KB take 64 MiB), and the chunks decoded before the first incomplete one would be put into the cache,
    /// evicting other entries, only to be removed again.
    if (num_rows != size_t(std::max<Int64>(0, row_group.meta->num_rows)))
        row_group.columns_cache_writes.clear();

    size_t rows_per_subgroup = num_rows;
    if (options.format.parquet.max_block_size > 0)
        rows_per_subgroup = std::min(rows_per_subgroup, size_t(options.format.parquet.max_block_size));

    /// Some columns are formed in `formOutputColumn` without a primitive column that bounds them: the columns and the
    /// elements of tuples that are missing in the file are filled with default values, and a variant is assembled
    /// into `Dynamic`, `JSON` or `Variant`, whose size is not bounded by the size of its binary columns (e.g. each
    /// row may add a path, and a member of the requested `Variant` may be much wider than the value it is converted
    /// from, such as a `FixedString`). A default-filled column with a `JSON` or `Dynamic` in it is of unknown size as
    /// well, see `OutputColumnInfo::missing_size_unknown`. `max_values` bounds the number of values of the column, at
    /// the top level. The values of the arrays are bounded by the totals of the row group. Adds the size to `bytes`,
    /// or sets `size_unknown`.
    std::function<void(size_t, double, double &, bool &)> count_assembled_column
        = [&](size_t output_idx, double max_values, double & bytes, bool & size_unknown)
    {
        const OutputColumnInfo & info = output_columns.at(output_idx);
        if (info.is_missing_column)
        {
            bytes += info.missing_bytes_per_value * max_values;
            size_unknown = size_unknown || info.missing_size_unknown;
            return;
        }
        const TypeIndex kind = removeNullable(info.input_type)->getColumnType();
        /// The types that `formOutputColumn` assembles from the binary columns of a variant, see `decodeVariantColumn`.
        if (kind == TypeIndex::Dynamic || kind == TypeIndex::Object || kind == TypeIndex::Variant)
        {
            size_unknown = true;
            return;
        }
        if (info.is_primitive)
            return;
        if (kind == TypeIndex::Array)
        {
            /// Without a primitive column inside, the arrays are empty, but their offsets are created, one per
            /// value of the parent, see `formOutputColumn`. Otherwise the offsets are counted with the primitive columns.
            if (info.primitive_start == info.primitive_end)
                bytes += 8. * max_values;
            /// The elements of the arrays: at most the values of any primitive column inside, all of which may be
            /// in one chunk. None if no primitive column is inside.
            double nested_values = 0;
            for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                nested_values = std::max(nested_values, static_cast<double>(std::max<Int64>(0, row_group.columns.at(i).meta->meta_data.num_values)));
            max_values = nested_values;
        }
        for (size_t nested_idx : info.nested_columns)
            count_assembled_column(nested_idx, max_values, bytes, size_unknown);
    };

    if (options.format.parquet.prefer_block_bytes > 0)
    {
        double bytes_per_row = 0;
        for (size_t i = 0; i < primitive_columns.size(); ++i)
            bytes_per_row += estimateColumnMemoryBytesPerRow(row_group.columns.at(i), row_group, primitive_columns.at(i));
        /// A column converted to the requested type takes memory also after the conversion. A fixed-size type is counted
        /// in the estimate of its primitive column, see `PrimitiveColumnInfo::cast_bytes_per_value`. A variable-size type
        /// is assumed to take as much as the column it is converted from: an estimate, not a bound, as is the rest here.
        for (const OutputColumnInfo & info : output_columns)
        {
            if (!info.needs_cast || info.is_missing_column || removeNullable(info.output_type)->haveMaximumSizeOfValue())
                continue;
            for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                bytes_per_row += estimateColumnMemoryBytesPerRow(row_group.columns.at(i), row_group, primitive_columns.at(i));
        }
        /// The columns without a primitive column that bounds them, on average over the rows of the row group. A column
        /// of unknown size, e.g. `Dynamic`, is not counted: it would not be known what to count.
        const double row_group_rows = static_cast<double>(std::max<Int64>(1, row_group.meta->num_rows));
        double assembled_bytes = 0;
        bool assembled_size_unknown = false;
        for (const auto & output_idx : sample_block_to_output_columns_idx)
            if (output_idx.has_value())
                count_assembled_column(*output_idx, row_group_rows, assembled_bytes, assembled_size_unknown);
        bytes_per_row += assembled_bytes / row_group_rows;

        size_t n = size_t(static_cast<double>(options.format.parquet.prefer_block_bytes) / std::max(bytes_per_row, 1.));
        n = std::max(n, size_t(128)); // avoid super tiny blocks if something is wrong with stats
        rows_per_subgroup = std::min(rows_per_subgroup, n);
    }

    /// A row group that is read from the columns cache or written to it is read in its chunks: a row
    /// subgroup that is a whole chunk is served the cached column itself, or written to the cache as
    /// decoded, without a copy. The chunk is read whole even if the block size settings ask for less,
    /// since the cache holds those rows anyway (but see below), and never together with another chunk.
    const bool aligned_with_columns_cache = !row_group.cached_columns.empty() || !row_group.columns_cache_writes.empty();
    if (aligned_with_columns_cache)
    {
        /// Unless a whole chunk of the columns would take a large part of the memory the query may use, while the block
        /// size settings ask for less: then the row group is read in the blocks the settings ask for, still never
        /// crossing a chunk, and is not written to the cache, which takes only whole chunks.
        /// A chunk written to the cache is the server's only after it is decoded. A chunk served from the cache whole
        /// takes no memory of the query in the reader, but the query processes it whole: e.g. a function of the column
        /// allocates its result for the whole chunk. And the rows of a chunk that pass a filter, or that are in the
        /// ranges of rows left by the column index, are copied out of it, see `getOrFormOutputColumn`.
        /// When the size of the decoded strings of a column is not known, a whole chunk is not risked. The dictionary of
        /// such a column is decoded in advance to bound the strings by its longest value (see
        /// `ColumnChunk::decode_dictionary_early`), unless its page is large or it does not fit the memory budget of the reader.
        /// The size of a chunk is bounded from above, not estimated on average: the chunks of a row group may differ in
        /// size a lot, and a wide one must not be hidden by the average over the row group.
        /// The columns that the caller adds to every chunk after the reader (e.g. the `initial-default` of a field
        /// that the file does not have, materialized by the schema transform of the source) are counted too.
        const size_t chunk_rows = std::min(COLUMNS_CACHE_CHUNK_ROWS, size_t(std::max<Int64>(0, row_group.meta->num_rows)));
        double chunk_bytes = static_cast<double>(options.bytes_per_row_added_after_reading) * static_cast<double>(chunk_rows);
        bool size_unknown = false;
        for (size_t i = 0; i < primitive_columns.size(); ++i)
        {
            const ColumnChunk & column = row_group.columns.at(i);
            /// The columns served from the cache are counted below, by the size of the cached chunks.
            if (column.served_from_cache)
                continue;
            chunk_bytes += estimateMaxColumnMemoryBytesOfChunk(column, row_group, primitive_columns.at(i));
            size_unknown = size_unknown || decodedSizeIsUnknown(column, primitive_columns.at(i));
        }
        /// A column converted to the requested type (see `formOutputColumn`) takes memory also after the conversion. Its
        /// size is known if the type is fixed-size (see `PrimitiveColumnInfo::cast_bytes_per_value`), or if strings stay strings.
        for (const OutputColumnInfo & info : output_columns)
        {
            if (!info.needs_cast || info.is_missing_column || info.primitive_start == info.primitive_end
                || row_group.columns.at(info.primitive_start).served_from_cache
                || removeNullable(info.output_type)->haveMaximumSizeOfValue())
                continue;
            if (isStringOrFixedString(removeLowCardinalityAndNullable(info.input_type))
                && isString(removeLowCardinalityAndNullable(info.output_type)))
            {
                /// The strings are not longer than they were.
                for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                    chunk_bytes += estimateMaxColumnMemoryBytesOfChunk(row_group.columns.at(i), row_group, primitive_columns.at(i));
            }
            else
            {
                /// E.g. numbers converted to strings.
                size_unknown = true;
            }
        }
        /// The columns formed without a primitive column that bounds them, see `count_assembled_column`.
        for (size_t idx = 0; idx < sample_block_to_output_columns_idx.size(); ++idx)
        {
            const auto & output_idx = sample_block_to_output_columns_idx[idx];
            /// The columns served from the cache are counted below.
            if (!output_idx.has_value() || (!row_group.cached_columns.empty() && !row_group.cached_columns.at(idx).empty()))
                continue;
            count_assembled_column(*output_idx, static_cast<double>(chunk_rows), chunk_bytes, size_unknown);
        }
        /// A cached column is counted by its largest chunk, with the values of `LowCardinality` expanded: the cached
        /// chunk is compact, but the query may convert it whole, e.g. by `CAST` to `String`. The size of a cached
        /// `JSON` or `Dynamic` column is unknown, as when it is assembled, see `count_assembled_column`. The names of the
        /// values of an `Enum` are counted as well, see `maxEnumBytesPerValue`.
        for (size_t idx = 0; idx < row_group.cached_columns.size(); ++idx)
        {
            const auto & chunks = row_group.cached_columns[idx];
            if (chunks.empty())
                continue;
            const size_t enum_bytes_per_value = maxEnumBytesPerValue(*extended_sample_block_data_types.at(idx));
            size_t max_chunk_bytes = 0;
            for (const auto & chunk : chunks)
            {
                const std::optional<size_t> bytes = maxByteSizeWithExpandedValues(*chunk, enum_bytes_per_value);
                if (bytes)
                    max_chunk_bytes = std::max(max_chunk_bytes, *bytes);
                else
                    size_unknown = true;
            }
            chunk_bytes += static_cast<double>(max_chunk_bytes);
        }
        /// The chunks of the files read in parallel are processed at the same time, and the scheduler cannot split them,
        /// so each file takes its share of the allowance.
        const size_t memory_limit = memoryLimitOfCurrentThread();
        const bool chunk_too_large = memory_limit != 0 && rows_per_subgroup < COLUMNS_CACHE_CHUNK_ROWS
            && (size_unknown || chunk_bytes > maxColumnsCacheChunkBytes(memory_limit));
        /// A row group that is only served from the cache, and not written to it, is also read in the blocks the settings
        /// ask for, when a whole chunk is more than twice as many rows: the rows are cut out of the cached chunk, which
        /// costs a copy, but a chunk served whole is a single block, processed by a single thread. E.g. a file of wide
        /// rows that fits in one chunk was processed by one thread from the cache, but by all of them when decoded.
        const bool serve_requested_blocks = row_group.columns_cache_writes.empty() && 2 * rows_per_subgroup < chunk_rows;
        if (chunk_too_large)
            row_group.columns_cache_writes.clear();
        else if (!serve_requested_blocks)
            rows_per_subgroup = COLUMNS_CACHE_CHUNK_ROWS;
    }
    chassert(rows_per_subgroup > 0);

    /// (Currently we turn each element of row_ranges into at least one row subgroup. If column index
    ///  filtering produced lots of short row ranges, we'll end up with lots of short row subgroups.
    ///  It seems that this would be very rare in practice. If it turns out to be a problem, it's easy
    ///  to add coalescing of nearby short ranges here, similar to coalescing read ranges, initializing
    ///  `filter` to keep only the rows covered by ranges.)
    for (const auto [start, end] : row_ranges)
    {
        for (size_t substart = start; substart < end;)
        {
            size_t subend = std::min(end, substart + rows_per_subgroup);
            if (aligned_with_columns_cache)
                subend = std::min(subend, (substart / COLUMNS_CACHE_CHUNK_ROWS + 1) * COLUMNS_CACHE_CHUNK_ROWS);

            RowSubgroup & row_subgroup = row_group.subgroups.emplace_back();
            row_subgroup.start_row_idx = substart;
            row_subgroup.filter.rows_pass = row_group.need_to_process ? subend - substart : 0;
            row_subgroup.filter.rows_total = subend - substart;

            if (rows_to_read && row_group.need_to_process)
            {
                /// Lazy materialization: initialize the filter to keep only the requested rows,
                /// the same way a prewhere filter would.
                const UInt64 * slice_begin_ptr = rows_to_read->data() + row_group.requested_rows_slice.first;
                const UInt64 * slice_end_ptr = rows_to_read->data() + row_group.requested_rows_slice.second;
                const UInt64 * range_begin = std::lower_bound(slice_begin_ptr, slice_end_ptr, row_group.start_global_row_idx + substart);
                const UInt64 * range_end = std::lower_bound(range_begin, slice_end_ptr, row_group.start_global_row_idx + subend);
                size_t rows_pass = size_t(range_end - range_begin);
                chassert(rows_pass <= row_subgroup.filter.rows_total);
                if (rows_pass != row_subgroup.filter.rows_total)
                {
                    row_subgroup.filter.rows_pass = rows_pass;
                    if (rows_pass != 0)
                    {
                        row_subgroup.filter.filter.resize_fill(row_subgroup.filter.rows_total, 0);
                        for (const UInt64 * it = range_begin; it != range_end; ++it)
                            row_subgroup.filter.filter[*it - row_group.start_global_row_idx - substart] = 1;
                    }
                }
            }
            row_subgroup.rows_pass_before_prewhere = row_subgroup.filter.rows_pass;

            row_subgroup.columns.resize(primitive_columns.size());
            row_subgroup.output = VectorWithMemoryTracking<OutputColumnState>(extended_sample_block.columns() + prewhere_intermediates.size());
            for (size_t idx = 0; idx < extended_sample_block.columns(); ++idx)
            {
                const auto & output_idx = sample_block_to_output_columns_idx.at(idx);
                if (output_idx.has_value())
                {
                    const auto & info = output_columns.at(*output_idx);
                    /// A column served from the columns cache is formed from the cached column, not from primitive columns.
                    const bool from_cache = !row_group.cached_columns.empty() && !row_group.cached_columns[idx].empty();
                    row_subgroup.output[idx].primitive_columns_remaining.store(from_cache ? 0 : info.primitive_end - info.primitive_start);
                }
            }
            if (options.format.defaults_for_omitted_fields)
                row_subgroup.block_missing_values.init(sample_block->columns());

            substart = subend;
        }
    }
    row_group.intersected_row_ranges_after_column_index = std::move(row_ranges);
}

void Reader::locatePagesFromHeaders(ColumnChunk & column, const RowGroup & row_group, const PrimitiveColumnInfo & column_info)
{
    column.locate_pages_from_headers = false;

    /// Only without repetition does every page start a row, and is `num_values` of a V1 page its number of rows.
    if (column_info.levels.back().rep != 0)
        return;

    const auto & meta = column.meta->meta_data;
    if (meta.data_page_offset < 0)
        return;
    const size_t chunk_begin = size_t(meta.data_page_offset);
    if (column.data_pages_bytes > prefetcher.getFileSize() || chunk_begin > prefetcher.getFileSize() - column.data_pages_bytes)
        return;
    const size_t chunk_end = chunk_begin + column.data_pages_bytes;
    const size_t num_rows = size_t(row_group.meta->num_rows);

    /// One 4 KiB read per header, more if the header continues past it.
    PaddedPODArray<char> buf;
    size_t buf_begin = 0;

    decltype(column.offset_index.page_locations) locations;
    size_t pos = chunk_begin;
    size_t row_idx = 0;
    size_t small_pages = 0;
    while (pos < chunk_end)
    {
        std::optional<parq::PageHeader> parsed_header;
        size_t header_size = 0;
        size_t read_bytes = 4096;
        while (true)
        {
            if (pos >= buf_begin && pos < buf_begin + buf.size())
            {
                size_t available = buf_begin + buf.size() - pos;
                try
                {
                    parsed_header.emplace();
                    header_size = decodePageHeader(*parsed_header, buf.data() + (pos - buf_begin), available);
                    break;
                }
                catch (const Exception & e)
                {
                    /// The header may continue past what was read.
                    if (e.code() != ErrorCodes::INCORRECT_DATA)
                        throw;
                    if (pos + available >= chunk_end)
                        return;
                    read_bytes = std::max(read_bytes, available * 16);
                }
            }
            buf.resize(std::min(chunk_end, pos + read_bytes) - pos);
            prefetcher.readSync(buf.data(), buf.size(), pos);
            buf_begin = pos;
            read_bytes *= 16;
        }
        const parq::PageHeader & header = *parsed_header;

        if (header.compressed_page_size < 0 || size_t(header.compressed_page_size) > chunk_end - pos - header_size)
            return;
        size_t page_size = header_size + size_t(header.compressed_page_size);
        if (page_size > size_t(std::numeric_limits<Int32>::max()))
            return;

        size_t rows_in_page = 0;
        switch (header.type)
        {
            case parq::PageType::DATA_PAGE:
                if (header.data_page_header.num_values <= 0)
                    return;
                rows_in_page = size_t(header.data_page_header.num_values);
                break;
            case parq::PageType::DATA_PAGE_V2:
                if (header.data_page_header_v2.num_rows <= 0)
                    return;
                rows_in_page = size_t(header.data_page_header_v2.num_rows);
                break;
            case parq::PageType::DICTIONARY_PAGE:
                /// An undeclared dictionary page (see `fixUpColumnChunk`) is registered by `determinePagesToPrefetch`.
                if (pos != chunk_begin || meta.__isset.dictionary_page_offset)
                    return;
                pos += page_size;
                continue;
            default:
                return;
        }

        if (rows_in_page > num_rows - row_idx)
            return;
        /// With small pages the walk would read about the whole chunk, and then the pages again.
        if (page_size < 16384 && pos + page_size < chunk_end)
        {
            ++small_pages;
            if (small_pages == 2)
                return;
        }
        auto & location = locations.emplace_back();
        location.offset = Int64(pos);
        location.compressed_page_size = Int32(page_size);
        location.first_row_index = Int64(row_idx);
        row_idx += rows_in_page;
        pos += page_size;
    }

    if (row_idx != num_rows || locations.empty())
        return;
    column.offset_index.page_locations = std::move(locations);
    ProfileEvents::increment(ProfileEvents::ParquetColumnChunksPagesLocatedFromHeaders);
}

void Reader::decodeOffsetIndex(ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowGroup & row_group)
{
    auto data = prefetcher.getRangeData(column.offset_index_prefetch);
    deserializeThriftStruct(column.offset_index, data.data(), data.size());

    if (column.offset_index.page_locations.empty())
        /// (Other code in this file relies on page_locations being nonempty.)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Empty offset index");
    const auto & locations = column.offset_index.page_locations;

    /// Validate.

    const auto & meta = column.meta->meta_data;
    int64_t end_offset = meta.total_compressed_size + std::min({
            meta.data_page_offset,
            meta.__isset.dictionary_page_offset ? meta.dictionary_page_offset : INT64_MAX,
            meta.__isset.index_page_offset ? meta.index_page_offset : INT64_MAX
        });
    int64_t num_rows = row_group.meta->num_rows;

    /// A column chunk covers all rows of its row group, so the first page starts at row 0.
    if (locations.front().first_row_index != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid offset index: first page starts at row {}, expected 0", locations.front().first_row_index);

    int64_t prev_offset = meta.data_page_offset;
    int64_t prev_row_index = -1;
    bool has_page_without_rows = false;
    for (const auto & loc : locations)
    {
        if (loc.offset < prev_offset || loc.first_row_index < prev_row_index ||
            loc.compressed_page_size <= 0 || loc.compressed_page_size > end_offset - loc.offset ||
            loc.first_row_index >= num_rows)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid offset index: {}, prev offset: {}, prev row: {}, end offset: {}, num rows: {}", thriftToString(loc), prev_offset, prev_row_index, end_offset, num_rows);
        has_page_without_rows |= loc.first_row_index == prev_row_index;
        prev_offset = loc.offset + loc.compressed_page_size;
        prev_row_index = loc.first_row_index;
    }

    /// Arrow C++ gives a page with no rows (repeated columns) the next page's first_row_index. Such a
    /// page can't be checked against the index without reading it, so neither index is used here.
    if (has_page_without_rows)
    {
        column.offset_index.page_locations.clear();
        column.use_column_index = false;
        return;
    }

    if (max_read_offset_indexes_bytes)
    {
        size_t bytes = KeptOffsetIndexes::entryBytes(column.offset_index);
        std::lock_guard lock(read_offset_indexes_mutex);
        if (read_offset_indexes_bytes + bytes <= max_read_offset_indexes_bytes)
        {
            read_offset_indexes_bytes += bytes;
            read_offset_indexes.push_back(
                {.row_group_idx = row_group.row_group_idx,
                 .column_idx = column_info.column_idx,
                 .offset_index = std::make_shared<const parq::OffsetIndex>(column.offset_index)});
        }
    }
}

void Reader::determinePagesToPrefetch(ColumnChunk & column, const RowSubgroup & row_subgroup, const RowGroup & row_group, VectorWithMemoryTracking<PrefetchHandle *> & out)
{
    chassert(row_subgroup.filter.rows_pass > 0);
    if (column.offset_index.page_locations.empty())
        return; // no offset index, can't prefetch individual pages

    if (column.data_pages.empty())
    {
        const auto & locations = column.offset_index.page_locations;
        const auto & row_ranges = row_group.intersected_row_ranges_after_column_index;
        chassert(!row_ranges.empty());
        VectorWithMemoryTracking<std::pair</*global_offset*/ size_t, /*length*/ size_t>> page_byte_ranges;

        /// Some writers don't assign dictionary_page_offset and instead set data_page_offset to
        /// point to the dictionary page. Such undeclared dictionary page is not listed in offset
        /// index. So, if the offset index starts at an offset higher than data_page_offset, we make
        /// a guess that there's a dictionary page at data_page_offset.
        bool has_undeclared_dictionary_page = false;
        if (!column.meta->meta_data.__isset.dictionary_page_offset)
        {
            chassert(!column.dictionary_page_prefetch);
            if (locations.at(0).offset > column.meta->meta_data.data_page_offset)
            {
                page_byte_ranges.emplace_back(
                    size_t(column.meta->meta_data.data_page_offset),
                    size_t(locations[0].offset - column.meta->meta_data.data_page_offset));
                has_undeclared_dictionary_page = true;
            }
        }

        const auto & rows_to_read = format_filter_info->rows_to_read;
        auto [requested_idx, requested_end] = row_group.requested_rows_slice;
        size_t ranges_idx = 0;
        for (size_t page_idx = 0; page_idx < locations.size(); ++page_idx)
        {
            const auto & loc = locations[page_idx];
            while (ranges_idx < row_ranges.size() && row_ranges[ranges_idx].second <= size_t(loc.first_row_index))
                ++ranges_idx;
            size_t page_end = size_t(page_idx + 1 < locations.size() ? locations[page_idx + 1].first_row_index : row_group.meta->num_rows);
            if (ranges_idx < row_ranges.size() && row_ranges[ranges_idx].first < page_end)
            {
                /// The range for lazy materialization spans the first to last requested row. Leave
                /// out pages in between that contain none of them before `splitRange` coalesces reads.
                if (rows_to_read)
                {
                    while (requested_idx < requested_end && (*rows_to_read)[requested_idx] - row_group.start_global_row_idx < size_t(loc.first_row_index))
                        ++requested_idx;
                    if (requested_idx == requested_end || (*rows_to_read)[requested_idx] - row_group.start_global_row_idx >= page_end)
                        continue;
                }
                column.data_pages.push_back(DataPage {.meta = &loc, .end_row_idx = page_end});
                page_byte_ranges.emplace_back(size_t(loc.offset), size_t(loc.compressed_page_size));
            }
        }
        chassert(!page_byte_ranges.empty());

        auto handles = prefetcher.splitRange(std::move(column.data_pages_prefetch), page_byte_ranges, /*likely_to_be_used*/ false);

        if (has_undeclared_dictionary_page)
            column.dictionary_page_prefetch = std::move(handles.at(0));
        for (size_t i = 0; i < column.data_pages.size(); ++i)
            column.data_pages[i].prefetch = std::move(handles[i + size_t(has_undeclared_dictionary_page)]);
    }

    size_t subgroup_end = row_subgroup.start_row_idx + row_subgroup.filter.rows_total;
    while (column.data_pages_prefetch_idx < column.data_pages.size())
    {
        auto & page = column.data_pages[column.data_pages_prefetch_idx];
        size_t page_start = size_t(page.meta->first_row_index);
        if (page_start >= subgroup_end)
            break;
        size_t start_row_idx = std::max(page_start, row_subgroup.start_row_idx);
        size_t end_row_idx = std::min(page.end_row_idx, subgroup_end);

        bool passes_filter = row_subgroup.filter.rows_pass > 0 && end_row_idx > start_row_idx;
        if (passes_filter && row_subgroup.filter.rows_pass < row_subgroup.filter.rows_total)
            passes_filter = !memoryIsZero(row_subgroup.filter.filter.data(), start_row_idx - row_subgroup.start_row_idx, end_row_idx - row_subgroup.start_row_idx);

        if (passes_filter)
            out.push_back(&page.prefetch); // this subgroup needs this page
        else if (page.end_row_idx > subgroup_end)
            break; // page continues in next row subgroup
        else
            page.prefetch = {}; // no subgroup needs this page
        ++column.data_pages_prefetch_idx;
    }
}

double Reader::estimateAverageStringLengthPerRow(const ColumnChunk & column, const RowGroup & row_group) const
{
    double column_chunk_bytes = 0;
    if (column.meta->meta_data.__isset.size_statistics &&
        column.meta->meta_data.size_statistics.__isset.unencoded_byte_array_data_bytes)
    {
        /// The writer of the parquet file has helpfully put the total length of the
        /// strings into file metadata. Thanks writer!
        column_chunk_bytes = static_cast<double>(column.meta->meta_data.size_statistics.unencoded_byte_array_data_bytes);
    }
    else if (column.meta->meta_data.__isset.dictionary_page_offset)
    {
        /// Dictionary-encoded strings. No way to know the decoded length in advance.
        double avg_string_length = 0;
        if (column.dictionary.isInitialized())
        {
            /// We've read the dictionary. Use the average string length in the dictionary as a guess
            /// at the average string length in the column chunk.
            avg_string_length = column.dictionary.getAverageValueSize();
        }
        else
        {
            /// We have no idea how long the strings are. Use some made up number (not chosen carefully).
            avg_string_length = 20;
        }
        /// Null values don't contribute to string data. Subtract null_count when available
        /// to avoid massive overestimation for columns with high null rates and large dictionary entries.
        double non_null_values = static_cast<double>(column.meta->meta_data.num_values);
        if (column.meta->meta_data.statistics.__isset.null_count)
            non_null_values = std::max(0., non_null_values - static_cast<double>(column.meta->meta_data.statistics.null_count));
        column_chunk_bytes = avg_string_length * non_null_values;
    }
    else
    {
        /// Non-dictionary-encoded strings.
        column_chunk_bytes = static_cast<double>(column.meta->meta_data.total_uncompressed_size);
    }

    return column_chunk_bytes / static_cast<double>(row_group.meta->num_rows);
}

double Reader::estimateColumnMemoryBytesPerRow(const ColumnChunk & column, const RowGroup & row_group, const PrimitiveColumnInfo & column_info) const
{
    double res = 0;
    if (column_info.output_type->haveMaximumSizeOfValue())
        /// Fixed-size values, e.g. numbers or FixedString.
        res = 1. * static_cast<double>(column_info.output_type->getMaximumSizeOfValueInMemory())
            * static_cast<double>(column.meta->meta_data.num_values) / static_cast<double>(row_group.meta->num_rows);
    else
        res = estimateAverageStringLengthPerRow(column, row_group);
    res += column_info.cast_bytes_per_value * static_cast<double>(column.meta->meta_data.num_values) / static_cast<double>(row_group.meta->num_rows);

    /// Outer array offsets.
    if (column_info.levels.back().rep > 0)
        res += 8;

    /// Nested array offsets (assume the worst case where the outer arrays are long and inner arrays
    /// are short, so inner arrays have ~num_values total elements rather than ~num_rows).
    if (column_info.levels.back().rep > 1)
        res += (column_info.levels.back().rep - 1) * 8. * static_cast<double>(column.meta->meta_data.num_values) / static_cast<double>(row_group.meta->num_rows);

    return res;
}

/// Whether `ColumnMetaData.encodings` lists the encoding. The list comes from the file as is and may hold values that are
/// not valid encodings, so the elements are compared by their underlying integers: loading such a value as an enum is
/// undefined behavior. An unknown value does not match any encoding, as when it is not looked at; a data page of an
/// unknown encoding is rejected when it is read.
static bool hasEncoding(const parq::ColumnMetaData & meta, parq::Encoding::type encoding)
{
    return std::any_of(meta.encodings.begin(), meta.encodings.end(), [&](const parq::Encoding::type & value)
        {
            return thriftEnumToInt(value) == static_cast<int>(encoding);
        });
}

/// Whether the decoded strings of a column chunk may take more than its uncompressed size, besides their offsets.
/// `DELTA_BYTE_ARRAY` stores only the part of a string after the prefix that it shares with the previous one, so e.g.
/// a long string repeated in all rows takes a few bytes per row.
static bool stringsMayExpandOnDecoding(const parq::ColumnMetaData & meta)
{
    return hasEncoding(meta, parq::Encoding::DELTA_BYTE_ARRAY);
}

/// Whether the decoder converts the strings into values of variable size that the strings do not bound, e.g.
/// `GeoConverter` parses WKT or WKB into `LineString` or `Polygon`, whose coordinates may take much more than the text.
static bool decoderMayExpandStrings(const Reader::PrimitiveColumnInfo & column_info)
{
    return !column_info.output_type->haveMaximumSizeOfValue()
        && column_info.decoder.string_converter && !column_info.decoder.string_converter->isTrivial();
}

/// Whether a column chunk may be dictionary-encoded. Some writers do not declare `dictionary_page_offset` even if there
/// is a dictionary page (see `fixUpColumnChunk`), so the encodings of the data pages are checked as well.
static bool mayBeDictionaryEncoded(const parq::ColumnMetaData & meta)
{
    return meta.__isset.dictionary_page_offset
        || hasEncoding(meta, parq::Encoding::PLAIN_DICTIONARY) || hasEncoding(meta, parq::Encoding::RLE_DICTIONARY);
}

double Reader::estimateMaxColumnMemoryBytesOfChunk(
    const ColumnChunk & column, const RowGroup & row_group, const PrimitiveColumnInfo & column_info) const
{
    const auto & meta = column.meta->meta_data;
    const double chunk_rows = static_cast<double>(std::min(COLUMNS_CACHE_CHUNK_ROWS, size_t(std::max<Int64>(0, row_group.meta->num_rows))));
    const size_t rep = column_info.levels.back().rep;
    /// The values of a chunk: at most one per row, unless the column is of arrays, whose values may all be in one chunk.
    /// The metadata of the row group has only the totals, and they are not spread over the chunks evenly in general:
    /// e.g. the long strings, or the non-null values, may all be in one chunk.
    double num_values = static_cast<double>(std::max<Int64>(0, meta.num_values));
    if (rep == 0)
        num_values = std::min(num_values, chunk_rows);

    double res = 0;
    if (column_info.output_type->haveMaximumSizeOfValue())
    {
        /// Fixed-size values, e.g. numbers or FixedString.
        res = static_cast<double>(column_info.output_type->getMaximumSizeOfValueInMemory()) * num_values;
    }
    else
    {
        const double uncompressed_bytes = static_cast<double>(std::max<Int64>(0, meta.total_uncompressed_size));
        /// The smallest of the bounds that are known. Without any, the size is unknown, see `decodedSizeIsUnknown`.
        std::optional<double> string_bytes;
        if (meta.__isset.size_statistics && meta.size_statistics.__isset.unencoded_byte_array_data_bytes)
            string_bytes = static_cast<double>(std::max<Int64>(0, meta.size_statistics.unencoded_byte_array_data_bytes));
        /// Strings encoded with `DELTA_BYTE_ARRAY` are bounded neither by the dictionary nor by the uncompressed size,
        /// and neither are the values that the decoder converts the strings into, see `decoderMayExpandStrings`.
        const bool may_expand = stringsMayExpandOnDecoding(meta) || decoderMayExpandStrings(column_info);
        if (mayBeDictionaryEncoded(meta) && !may_expand)
        {
            /// No string is longer than the longest value of the dictionary, except the strings of the data pages that
            /// the writer did not encode with the dictionary (e.g. it has grown too large): they take at most the
            /// uncompressed size of the column chunk.
            if (column.dictionary.isInitialized())
            {
                double non_null_values = num_values;
                if (meta.statistics.__isset.null_count)
                    non_null_values = std::min(
                        non_null_values, std::max(0., static_cast<double>(meta.num_values) - static_cast<double>(meta.statistics.null_count)));
                const double dictionary_bound = static_cast<double>(column.dictionary.getMaxValueSize()) * non_null_values + uncompressed_bytes;
                string_bytes = std::min(string_bytes.value_or(dictionary_bound), dictionary_bound);
            }
        }
        else if (!string_bytes && !may_expand)
        {
            /// Non-dictionary-encoded strings.
            string_bytes = uncompressed_bytes;
        }
        /// The offsets of `ColumnString`.
        res = string_bytes.value_or(0) + 8. * num_values;
    }
    res += (column_info.cast_bytes_per_value + column_info.enum_bytes_per_value) * num_values;

    /// Outer array offsets, and nested array offsets, at most one per value.
    if (rep > 0)
        res += 8. * chunk_rows;
    if (rep > 1)
        res += static_cast<double>(rep - 1) * 8. * num_values;

    return res;
}

bool Reader::decodedSizeIsUnknown(const ColumnChunk & column, const PrimitiveColumnInfo & column_info) const
{
    if (decoderMayExpandStrings(column_info))
        return true;
    const auto & meta = column.meta->meta_data;
    return !column_info.output_type->haveMaximumSizeOfValue()
        && !(meta.__isset.size_statistics && meta.size_statistics.__isset.unencoded_byte_array_data_bytes)
        && (stringsMayExpandOnDecoding(meta) || (mayBeDictionaryEncoded(meta) && !column.dictionary.isInitialized()));
}

size_t Reader::memoryEstimateLimit() const
{
    size_t watermark = std::max(options.format.parquet.memory_low_watermark, options.format.parquet.memory_high_watermark);
    return std::min(watermark, MAX_ALLOCATION_SIZE / 4) + 1;
}

double Reader::maxColumnsCacheChunkBytes(size_t memory_limit) const
{
    return static_cast<double>(memory_limit) / 4 * memory_fraction_per_reader;
}

namespace
{

/// May read `verdicts[verdicts.size()]`, which is in the padding.
void narrowFilterByVerdicts(IColumnFilter & filter, IColumnFilterView verdicts)
{
    size_t verdict_idx = 0;
    for (auto & row : filter)
    {
        const bool passed = row != 0;
        row = passed ? verdicts.data()[verdict_idx] : 0;
        verdict_idx += passed;
    }
    chassert(verdict_idx == verdicts.size(), fmt::format("{} verdicts for {} passing rows", verdicts.size(), verdict_idx));
}

}

/// A gap of failing values up to this size is decoded and dropped rather than skipped.
static constexpr size_t max_gap_bytes_to_coalesce = 128;
/// Wider values cost more to copy again when dropping the gap than the skip saves.
static constexpr size_t max_coalesced_value_bytes = 8;

void Reader::decodePrimitiveColumn(ColumnChunk & column, const PrimitiveColumnInfo & column_info, ColumnSubchunk & subchunk, RowGroup & row_group, RowSubgroup & row_subgroup)
{
    ScopedZstdContext zstd_context;

    /// Allocate columns for values, null map, and array offsets.
    /// Size hints from the metadata are trusted only if their reserves stay below the allocator's size limit.
    constexpr double estimate_limit = static_cast<double>(MAX_ALLOCATION_SIZE) / 4;

    size_t output_num_values_estimate = 0;
    if (column_info.levels.back().rep == 0)
        output_num_values_estimate = row_subgroup.filter.rows_pass; // no arrays, rows == values
    else
    {
        double num_values = static_cast<double>(column.meta->meta_data.num_values); // whole column chunk
        if (row_subgroup.filter.rows_pass != size_t(row_group.meta->num_rows))
            /// There are arrays, so we can't know exactly how many primitive values there are in
            /// rows that pass the filter. Make a guess using average array length.
            num_values *= 1.2 * static_cast<double>(row_subgroup.filter.rows_pass) / static_cast<double>(row_group.meta->num_rows);
        size_t value_bytes = std::max(sizeof(IColumn::Offset),
            column_info.decoded_type->haveMaximumSizeOfValue() ? column_info.decoded_type->getMaximumSizeOfValueInMemory() : 0);
        if (num_values * static_cast<double>(value_bytes) < estimate_limit)
            output_num_values_estimate = size_t(num_values);
    }

    subchunk.arrays_offsets.resize(column_info.levels.back().rep);
    for (size_t i = 0; i < subchunk.arrays_offsets.size(); ++i)
    {
        subchunk.arrays_offsets[i] = ColumnArray::ColumnOffsets::create();
        subchunk.arrays_offsets[i]->reserve(i ? output_num_values_estimate : row_subgroup.filter.rows_total);
    }

    if (column.need_null_map)
    {
        subchunk.null_map = ColumnUInt8::create();
        subchunk.null_map->reserve(output_num_values_estimate);
    }

    if (row_subgroup.file_steps->decode_dictionary_as_replicated == &column_info && !column.need_null_map && column.dictionary.isInitialized()
        && column.dictionary.count * 2 <= row_subgroup.filter.rows_pass
        && !(column.page.initialized && !column.page.is_dictionary_encoded))
    {
        subchunk.dictionary_values = getDictionaryValues(column, column_info);
        subchunk.column = ColumnUInt32::create();
    }
    else
        subchunk.column = column_info.decoded_type->createColumn();
    subchunk.column->reserve(output_num_values_estimate);
    if (auto * string_column = typeid_cast<ColumnString *>(subchunk.column.get()))
    {
        double avg_len = estimateAverageStringLengthPerRow(column, row_group);
        double bytes_to_reserve = 1.2 * avg_len * static_cast<double>(row_subgroup.filter.rows_pass);
        if (bytes_to_reserve < estimate_limit)
            string_column->getChars().reserve(size_t(bytes_to_reserve));
    }

    /// Find ranges of rows that pass filter and decode them.

    /// When we have per-page prefetches (offset index), some pages may have had their prefetch
    /// handles reset by determinePagesToPrefetch because they are fully filtered out. The
    /// use_filter_in_decoder path reads ALL pages sequentially, so it would crash trying to access
    /// those reset handles. Only use this optimization when reading the whole column chunk
    /// sequentially (no offset index, i.e. data_pages is empty).
    ///
    /// Also disabled for nullable columns (need_null_map): the filter-in-decoder path processes
    /// ALL rows (passing + non-passing) through processDefLevelsForInnermostColumn, so the
    /// null_map ends up with entries for all rows rather than just filtered rows. Additionally,
    /// the decoder applies the filter at consecutive encoded-value indices, but with nulls the
    /// encoded values don't correspond 1:1 to rows (null rows have no encoded values), causing
    /// the filter to be applied at wrong positions. The standard row-range iteration path
    /// correctly handles both issues by only reading rows in passing filter ranges.
    const bool use_filter_in_decoder = (column_info.levels.back().rep == 0) &&
        !row_subgroup.filter.filter.empty() &&
        column.page.initialized &&
        column.data_pages.empty() &&
        !column.need_null_map;
    const size_t subgroup_end_row_idx = row_subgroup.start_row_idx + row_subgroup.filter.rows_total;
    bool coalesced_runs = false;

    auto read_rows = [&](size_t end_row_idx, const RowSubgroup * filter_subgroup)
    {
        while (true) // loop over pages
        {
            readRowsInPage(end_row_idx, subchunk, column, column_info, filter_subgroup);

            /// Without the offset index a repeated column's page may not end a row (arrow-go continues it on a num_rows 0 page).
            auto & page = column.page;
            const bool page_ends_row = page.end_row_idx.has_value() &&
                (column_info.levels.back().rep == 0 || !column.data_pages.empty());
            if (page.next_row_idx == end_row_idx &&
                (page.value_idx < page.num_values ||
                 page_ends_row ||
                 column.next_page_offset >= column.data_pages_bytes))
                break;

            chassert(page.value_idx == page.num_values);
            skipToRowOrNextPage(std::nullopt, column, column_info);
            chassert(page.value_idx == 0);
        }
    };

    if (use_filter_in_decoder)
    {
        skipToRowOrNextPage(row_subgroup.start_row_idx, column, column_info);
        read_rows(subgroup_end_row_idx, &row_subgroup);
    }
    else
    {
        const IColumnFilter & mask = row_subgroup.filter.filter;
        const char * mask_begin = reinterpret_cast<const char *>(mask.data());
        const char * mask_end = mask_begin + mask.size();
        auto find_next = [&](size_t row, bool passes)
        {
            const char * pos = mask_begin + row;
            return size_t((passes ? find_first_not_symbols<'\0'>(pos, mask_end) : find_first_symbols<'\0'>(pos, mask_end)) - mask_begin);
        };

        /// Only values copied as is: converting a failing row could throw.
        const auto & converter = column_info.decoder.fixed_size_converter;
        const bool can_coalesce_runs = !mask.empty() && column_info.levels.back().rep == 0 && !column_info.group_nullable
            && converter && converter->isTrivial() && converter->input_size <= max_coalesced_value_bytes;
        IColumnFilter decoded_rows_filter;
        size_t passing_rows_decoded = 0;

        size_t row_subidx = 0;
        while (true) // loop over row ranges that pass the filter
        {
            size_t num_rows = row_subgroup.filter.rows_total - row_subidx;
            if (!mask.empty())
            {
                row_subidx = find_next(row_subidx, true);
                num_rows = find_next(row_subidx, false) - row_subidx;
            }
            if (!num_rows)
                break;
            size_t start_row_idx = row_subgroup.start_row_idx + row_subidx;

            skipToRowOrNextPage(start_row_idx, column, column_info);

            if (can_coalesce_runs)
            {
                const size_t page_end = std::min(row_subgroup.filter.rows_total,
                    column.page.end_row_idx.value_or(subgroup_end_row_idx) - row_subgroup.start_row_idx);
                size_t range_end = row_subidx + num_rows;
                while (range_end < page_end)
                {
                    const size_t next_run = find_next(range_end, true);
                    if (next_run >= page_end || (next_run - range_end) * converter->input_size > max_gap_bytes_to_coalesce)
                        break;
                    range_end = find_next(next_run, false);
                    if (!coalesced_runs)
                        decoded_rows_filter.resize_fill(passing_rows_decoded, 1);
                    coalesced_runs = true;
                }
                if (coalesced_runs)
                    decoded_rows_filter.insert(mask.begin() + row_subidx, mask.begin() + range_end);
                else
                    passing_rows_decoded += num_rows;
                num_rows = range_end - row_subidx;
            }
            size_t end_row_idx = start_row_idx + num_rows;
            row_subidx += num_rows;

            read_rows(end_row_idx, nullptr);
        }

        if (coalesced_runs)
        {
            if (subchunk.null_map)
            {
                const auto & null_map = assert_cast<const ColumnUInt8 &>(*subchunk.null_map).getData();
                subchunk.column->expand(null_map, /*inverted*/ true);
                subchunk.null_map = subchunk.null_map->filter(decoded_rows_filter, row_subgroup.filter.rows_pass)->assumeMutable();
            }
            subchunk.column = subchunk.column->filter(decoded_rows_filter, row_subgroup.filter.rows_pass)->assumeMutable();
        }
    }

    column.dictionary.flushStringValueFilterStats();

    for (const auto & offsets : subchunk.arrays_offsets)
    {
        /// If repetition levels say that the column chunk starts in the middle of an array
        /// (e.g. first rep level is not 0; there are other cases with nested arrays),
        /// processRepDefLevelsForArray will correspondingly reassign the offset of the start of the
        /// first array. That wouldn't be a valid ColumnArray.
        /// This may also indicate a bug where we stopped reading previous column subchunk in the
        /// middle of an array.
        const auto & data = assert_cast<const ColumnArray::ColumnOffsets &>(*offsets).getData();
        if (data[-1] != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid repetition/definition levels for arrays in column {}", column_info.name);
    }

    if (subchunk.null_map && !column_info.output_nullable && !column_info.group_nullable && !options.format.null_as_default)
    {
        const auto & null_map = assert_cast<const ColumnUInt8 &>(*subchunk.null_map).getData();
        /// null_map uses standard ClickHouse convention: 1 = NULL, 0 = NOT NULL.
        /// Check if any values are null — those can't be inserted into a non-Nullable column.
        if (memchr(null_map.data(), 1, null_map.size()) != nullptr)
        {
            if (!column_info.output_holds_null)
                throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN, "Cannot convert NULL value to non-Nullable type for column {}", column_info.name);
        }
        else
            subchunk.null_map = nullptr;
    }

    if (subchunk.null_map && !coalesced_runs)
    {
        const auto & null_map = assert_cast<const ColumnUInt8 &>(*subchunk.null_map).getData();
        /// Fill defaults at null rows so the column reaches full size. For a group_nullable leaf,
        /// the null map is the group null map: defaults fill the struct-null rows.
        subchunk.column->expand(null_map, /*inverted*/ true);
    }

    if (column_info.group_nullable && subchunk.null_map)
    {
        /// Leaf of a physically-nullable struct read as Nullable(Tuple(...)): its def-level null map
        /// is the group null map. Move it aside now, before the output_nullable block below can
        /// consume `null_map` into a leaf-level ColumnNullable. formOutputColumn reads it from the
        /// group's first leaf to wrap the assembled ColumnTuple in ColumnNullable. If the leaf is
        /// itself Nullable, it gets a fresh all-non-null map below (the file leaf is REQUIRED, so it
        /// has no element-level nulls; the struct nulls are represented by the outer ColumnNullable).
        subchunk.group_null_map = std::move(subchunk.null_map);
        subchunk.null_map.reset();
    }

    if (subchunk.dictionary_values)
    {
        /// `dictionary_values` is still shared with the column chunk (other row subgroups read it too),
        /// so it must not be aliased as mutable, and copying it for every row subgroup would be
        /// expensive. Use the immutable `ColumnReplicated::create` overload, which shares the values.
        /// The resulting `ColumnReplicated` itself is exclusively owned, so the outer `assumeMutable`
        /// is sound; any later mutation has to go through `IColumn::mutate`, which unshares the values.
        ColumnPtr values = std::move(subchunk.dictionary_values);
        subchunk.dictionary_values = nullptr;
        ColumnIndex indexes(std::move(subchunk.column));
        /// Drop the values no read row references: the step must not evaluate them.
        if (row_subgroup.file_steps->last_step_can_throw)
            values = indexes.removeUnusedRowsInIndexedData(values);
        subchunk.column = ColumnReplicated::create(values, std::move(indexes))->assumeMutable();
        ProfileEvents::increment(ProfileEvents::ParquetRowsDecodedAsDictionaryIndexes, row_subgroup.filter.rows_pass);
    }

    if (subchunk.arrays_offsets.empty() && subchunk.column->size() != row_subgroup.filter.rows_pass)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected number of rows in column subchunk {} {}", subchunk.column->size(), row_subgroup.filter.rows_pass);

    if (column_info.output_nullable)
    {
        if (!subchunk.null_map)
            subchunk.null_map = ColumnUInt8::create(subchunk.column->size(), false);
        subchunk.column = ColumnNullable::create(std::move(subchunk.column), std::move(subchunk.null_map));
        subchunk.null_map.reset();
    }

    chassert(subchunk.column->getDataType() == column_info.output_type->getColumnType());

    if (column_info.levels_only_arrays)
    {
        /// Nothing takes the values: free them now instead of when the row subgroup is delivered.
        subchunk.column.reset();
        subchunk.null_map.reset();
        subchunk.arrays_offsets.resize(column_info.levels_only_arrays);
    }

    OutputColumnState & state = row_subgroup.output.at(column_info.idx_in_output_block);
    chassert(!state.column);
    size_t prev_count = state.primitive_columns_remaining.fetch_sub(1);
    chassert(prev_count > 0);
    if (prev_count == 1)
    {
        const auto & output_idx = sample_block_to_output_columns_idx.at(column_info.idx_in_output_block);

        /// The null map left on a top-level primitive column marks the values replaced with
        /// defaults (`input_format_null_as_default`). They are reported in the block missing values
        /// (only for the columns of the sample block, and only with `input_format_defaults_for_omitted_fields`),
        /// which the columns cache does not keep, so such a column is not written to the cache.
        bool has_substituted_defaults = false;
        if (!row_group.columns_cache_writes.empty())
        {
            const OutputColumnInfo & output_info = output_columns.at(output_idx.value());
            if (output_info.is_primitive)
            {
                const auto & null_map_column = row_subgroup.columns.at(output_info.primitive_start).null_map;
                if (null_map_column)
                {
                    const auto & null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
                    has_substituted_defaults = memchr(null_map.data(), 1, null_map.size()) != nullptr;
                }
            }
        }

        state.column = formOutputColumn(row_subgroup, output_idx.value(), row_subgroup.filter.rows_pass);

        if (!row_group.columns_cache_writes.empty())
            addToColumnsCacheWrite(row_group, row_subgroup, column_info.idx_in_output_block, state.column, has_substituted_defaults);
    }
}

void Reader::skipToRowOrNextPage(std::optional<size_t> row_idx, ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    /// True if column.page is initialized and contains the requested row_idx.
    bool found_page = false;
    auto & page = column.page;

    if (!row_idx.has_value())
        chassert(page.initialized);

    if (row_idx.has_value() && page.initialized && page.value_idx < page.num_values &&
        page.end_row_idx.has_value() && *page.end_row_idx > *row_idx)
        /// Fast path: we're just continuing reading the same page as before.
        found_page = true;

    if (!found_page && !column.data_pages.empty())
    {
        /// If we have offset index, find the row index there and jump to the correct page.
        if (!row_idx.has_value())
            row_idx = column.data_pages[column.data_pages_idx].end_row_idx;
        while (column.data_pages_idx < column.data_pages.size() &&
               column.data_pages[column.data_pages_idx].end_row_idx <= *row_idx)
            ++column.data_pages_idx;
        if (column.data_pages_idx == column.data_pages.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet offset index covers too few rows");
        const auto & page_info = column.data_pages[column.data_pages_idx];
        size_t first_row_idx = size_t(page_info.meta->first_row_index);
        if (first_row_idx > *row_idx)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Row passes filters but its page was not selected for reading. This is a bug.");

        auto data = prefetcher.getRangeData(page_info.prefetch);
        const char * ptr = data.data();
        if (!initializeDataPage(ptr, ptr + data.size(), first_row_idx, page_info.end_row_idx, row_idx, column, column_info))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Page doesn't contain requested row");
        found_page = true;
    }

    while (true)
    {
        /// Skip rows inside the page.
        if (row_idx.has_value() && page.initialized && page.value_idx < page.num_values &&
            skipRowsInPage(*row_idx, page, column, column_info))
            return;

        if (found_page)
            /// This was supposed to be the correct page.
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page");

        /// Advance to the next page.
        chassert(column.data_pages.empty());
        auto all_pages = prefetcher.getRangeData(column.data_pages_prefetch);
        chassert(column.next_page_offset <= all_pages.size());
        const char * ptr = all_pages.data() + column.next_page_offset;
        const char * end = all_pages.data() + all_pages.size();
        initializeDataPage(ptr, end, page.next_row_idx, /*end_row_idx=*/ std::nullopt, row_idx, column, column_info);
        column.next_page_offset = ptr - all_pages.data();
        if (!row_idx.has_value())
            return;
    }
}

size_t Reader::decodePageHeader(parq::PageHeader & header, const char * data, size_t size) const
{
    size_t header_size = deserializeThriftStruct(header, data, size);

    /// Validate enum fields before anything loads them (a malformed file can carry out-of-range
    /// values, and loading an unscoped enum out of range is undefined behavior).
    checkThriftEnum(header.type, parq::_PageType_VALUES_TO_NAMES, "page type");
    switch (header.type)
    {
        case parq::PageType::DATA_PAGE:
            checkThriftEnum(header.data_page_header.encoding, parq::_Encoding_VALUES_TO_NAMES, "encoding");
            checkThriftEnum(header.data_page_header.definition_level_encoding, parq::_Encoding_VALUES_TO_NAMES, "definition level encoding");
            checkThriftEnum(header.data_page_header.repetition_level_encoding, parq::_Encoding_VALUES_TO_NAMES, "repetition level encoding");
            break;
        case parq::PageType::DATA_PAGE_V2:
            checkThriftEnum(header.data_page_header_v2.encoding, parq::_Encoding_VALUES_TO_NAMES, "encoding");
            break;
        case parq::PageType::DICTIONARY_PAGE:
            checkThriftEnum(header.dictionary_page_header.encoding, parq::_Encoding_VALUES_TO_NAMES, "encoding");
            break;
        default:
            break;
    }

    return header_size;
}

std::tuple<parq::PageHeader, std::span<const char>> Reader::decodeAndCheckPageHeader(const char * & data_ptr, const char * data_end) const
{
    parq::PageHeader header;
    data_ptr += decodePageHeader(header, data_ptr, data_end - data_ptr);

    size_t compressed_page_size = size_t(header.compressed_page_size);
    if (header.compressed_page_size < 0 || compressed_page_size > size_t(data_end - data_ptr))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Page size out of bounds: {} > {}", header.compressed_page_size, data_end - data_ptr);

    std::span page_data(data_ptr, compressed_page_size);
    data_ptr += compressed_page_size;

    if (header.__isset.crc && options.format.parquet.verify_checksums)
    {
        uint32_t crc = Deflate::crc32(0, page_data.data(), page_data.size());
        if (crc != uint32_t(header.crc))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Page CRC checksum verification failed");
    }

    return {header, page_data};
}

bool Reader::initializeDataPage(const char * & data_ptr, const char * data_end, size_t next_row_idx, std::optional<size_t> end_row_idx, std::optional<size_t> target_row_idx, ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    PageState & page = column.page;
    /// We reuse PageState instance across pages to reuse memory in buffers like decompressed_buf.
    page.initialized = false;
    page.decoder.reset();
    page.decompressed_buf.clear();
    page.rep.clear();
    page.def.clear();
    page.value_idx = 0;

    page.next_row_idx = next_row_idx;
    page.end_row_idx = end_row_idx;

    /// Decode page header.

    parq::PageHeader header;
    std::tie(header, page.data) = decodeAndCheckPageHeader(data_ptr, data_end);

    /// Check if all rows of the page are filtered out, if we have enough information.
    /// Only when seeking to a row: when advancing to the next page, it's initialized even if it has no rows.

    /// These signed i32 row counts are consumed below to compute `page.end_row_idx` (and the
    /// row-skip shortcut returns before the later num_values check). A negative value would
    /// sign-extend to a huge size_t and wrap `next_row_idx + num_rows`, moving the row cursor
    /// backwards or skipping the page instead of failing, so reject it here.
    std::optional<size_t> num_rows_in_page;
    if (header.type == parq::PageType::DATA_PAGE_V2)
    {
        if (header.data_page_header_v2.num_rows < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative number of rows in DataPageV2");
        num_rows_in_page = header.data_page_header_v2.num_rows;
    }
    else if (header.type == parq::PageType::DATA_PAGE &&
             column_info.levels.back().rep == 0) // no arrays => num_values == num_rows
    {
        if (header.data_page_header.num_values < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative number of values in data page");
        num_rows_in_page = header.data_page_header.num_values;
    }

    if (num_rows_in_page.has_value())
    {
        if (end_row_idx.has_value() && *end_row_idx - next_row_idx != *num_rows_in_page)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Number of rows in page header doesn't match offset index: {} != {}", *num_rows_in_page, *end_row_idx - next_row_idx);

        page.end_row_idx = next_row_idx + *num_rows_in_page;

        if (target_row_idx.has_value() && *page.end_row_idx <= *target_row_idx)
        {
            page.next_row_idx = *page.end_row_idx;
            return false;
        }
    }

    /// Get information about page layout and encoding out of page header.

    checkThriftEnum(column.meta->meta_data.codec, parq::_CompressionCodec_VALUES_TO_NAMES, "compression codec");
    page.codec = column.meta->meta_data.codec;
    /// Signed i32 from the thrift header; a negative value would sign-extend to a huge size_t and
    /// later cause a huge allocation in decompressPageIfCompressed.
    if (header.uncompressed_page_size < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Negative uncompressed page size");
    page.values_uncompressed_size = size_t(header.uncompressed_page_size);

    if (page.codec == parq::CompressionCodec::UNCOMPRESSED && header.uncompressed_page_size != header.compressed_page_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "No compression, but compressed and uncompressed page size are different");

    const char * encoded_rep = nullptr; // uncompressed
    const char * encoded_def = nullptr; // uncompressed
    size_t encoded_rep_size = 0;
    size_t encoded_def_size = 0;
    parq::Encoding::type def_encoding = parq::Encoding::RLE;
    parq::Encoding::type rep_encoding = parq::Encoding::RLE;

    if (header.type == parq::PageType::DATA_PAGE)
    {
        if (header.data_page_header.num_values < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative number of values in data page");
        page.num_values = size_t(header.data_page_header.num_values);
        page.encoding = header.data_page_header.encoding;
        def_encoding = header.data_page_header.definition_level_encoding;
        rep_encoding = header.data_page_header.repetition_level_encoding;

        if (column_info.levels.size() == 1)
        {
            /// No rep/def levels, the whole page is values.
        }
        else
        {
            /// Rep/def levels and values are compressed together. Decompress and split.
            /// Format (lengths are 4 bytes):
            /// <def length> <def> [<rep length> <rep>] <values>
            decompressPageIfCompressed(page);

            UInt32 n = 0;
            if (column_info.levels.back().rep > 0)
            {
                if (page.data.size() < 4)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Decompressed data is too short (rep size)");
                n = unalignedLoadLittleEndian<UInt32>(page.data.data());
                if (n > page.data.size() - 4)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Decompressed data is too short (rep)");
                encoded_rep = page.data.data() + 4;
                encoded_rep_size = n;
                page.data = page.data.subspan(4 + n);
            }

            if (page.data.size() < 4)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Decompressed data is too short (def size)");
            n = unalignedLoadLittleEndian<UInt32>(page.data.data());
            if (n > page.data.size() - 4)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Decompressed data is too short (def)");
            encoded_def = page.data.data() + 4;
            encoded_def_size = n;
            page.data = page.data.subspan(4 + n);
        }
    }
    else if (header.type == parq::PageType::DATA_PAGE_V2)
    {
        if (header.data_page_header_v2.num_values < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative number of values in data page");
        page.num_values = size_t(header.data_page_header_v2.num_values);
        page.encoding = header.data_page_header_v2.encoding;

        /// These come from the thrift header as signed i32. A negative value would sign-extend to a
        /// huge size_t, so reject it before assigning to the size_t fields. Otherwise the bounds
        /// check below could be bypassed by integer overflow, and a huge std::span would reach the
        /// rep/def level decoder, reading far past the page buffer (heap out-of-bounds read).
        if (header.data_page_header_v2.definition_levels_byte_length < 0 ||
            header.data_page_header_v2.repetition_levels_byte_length < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Negative definition/repetition levels byte length in DataPageV2");
        encoded_def_size = size_t(header.data_page_header_v2.definition_levels_byte_length);
        encoded_rep_size = size_t(header.data_page_header_v2.repetition_levels_byte_length);

        if (header.data_page_header_v2.__isset.is_compressed &&
            !header.data_page_header_v2.is_compressed &&
            !writesCompressedV2PagesAsUncompressed(file_metadata().created_by))
        {
            page.codec = parq::CompressionCodec::UNCOMPRESSED;
        }

        /// Non-wrapping bounds check: `encoded_def_size + encoded_rep_size` could overflow.
        if (encoded_rep_size > page.data.size() || encoded_def_size > page.data.size() - encoded_rep_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Page data is too short (def+rep)");
        encoded_rep = page.data.data();
        encoded_def = page.data.data() + encoded_rep_size;
        size_t uncompressed_part = encoded_def_size + encoded_rep_size;
        page.data = page.data.subspan(uncompressed_part);
        if (page.values_uncompressed_size < uncompressed_part)
            throw Exception(ErrorCodes::INCORRECT_DATA, "DataPageV2 uncompressed page size is smaller than the rep/def levels");
        page.values_uncompressed_size -= uncompressed_part;
    }
    else if (header.type == parq::PageType::DICTIONARY_PAGE)
    {
        if (column.dictionary.isInitialized())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Column chunk has multiple dictionary pages or inaccurate data_page_offset");

        /// There's a dictionary page, but there was no dictionary_page_offset in ColumnMetaData.
        /// This is probably not allowed, but we have to support it because some writers wrote such
        /// files, see comment in fixUpColumnChunk.
        decodeDictionaryPageImpl(header, page.data, column, column_info);
        return false;
    }
    else if (header.type == parq::PageType::INDEX_PAGE)
    {
        /// Skip index page quietly, although it's probably not expected amid data pages.
        /// (This page type is currently unused in parquet.)
        return false;
    }
    else
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected page type: {}", thriftToString(header));
    }

    if (page.encoding == parq::Encoding::PLAIN_DICTIONARY)
        page.encoding = parq::Encoding::RLE_DICTIONARY;

    page.is_dictionary_encoded = page.encoding == parq::Encoding::RLE_DICTIONARY;
    if (page.is_dictionary_encoded && !column.dictionary.isInitialized())
    {
        if (column.meta->meta_data.__isset.dictionary_page_offset)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Dictionary not initialized");
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected dictionary-encoded page in column chunk with no dictionary");
    }

    /// Decode rep/def levels.

    UInt8 max_def = column_info.levels.back().def;
    UInt8 max_rep = column_info.levels.back().rep;

    /// Invariant, from `PageLocation.first_row_index` in `parquet.thrift`: when an OffsetIndex is
    /// present, every page begins on a row boundary (repetition level 0). So a page's row count is
    /// its number of zero repetition levels, and it must equal the span the offset index declares
    /// for that page.
    ///
    /// A repeated column's V1 data page header has no row count, so the check above had nothing to
    /// compare and the declared span seeded the row cursor unchecked. Count the zero repetition
    /// levels as part of the decode - the same quantity the writer counts in `flush_page` in
    /// `Write.cpp` - and require equality.
    const bool check_row_count = max_rep > 0 && !num_rows_in_page.has_value() && end_row_idx.has_value();
    size_t rows_in_page = 0;

    decodeRepOrDefLevels(rep_encoding, max_rep, page.num_values, std::span(encoded_rep, encoded_rep_size), page.rep, check_row_count ? &rows_in_page : nullptr);

    if (check_row_count && rows_in_page != *end_row_idx - next_row_idx)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Number of rows in page of column {} doesn't match offset index: page has {} rows, "
            "offset index declares rows [{}, {}). For a query without filters, use "
            "input_format_parquet_use_offset_index=0 to read the file without the offset index",
            fmt::join(column.meta->meta_data.path_in_schema, "."), rows_in_page, next_row_idx, *end_row_idx);

    /// The row count in a V2 data page header can agree with the offset index while the page still
    /// begins in the middle of a row (arrow-go splits rows across data pages V2 this way). The readers
    /// that rely on the offset index (`skipToRowOrNextPage` and `decodePrimitiveColumn`) assume that
    /// the page starts on a row boundary, so reject such a page instead of misreading it.
    if (end_row_idx.has_value() && max_rep > 0 && !page.rep.empty() && page.rep[0] != 0)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Page of column {} at row {} begins in the middle of a row, but the offset index requires pages to begin on "
            "row boundaries. Use input_format_parquet_use_offset_index=0 to read the file without the offset index",
            fmt::join(column.meta->meta_data.path_in_schema, "."), next_row_idx);

    /// Don't decode def levels in the common case of non-array column that's declared nullable but
    /// contains no nulls.
    if (max_rep > 0 || column.need_null_map)
        decodeRepOrDefLevels(def_encoding, max_def, page.num_values, std::span(encoded_def, encoded_def_size), page.def);

    ProfileEvents::increment(ProfileEvents::ParquetReadPages);
    page.initialized = true;
    return true;
}

/// Advances page.{value_idx, next_row_idx}. The caller must advance page.data (encoded values).
static void advanceValueIdxUntilRow(size_t end_row_idx, Reader::PageState & page)
{
    size_t new_value_idx = page.value_idx;
    if (page.rep.empty())
    {
        new_value_idx = std::min(page.num_values, page.value_idx + (end_row_idx - page.next_row_idx));
        page.next_row_idx += new_value_idx - page.value_idx;
    }
    else
    {
        const UInt8 * rep = page.rep.data();
        size_t remaining_rows = end_row_idx - page.next_row_idx;

        /// Take a 64-byte block of repetition levels wholesale only while all of its row starts fit
        /// in the remaining budget, so the row we have to stop at can't be inside a taken block.
        while (new_value_idx + 64 <= page.num_values)
        {
            size_t row_starts = static_cast<size_t>(std::popcount(~bytes64MaskToBits64Mask(rep + new_value_idx)));
            if (row_starts > remaining_rows)
                break;
            remaining_rows -= row_starts;
            new_value_idx += 64;
        }

        while (new_value_idx < page.num_values)
        {
            if (rep[new_value_idx] == 0)
            {
                if (remaining_rows == 0)
                    break;
                remaining_rows -= 1;
            }
            new_value_idx += 1;
        }

        page.next_row_idx = end_row_idx - remaining_rows;
    }
    page.value_idx = new_value_idx;
}

void Reader::createPageDecoder(PageState & page, ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    if (page.is_dictionary_encoded)
        page.decoder = makeDictionaryIndicesDecoder(page.encoding, column.dictionary.count, page.data);
    else
        page.decoder = column_info.decoder.makeDecoder(page.encoding, page.data, page.num_values, column_info.string_value_filter.get());
}

/// Returns true if this row is found in this page, and value_idx is at the first value of this row.
/// False if we reached the end of the page without reaching this row index; next_row_idx is set
/// accordingly.
bool Reader::skipRowsInPage(size_t target_row_idx, PageState & page, ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    chassert(target_row_idx >= page.next_row_idx);

    size_t prev_value_idx = page.value_idx;
    advanceValueIdxUntilRow(target_row_idx, page);

    if (page.value_idx == page.num_values)
    {
        page.decoder.reset();
        return false;
    }

    size_t encoded_values_to_skip = 0;
    if (page.def.empty())
    {
        encoded_values_to_skip = page.value_idx - prev_value_idx;
    }
    else
    {
        UInt8 max_def = column_info.levels.back().def;
        for (size_t i = prev_value_idx; i < page.value_idx; ++i)
            encoded_values_to_skip += page.def[i] == max_def;
    }

    if (encoded_values_to_skip > 0)
    {
        if (page.codec != parq::CompressionCodec::UNCOMPRESSED)
            ProfileEvents::increment(ProfileEvents::ParquetPagesDecompressedToSkipRows);
        decompressPageIfCompressed(page);
        if (!page.decoder)
            createPageDecoder(page, column, column_info);
        page.decoder->skip(encoded_values_to_skip);
    }

    return true;
}

/// *** Rep/def level explanation ***
///
/// Functions for interpreting repetition and definition levels. This is tricky.
/// The levels have information about nulls, array lengths, and row boundaries.
///
/// Context: at this stage we're looking at one primitive parquet column.
/// (Things like tuples and maps are assembled out of such columns separately.)
///
/// ClickHouse type looks like e.g. Array(Array(Nullable(String)),
/// i.e. 0+ Array-s, then maybe Nullable, then primitive column.
/// Represented as a primitive IColumn + null mask + array offsets for each Array level.
///
/// Parquet type looks like e.g. Array(Nullable(Nullable(Array(Nullable(Nullable(String)))))),
/// i.e. any sequence of Array-s and Nullable-s.
/// Represented as definition and repetition levels + encoded non-null primitive values.
///
/// We have to convert levels to array offsets and null map, while ignoring nullables in
/// places clickhouse doesn't support (nullable arrays and nullable nullables).
///
/// Concepts:
///  * "Value" is an element in logical rep/def levels arrays (the two arrays are parallel).
///    (If max_def or max_rep is 0, the corresponding array is not stored, but logically it's
///     an array of zeroes.)
///    See below for what values can represent.
///  * "Encoded value" is a non-null primitive value actually stored in the parquet file.
///    Corresponds to non-null element of innermost array.
///  * "Row" is a row in the table. Corresponds to a range of values.
///    (If not array, exactly one value.)
///
/// Values (aka elements of definition levels array) fall in 3 categories:
///  * Non-null element of innermost array: def[i] == max_def.
///    Corresponds to an encoded value.
///    null_map->push_back(0).
///  * Null element of innermost array: max_array_def <= def[i] < max_def.
///    No encoded value. A default value needs to be inserted into IColumn.
///    null_map->push_back(1).
///  * Empty array or null array: def[i] < max_array_def.
///    No encoded value, no IColumn or null_map element.
///
/// rep[i] == k indicates start of a new array element for the array at level k (<= max_rep).
/// rep[i] == 0 indicates first value of a new row (column chunk can be seen as array of rows).
///
/// A row may have values in multiple pages (unless DataPage V2 is used or offset index is present).
///
/// With all of that in mind, for a given page we have to produce:
///  * null_map, as described above.
///  * num_encoded_values - just count def[i] == max_def.
///  * Array offsets for each array level (rep = 1..max_rep).
///    (Array may have elements in multiple pages.)
///  * Advance value_idx and next_row_idx by correct amounts, keeping them in sync.
template <bool has_arrays, bool has_nulls>
static void processDefLevelsForInnermostColumn(
    size_t num_values, const UInt8 * def, UInt8 max_def, UInt8 max_array_def, size_t & out_num_encoded_values, ColumnUInt8::Container * out_null_map)
{
    size_t num_encoded_values = 0;
    if constexpr (has_nulls)
    {
        /// The null map is grown to an upper bound and trimmed at the end: a value of an empty or
        /// null ancestor array gets no element, so we write unconditionally and advance only for the
        /// values we keep, and the next kept value overwrites the skipped write.
        size_t prev_size = out_null_map->size();
        out_null_map->resize(prev_size + num_values);
        UInt8 * out = out_null_map->data() + prev_size;

        for (size_t i = 0; i < num_values; ++i)
        {
            bool is_null = def[i] != max_def;
            *out = is_null;
            if constexpr (has_arrays)
                out += def[i] >= max_array_def;
            else
                out += 1;
            /// A skipped value has def[i] < max_array_def <= max_def, so it is never counted here.
            num_encoded_values += !is_null;
        }

        out_null_map->resize(out - out_null_map->data());
    }
    else if constexpr (has_arrays)
    {
        for (size_t i = 0; i < num_values; ++i)
            num_encoded_values += def[i] >= max_array_def;
    }
    else
        num_encoded_values = num_values;

    out_num_encoded_values = num_encoded_values;
}

/// Produces array offsets at a given level of nested arrays.
/// `num_new_instances` is how many array instances start in this span, which the caller knows
/// exactly, so the output grows once. Returns how many elements this level produced, which is how
/// many array instances the next deeper level starts.
/// TODO [parquet]: Try simdifying. The loop below is branch-free, but its store address depends on a
/// running sum of predicates, which auto-vectorization can't express.
///
/// Instead of calling this for array_rep = 1..max_rep, we could probably process all array levels
/// in one loop over rep/def levels (doing something like arrays_offsets[rep[i]].push_back(...)).
/// But I expect it would be slower because (a) simd would be less effective (especially after we
/// simdify this implementation), (b) usually there's only one level of arrays.
static UInt64 processRepDefLevelsForArray(
    size_t num_values, const UInt8 * def, const UInt8 * rep, UInt8 array_rep, UInt8 array_def,
    UInt8 parent_array_def, size_t num_new_instances, PaddedPODArray<UInt64> & out_offsets)
{
    size_t prev_size = out_offsets.size();
    out_offsets.resize(prev_size + num_new_instances);

    /// May point at the -1-st element, PaddedPODArray allows that. Normally that element is only
    /// ever set to 0; if invalid rep levels make us set it to nonzero, the caller notices and throws.
    UInt64 * out = out_offsets.data() + prev_size - 1;
    UInt64 first_offset = *out;
    UInt64 offset = first_offset;

    /// A value with def[i] < parent_array_def has a null or empty ancestor array and starts no new
    /// array instance. In particular:
    ///  * `def[i] == array_def - 1` means this array is empty,
    ///  * `parent_array_def <= def[i] < array_def - 1` means this array is null,
    ///    which we convert to empty array because clickhouse doesn't support nullable arrays.
    /// `def` equals the level's index in `levels`, so array levels have strictly increasing def and
    /// `def[i] >= array_def` implies `def[i] >= parent_array_def`; the element count below therefore
    /// needs no separate check against parent_array_def.
    for (size_t i = 0; i < num_values; ++i)
    {
        /// Finalizes the previous array instance if a new one starts here, is overwritten otherwise.
        *out = offset;
        out += rep[i] < array_rep && def[i] >= parent_array_def;
        offset += rep[i] <= array_rep && def[i] >= array_def;
    }
    /// Note that the array may continue in the next page. In that case the next call to this
    /// function will read this offset back, add to it, and assign it again.
    *out = offset;

    chassert(out == out_offsets.data() + prev_size - 1 + num_new_instances);
    return offset - first_offset;
}

/// Fused version of processRepDefLevelsForArray + processDefLevelsForInnermostColumn for the common
/// case of exactly one array level. Then array_rep is 1, so `rep[i] <= array_rep` always holds, a new
/// instance starts exactly at `rep[i] == 0`, and `array_def == max_array_def`; one pass over the
/// levels can produce the offsets, the null map and the encoded value count. Nested arrays keep the
/// general path.
template <bool has_nulls>
static void processRepDefLevelsForSingleArray(
    size_t num_values, const UInt8 * def, const UInt8 * rep, UInt8 max_def, UInt8 max_array_def,
    size_t num_new_instances, PaddedPODArray<UInt64> & out_offsets,
    size_t & out_num_encoded_values, ColumnUInt8::Container * out_null_map)
{
    size_t prev_size = out_offsets.size();
    out_offsets.resize(prev_size + num_new_instances);
    UInt64 * out_offset = out_offsets.data() + prev_size - 1;
    UInt64 offset = *out_offset;

    UInt8 * out_null = nullptr;
    if constexpr (has_nulls)
    {
        size_t null_prev_size = out_null_map->size();
        out_null_map->resize(null_prev_size + num_values);
        out_null = out_null_map->data() + null_prev_size;
    }

    size_t num_encoded_values = 0;
    for (size_t i = 0; i < num_values; ++i)
    {
        /// False for a value of an empty or null array, which produces no element at any output.
        bool in_array = def[i] >= max_array_def;

        *out_offset = offset;
        out_offset += rep[i] == 0;
        offset += in_array;

        if constexpr (has_nulls)
        {
            bool is_null = def[i] != max_def;
            *out_null = is_null;
            out_null += in_array;
            num_encoded_values += !is_null;
        }
        else
            num_encoded_values += in_array;
    }
    *out_offset = offset;
    if constexpr (has_nulls)
        out_null_map->resize(out_null - out_null_map->data());

    chassert(out_offset == out_offsets.data() + prev_size - 1 + num_new_instances);
    out_num_encoded_values = num_encoded_values;
}

void Reader::readRowsInPage(size_t end_row_idx, ColumnSubchunk & subchunk, ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowSubgroup * row_subgroup)
{
    PageState & page = column.page;
    chassert(page.initialized);
    /// Some writers emit data pages with no values (Arrow C++ in repeated columns).
    if (page.num_values == 0)
        return;
    chassert(page.value_idx < page.num_values);

    /// Note: end_row_idx == page.next_row_idx doesn't necessarily mean we're done. E.g. suppose the
    /// row end_row_idx-1 contains an array that starts in page 0 and ends inside page 1.
    /// readRowsInPage in page 0 will reach end of page, with next_row_idx == end_row_idx. Then
    /// readRowsInPage in page 1 will continue until it sees the end of the array, i.e. the start of
    /// the next row (rep == 0), still with next_row_idx == end_row_idx.
    /// Note that a row can only straddle a page boundary like this on the sequential path. When an
    /// offset index is present, pages must begin on row boundaries, and `initializeDataPage` rejects
    /// a page whose repetition levels say otherwise.
    chassert(end_row_idx >= page.next_row_idx);

    size_t first_row_idx = page.next_row_idx;

    /// Convert number of rows to number of values.
    size_t prev_value_idx = page.value_idx;
    advanceValueIdxUntilRow(end_row_idx, page);

    /// Produce array offsets.
    const bool single_array_level = !page.rep.empty() && column_info.levels.back().rep == 1;
    if (!page.rep.empty() && !single_array_level)
    {
        UInt8 parent_array_def = 0;
        /// The outermost array level has array_rep == 1, so it starts an instance exactly at each
        /// row start, and advanceValueIdxUntilRow counted those. Each deeper level starts an instance
        /// per element of the level above, which is what processRepDefLevelsForArray returns.
        size_t num_new_instances = page.next_row_idx - first_row_idx;
        for (size_t level_idx = 1; level_idx < column_info.levels.size(); ++level_idx)
        {
            const LevelInfo & level = column_info.levels[level_idx];
            if (!level.is_array)
                continue;

            auto & offsets = assert_cast<ColumnArray::ColumnOffsets &>(*subchunk.arrays_offsets.at(level.rep - 1)).getData();
            num_new_instances = processRepDefLevelsForArray(
                page.value_idx - prev_value_idx, page.def.data() + prev_value_idx,
                page.rep.data() + prev_value_idx, level.rep, level.def, parent_array_def,
                num_new_instances, offsets);

            parent_array_def = level.def;
        }
    }

    /// Populate null map and find how many encoded values to read.
    size_t encoded_values_to_read = 0;
    const size_t prev_null_map_size = subchunk.null_map ? subchunk.null_map->size() : 0;
    if (single_array_level)
    {
        auto & offsets = assert_cast<ColumnArray::ColumnOffsets &>(*subchunk.arrays_offsets.at(0)).getData();
        size_t num_new_instances = page.next_row_idx - first_row_idx;
        if (subchunk.null_map)
            processRepDefLevelsForSingleArray<true>(
                page.value_idx - prev_value_idx, page.def.data() + prev_value_idx,
                page.rep.data() + prev_value_idx, column_info.levels.back().def, column_info.max_array_def,
                num_new_instances, offsets, encoded_values_to_read,
                &assert_cast<ColumnUInt8 &>(*subchunk.null_map).getData());
        else
            processRepDefLevelsForSingleArray<false>(
                page.value_idx - prev_value_idx, page.def.data() + prev_value_idx,
                page.rep.data() + prev_value_idx, column_info.levels.back().def, column_info.max_array_def,
                num_new_instances, offsets, encoded_values_to_read, nullptr);
    }
    else if (page.def.empty())
    {
        /// No nulls or arrays in this page.
        encoded_values_to_read = page.value_idx - prev_value_idx;
    }
    else
    {
        /// Dispatch to a version of the hot loop with unneeded features disabled.
#define X(has_arrays, has_nulls, null_map) \
            processDefLevelsForInnermostColumn<has_arrays, has_nulls>( \
                page.value_idx - prev_value_idx, page.def.data() + prev_value_idx, \
                column_info.levels.back().def, column_info.max_array_def, encoded_values_to_read, \
                null_map)
        if (subchunk.null_map)
        {
            auto & null_map = assert_cast<ColumnUInt8 &>(*subchunk.null_map).getData();
            if (column_info.max_array_def)
                X(true, true, &null_map);
            else
                X(false, true, &null_map);
        }
        else
        {
            if (column_info.max_array_def)
                X(true, false, nullptr);
            else
                X(false, false, nullptr);
        }
    }

    /// Inside a requested tuple, the leaf keeps its own NULL (one definition level below the maximum), but a NULL of an
    /// enclosing struct is still rejected. The null map has an entry per element, `encoded_values_to_read` counts the non-NULL ones.
    if (column_info.output_holds_null && !column_info.is_requested_column && !options.format.null_as_default && !page.def.empty()
        && (!subchunk.null_map || encoded_values_to_read != subchunk.null_map->size() - prev_null_map_size))
    {
        const UInt8 leaf_null_def = column_info.levels.back().def - 1;
        if (leaf_null_def > column_info.max_array_def)
            for (size_t i = prev_value_idx; i < page.value_idx; ++i)
                if (page.def[i] >= column_info.max_array_def && page.def[i] < leaf_null_def)
                    throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN, "Cannot convert NULL value to non-Nullable type for column {}", column_info.name);
    }

    /// Decode values.

    /// Dictionary indexes can't continue past a page that is not dictionary-encoded.
    if (subchunk.dictionary_values && !page.is_dictionary_encoded)
    {
        auto values = column_info.decoded_type->createColumn();
        column.dictionary.index(assert_cast<const ColumnUInt32 &>(*subchunk.column), *values);
        subchunk.column = std::move(values);
        subchunk.dictionary_values = nullptr;
    }

    /// See if we can decompress the whole page directly into IColumn's memory.
    /// Skip when filter is set: direct read bypasses decode and would write all values without applying the filter.
    const bool has_filter = row_subgroup && !row_subgroup->filter.filter.empty();
    if (!has_filter && !page.is_dictionary_encoded && prev_value_idx == 0 && page.value_idx == page.num_values &&
        page.codec != parq::CompressionCodec::UNCOMPRESSED)
    {
        std::span<char> span;
        if (column_info.decoder.canReadDirectlyIntoColumn(page.encoding, encoded_values_to_read, *subchunk.column, span))
        {
            if (span.size() != page.values_uncompressed_size)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected uncompressed page size");
            decompress(page.data.data(), page.data.size(), span.size(), page.codec, span.data());
            return;
        }
    }

    if (encoded_values_to_read > 0)
    {
        decompressPageIfCompressed(page);
        if (!page.decoder)
            createPageDecoder(page, column, column_info);

        const UInt8 * filter = nullptr;
        size_t filter_offset = 0;
        if (row_subgroup && !row_subgroup->filter.filter.empty())
        {
            chassert(first_row_idx >= row_subgroup->start_row_idx);
            chassert(page.def.empty());
            filter_offset = first_row_idx - row_subgroup->start_row_idx;
            filter = row_subgroup->filter.filter.data();
        }

        if (page.is_dictionary_encoded)
        {
            /// A subgroup whose rows all pass is read like an unfiltered one, through the fused path.
            if (filter && row_subgroup->filter.rows_pass == row_subgroup->filter.rows_total)
                filter = nullptr;
            if (subchunk.dictionary_values)
                page.decoder->decode(encoded_values_to_read, *subchunk.column, filter, filter_offset);
            /// Fused decode-and-gather; falls back to materializing the indexes as a column when
            /// filtering, or when the decoder or the dictionary mode does not support the fusion.
            else if (filter || !page.decoder->decodeAndIndex(encoded_values_to_read, column.dictionary, *subchunk.column))
            {
                if (!page.indices_column)
                    page.indices_column = ColumnUInt32::create();
                auto & indices_column_uint32 = assert_cast<ColumnUInt32 &>(*page.indices_column);
                auto & data = indices_column_uint32.getData();
                chassert(data.empty());
                page.decoder->decode(encoded_values_to_read, *page.indices_column, filter, filter_offset);
                column.dictionary.index(indices_column_uint32, *subchunk.column);
                data.clear();
            }
        }
        else
        {
            page.decoder->decode(encoded_values_to_read, *subchunk.column, filter, filter_offset);
        }
    }

    if (page.value_idx == page.num_values)
        page.decoder.reset();
}

const ColumnPtr & Reader::getDictionaryValues(ColumnChunk & column, const PrimitiveColumnInfo & column_info)
{
    if (!column.dictionary_values)
        column.dictionary_values = materializeDictionary(column.dictionary, *column_info.decoded_type);
    return column.dictionary_values;
}

void Reader::decompressPageIfCompressed(PageState & page)
{
    if (page.codec == parq::CompressionCodec::UNCOMPRESSED)
        return;
    page.decompressed_buf.resize(page.values_uncompressed_size);
    decompress(page.data.data(), page.data.size(), page.decompressed_buf.size(), page.codec, page.decompressed_buf.data());
    page.data = std::span(page.decompressed_buf.data(), page.decompressed_buf.size());
    page.codec = parq::CompressionCodec::UNCOMPRESSED;
}

MutableColumnPtr Reader::formOutputColumn(RowSubgroup & row_subgroup, size_t output_column_idx, size_t num_rows)
{
    /// Recurses over the nested output column tree, whose depth is bounded by SchemaConverter's
    /// recursion limit; guard the native stack here too as defense in depth.
    checkStackSize();

    const OutputColumnInfo & output_info = output_columns.at(output_column_idx);
    MutableColumnPtr res;

    if (output_info.is_missing_column && output_info.missing_column_default)
    {
        /// Not a missing value: `AddingDefaultsTransform` must not replace it.
        res = output_info.output_type->createColumn();
        res->insertMany(*output_info.missing_column_default, num_rows);
        return res;
    }

    if (output_info.is_missing_column)
    {
        res = output_info.output_type->createColumn();
        output_info.output_type->insertManyDefaultsInto(*res, num_rows);

        if (output_info.idx_in_output_block.has_value() &&
            /// If block_missing_values is enabled (not empty), and this column is not prewhere-only
            /// (idx < sample_block->columns()).
            *output_info.idx_in_output_block < row_subgroup.block_missing_values.getNumColumns())
        {
            row_subgroup.block_missing_values.setBits(*output_info.idx_in_output_block, num_rows);
        }

        return res;
    }

    if (output_info.report_as_missing && output_info.idx_in_output_block.has_value()
        && *output_info.idx_in_output_block < row_subgroup.block_missing_values.getNumColumns())
        row_subgroup.block_missing_values.setBits(*output_info.idx_in_output_block, num_rows);

    /// Nullable wraps the type of a physically nullable tuple group and of a variant read as `Nullable(JSON)`.
    TypeIndex kind = removeNullable(output_info.input_type)->getColumnType();

    /// Rows of a primitive column whose values are not data: NULLs filled with defaults, or rows of a NULL struct around the leaf.
    ColumnPtr rows_without_values;
    if (output_info.is_primitive)
    {
        /// Primitive column.
        chassert(output_info.primitive_start + 1 == output_info.primitive_end);
        size_t primitive_idx = output_info.primitive_start;
        ColumnSubchunk & subchunk = row_subgroup.columns.at(primitive_idx);
        res = std::move(subchunk.column);

        if (output_info.idx_in_output_block.has_value() &&
            *output_info.idx_in_output_block < row_subgroup.block_missing_values.getNumColumns() &&
            subchunk.null_map && !primitive_columns[primitive_idx].output_holds_null)
        {
            const auto & null_map = assert_cast<const ColumnUInt8 &>(*subchunk.null_map.get()).getData();
            row_subgroup.block_missing_values.setBitsFromNullMap(*output_info.idx_in_output_block, null_map);
        }
        if (subchunk.null_map)
            rows_without_values = std::move(subchunk.null_map);
        else if (subchunk.group_null_map)
            rows_without_values = subchunk.group_null_map->getPtr();
    }
    else if (kind == TypeIndex::Array)
    {
        chassert(output_info.nested_columns.size() == 1);
        MutableColumnPtr offsets_column;
        if (output_info.primitive_start < output_info.primitive_end)
            offsets_column = std::move(row_subgroup.columns.at(output_info.primitive_start).arrays_offsets.at(output_info.rep - 1));
        else
            /// All subcolumns inside the Array are missing. E.g. Array(Tuple(nonexistent_column Int64)).
            offsets_column = ColumnUInt64::create(num_rows, 0);

        /// If it's an array of tuples, every tuple element should have the same array offsets.
        const auto & offsets = assert_cast<const ColumnUInt64 &>(*offsets_column).getData();
        for (size_t i = output_info.primitive_start + 1; i < output_info.primitive_end; ++i)
        {
            const auto other_offsets_column = std::move(row_subgroup.columns.at(i).arrays_offsets.at(output_info.rep - 1));
            const auto & other_offsets = assert_cast<const ColumnUInt64 &>(*other_offsets_column).getData();
            if (offsets != other_offsets)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid array of tuples: tuple elements {} and {} have different array lengths", primitive_columns.at(output_info.primitive_start).name, primitive_columns.at(i).name);
        }

        MutableColumnPtr nested = formOutputColumn(row_subgroup, output_info.nested_columns.at(0), offsets.back());
        res = ColumnArray::create(std::move(nested), std::move(offsets_column));
    }
    else if (kind == TypeIndex::Tuple)
    {
        MutableColumns columns;
        for (size_t idx : output_info.nested_columns)
            columns.push_back(formOutputColumn(row_subgroup, idx, num_rows));
        if (columns.empty())
            res = ColumnTuple::create(num_rows);
        else
            res = ColumnTuple::create(std::move(columns));
    }
    else if (kind == TypeIndex::Dynamic || kind == TypeIndex::Object || kind == TypeIndex::Variant)
    {
        chassert(output_info.nested_columns.size() == 2);
        MutableColumnPtr metadata = formOutputColumn(row_subgroup, output_info.nested_columns[0], num_rows);
        MutableColumnPtr value = formOutputColumn(row_subgroup, output_info.nested_columns[1], num_rows);

        res = output_info.input_type->createColumn();
        res->reserve(num_rows);
        decodeVariantColumn(*metadata, *value, *res, output_info.input_type, output_info.name, num_rows, VariantSettings(options.format));
    }
    else
    {
        chassert(kind == TypeIndex::Map);
        chassert(output_info.nested_columns.size() == 1);
        MutableColumnPtr nested = formOutputColumn(row_subgroup, output_info.nested_columns.at(0), num_rows);
        res = ColumnMap::create(std::move(nested));
    }

    if (output_info.nullable_group)
    {
        /// Physically-nullable struct read as Nullable(Tuple(...)). input_type is Nullable(Tuple), but
        /// we assemble the inner ColumnTuple from the leaves and then wrap it in ColumnNullable using
        /// the group null map. Every leaf shares the same def-level null map (the subtree is
        /// all-REQUIRED), which decodePrimitiveColumn moved into `group_null_map` on each leaf before
        /// any leaf-level Nullable wrapping could consume it. Take it from the first leaf.
        ColumnSubchunk & first_leaf = row_subgroup.columns.at(output_info.primitive_start);
        MutableColumnPtr nullable_group_null_map;
        if (first_leaf.group_null_map)
            nullable_group_null_map = IColumn::mutate(std::move(first_leaf.group_null_map));
        else
            /// No struct-level nulls (all rows defined): all-non-null map.
            nullable_group_null_map = ColumnUInt8::create(num_rows, UInt8(0));
        chassert(nullable_group_null_map->size() == res->size());
        res = ColumnNullable::create(std::move(res), std::move(nullable_group_null_map));
    }

    chassert(res->getDataType() == output_info.input_type->getColumnType());

    if (output_info.needs_cast)
    {
        ColumnWithTypeAndName column{std::move(res), output_info.input_type, output_info.name};
        std::optional<NullMapView> null_map;
        if (rows_without_values)
            null_map = assert_cast<const ColumnUInt8 &>(*rows_without_values).getData();
        const bool check_enum = options.format.check_conversion_from_numbers_to_enum;
        if (null_map && !memoryIsZero(null_map->data(), 0, null_map->size()))
            castColumnToRequestedType(
                column, output_info.output_type, *null_map, RequestedTypeCastSettings{.check_conversion_from_numbers_to_enum = check_enum});
        else
            column.column = castColumn(
                column, output_info.output_type, InternalCastSettings{.check_conversion_from_numbers_to_enum = check_enum});
        chassert(column.column->use_count() == 1);
        res = IColumn::mutate(std::move(column.column));
    }

    return res;
}

ColumnPtr & Reader::getOrFormOutputColumn(const RowGroup & row_group, RowSubgroup & row_subgroup, size_t idx_in_output_block)
{
    chassert(row_subgroup.filter.rows_pass > 0);
    const auto & output_idx = sample_block_to_output_columns_idx.at(idx_in_output_block);
    OutputColumnState & state = row_subgroup.output.at(idx_in_output_block);
    chassert(state.primitive_columns_remaining.load() == 0);
    if (output_idx.has_value())
    {
        const auto & info = output_columns[*output_idx];
        /// The chunk of the column in the cache that holds the rows of the subgroup: the row subgroups
        /// of a row group served from the cache do not cross the chunks, see `intersectColumnIndexResultsAndInitSubgroups`.
        const ColumnPtr * cached_column = nullptr;
        size_t offset_in_cached_column = 0;
        if (!row_group.cached_columns.empty() && !row_group.cached_columns[idx_in_output_block].empty())
        {
            const size_t chunk = row_subgroup.start_row_idx / COLUMNS_CACHE_CHUNK_ROWS;
            cached_column = &row_group.cached_columns[idx_in_output_block].at(chunk);
            offset_in_cached_column = row_subgroup.start_row_idx - chunk * COLUMNS_CACHE_CHUNK_ROWS;
            chassert(offset_in_cached_column + row_subgroup.filter.rows_total <= (*cached_column)->size());
        }
        /// Normally output column is formed by decodePrimitiveColumn. But if the column is missing
        /// in the file, and we're returning default values, or if the column is served from the
        /// columns cache, we form it here, i.e. during prewhere or delivery, or in a task of the
        /// main step if rows are copied out of the cache (see `ReadManager::addTasksToReadColumns`).
        chassert(state.column || cached_column || (info.primitive_start == info.primitive_end));
        if (!state.column && cached_column)
        {
            /// The rows of the subgroup that passed the filters so far. A subgroup that is the whole
            /// chunk gets the column of the cache itself: a column is shared by reference counting and
            /// copied by anyone who changes it (`IColumn::mutate`), so the cache cannot be changed
            /// through the result. Otherwise `cut` and `index` copy the rows.
            if (row_subgroup.filter.rows_pass == row_subgroup.filter.rows_total
                && offset_in_cached_column == 0 && row_subgroup.filter.rows_total == (*cached_column)->size())
            {
                state.column = *cached_column;
            }
            else if (row_subgroup.filter.rows_pass == row_subgroup.filter.rows_total)
            {
                state.column = (*cached_column)->cut(offset_in_cached_column, row_subgroup.filter.rows_total);
            }
            else
            {
                /// Gather only the rows that passed. Copying the whole range before filtering would
                /// allocate memory for the rejected rows, which the uncached path does not decode at all.
                const IColumnFilter & mask = row_subgroup.filter.filter;
                chassert(mask.size() == row_subgroup.filter.rows_total);
                auto indexes = ColumnUInt64::create();
                auto & indexes_data = indexes->getData();
                indexes_data.reserve(row_subgroup.filter.rows_pass);
                size_t i = 0;
                for (; i + 64 <= mask.size(); i += 64)
                {
                    for (UInt64 bits = bytes64MaskToBits64Mask(mask.data() + i); bits; bits &= bits - 1)
                        indexes_data.push_back(offset_in_cached_column + i + std::countr_zero(bits));
                }
                for (; i < mask.size(); ++i)
                    if (mask[i])
                        indexes_data.push_back(offset_in_cached_column + i);
                state.column = (*cached_column)->index(*indexes, 0);
            }
        }
        else if (!state.column)
            state.column = formOutputColumn(row_subgroup, *output_idx, row_subgroup.filter.rows_pass);
    }
    chassert(state.column);
    chassert(state.column->size() == row_subgroup.filter.rows_pass);
    return state.column;
}

NameSet Reader::getColumnsReadAsStored(const ActionsDAG & dag) const
{
    NameSet columns_read_as_stored;
    for (const auto * input : dag.getInputs())
    {
        const auto idx = extended_sample_block.findPositionByName(input->result_name);
        if (!idx)
            continue;
        const auto & output_idx = sample_block_to_output_columns_idx.at(*idx);
        if (output_idx && outputColumnIsReadAsStored(*output_idx))
            columns_read_as_stored.insert(input->result_name);
    }
    return columns_read_as_stored;
}

/// Called before the columns of the row subgroup's first step are scheduled. Until then the order is free: the stages before work per
/// column, and the row subgroups of a row group run one after another, so a column chunk's pages are consumed in order whichever step
/// reads them.
void Reader::chooseFileSteps(RowSubgroup & row_subgroup, const RowGroup & row_group)
{
    row_subgroup.file_steps = &planned_file_steps;
    /// A row subgroup with no row to read runs no step. One in a row group with `filter_passes_all_rows` runs no step of a segment.
    /// With `prewhere_intermediates`, the planned steps run: the slots are made once, for them.
    if (!prewhere_step_order || !prewhere_intermediates.empty() || row_subgroup.filter.rows_pass == 0
        || row_group.filter_passes_all_rows)
        return;
    const auto plan = prewhere_step_order->choosePlan();
    if (plan == planned_file_steps.plan)
        return;
    std::lock_guard lock(reordered_file_steps_mutex);
    auto [it, inserted] = reordered_file_steps.try_emplace(plan.get());
    if (inserted)
    {
        FileSteps file_steps;
        file_steps.plan = plan;
        /// Besides `file_steps`, `addSteps` writes `OutputColumnInfo::step_idx`, which no row subgroup reads.
        if (addSteps(file_steps))
            it->second = std::move(file_steps);
    }
    if (!it->second)
        return;
    ProfileEvents::increment(ProfileEvents::ParquetPrewhereConditionsReordered);
    row_subgroup.file_steps = &*it->second;
}

bool Reader::outputColumnIsReadAsStored(size_t output_column_idx) const
{
    const OutputColumnInfo & info = output_columns.at(output_column_idx);
    if (info.is_missing_column || info.report_as_missing || info.nullable_group)
        return false;
    if (info.needs_cast && !canBeSafelyCast(info.input_type, info.output_type))
        return false;
    /// `decodeVariantColumn` throws on a value that the type the column is read as can't hold.
    const TypeIndex kind = removeNullable(info.input_type)->getColumnType();
    if (kind == TypeIndex::Dynamic || kind == TypeIndex::Object || kind == TypeIndex::Variant)
        return false;
    for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
    {
        const auto & column = primitive_columns[i];
        const auto & decoder = column.decoder;
        if ((decoder.fixed_size_converter && decoder.fixed_size_converter->canThrow())
            || (decoder.string_converter && !decoder.string_converter->isTrivial()))
            return false;
        /// `decodePrimitiveColumn` throws on a NULL read as a non-`Nullable` type.
        if (!column.levels.back().is_array && !column.output_nullable && !column.group_nullable && !options.format.null_as_default)
            return false;
    }
    return std::ranges::all_of(info.nested_columns, [&](size_t nested) { return outputColumnIsReadAsStored(nested); });
}

void Reader::applyPrewhereAndMeasure(RowSubgroup & row_subgroup, const RowGroup & row_group, size_t step_idx)
{
    const auto * measured = row_subgroup.file_steps->steps.at(step_idx - 1).measured;
    /// In a row group with `filter_passes_all_rows` the step doesn't run, so there is nothing to measure.
    if (!measured || row_group.filter_passes_all_rows)
    {
        applyPrewhere(row_subgroup, row_group, step_idx);
        return;
    }

    const size_t rows_in = row_subgroup.filter.rows_pass;
    Stopwatch watch;
    const UInt64 blocks_before = countRuntimeFilterBlocks();
    applyPrewhere(row_subgroup, row_group, step_idx);
    const UInt64 evaluate_ns = watch.elapsedNanoseconds();
    /// `filters_ready`: each runtime filter lookup of the step processed or skipped the block. A lookup whose filter isn't built yet
    /// does neither, and passes every row.
    const bool filters_ready = countRuntimeFilterBlocks() - blocks_before == measured->runtime_filter_lookups;
    const UInt64 decode_ns = row_subgroup.step_decode_ns.exchange(0, std::memory_order_relaxed);

    /// Not measured: a row group no longer processed, whose rows are dropped, not rejected; and a call whose filters weren't ready,
    /// which passed every row and says nothing of the step once its filter is built. A lookup that skipped the block because its filter
    /// is disabled is measured: passing every row at almost no cost is what that filter does.
    if (!row_group.need_to_process)
        return;
    const bool first = measured->first;
    row_subgroup.segment_filters_ready = (first || row_subgroup.segment_filters_ready) && filters_ready;
    if (!filters_ready)
        return;

    /// The segment's call is added once, with the step that ends the segment for this row subgroup: its last step, or a step passing
    /// no row. Added step by step, a `chooseOrder` in between would count the row subgroup's rows without its later steps' time.
    const size_t granules = countGranules(row_subgroup.filter.rows_total);
    const size_t rows_out = row_subgroup.filter.rows_pass;
    PrewhereStepMeasurement step_call;
    step_call.addCall(
        /*granules_in_=*/ granules, /*granules_out_=*/ rows_out != 0 ? granules : 0, rows_in, rows_out,
        /*read_ns_=*/ decode_ns, evaluate_ns);
    auto & segment_call = row_subgroup.segment_call;
    if (first)
        segment_call = {.granules_in = static_cast<Float64>(granules), .rows_in = static_cast<Float64>(rows_in)};
    segment_call.ns += static_cast<Float64>(decode_ns + evaluate_ns);
    const bool segment_ends = row_subgroup.segment_filters_ready && (measured->last || rows_out == 0);
    const auto & segment = row_subgroup.file_steps->plan->segments.at(measured->segment_idx);
    auto & store = prewhere_step_order->getStore();
    store.add(measured->planned_step_idx, step_call);
    if (segment_ends)
        store.addSegmentCall(measured->segment_idx, segment.order, segment_call);
}

bool Reader::copiesOutputColumnFromColumnsCache(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block) const
{
    if (row_subgroup.filter.rows_pass == 0)
        return false;
    if (row_group.cached_columns.empty() || row_group.cached_columns[idx_in_output_block].empty())
        return false;
    if (row_subgroup.output.at(idx_in_output_block).column)
        return false;

    /// The same conditions as in `getOrFormOutputColumn`.
    const size_t chunk = row_subgroup.start_row_idx / COLUMNS_CACHE_CHUNK_ROWS;
    const ColumnPtr & cached_column = row_group.cached_columns[idx_in_output_block].at(chunk);
    const bool is_whole_chunk = row_subgroup.filter.rows_pass == row_subgroup.filter.rows_total
        && row_subgroup.start_row_idx == chunk * COLUMNS_CACHE_CHUNK_ROWS
        && row_subgroup.filter.rows_total == cached_column->size();
    return !is_whole_chunk;
}

double Reader::estimateCachedColumnMemoryBytes(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block) const
{
    const size_t chunk = row_subgroup.start_row_idx / COLUMNS_CACHE_CHUNK_ROWS;
    const ColumnPtr & cached_column = row_group.cached_columns.at(idx_in_output_block).at(chunk);
    if (cached_column->empty())
        return 0;
    return static_cast<double>(cached_column->byteSize()) * static_cast<double>(row_subgroup.filter.rows_pass)
        / static_cast<double>(cached_column->size());
}

Chunk Reader::formChunk(const RowGroup & row_group, RowSubgroup & row_subgroup)
{
    Columns output(sample_block->columns());
    for (size_t i = 0; i < output.size(); ++i)
    {
        output[i] = std::move(getOrFormOutputColumn(row_group, row_subgroup, i));
        output[i] = output[i]->convertToFullColumnIfReplicated();
    }
    return Chunk(std::move(output), row_subgroup.filter.rows_pass);
}

size_t Reader::approxBytesRead(const RowGroup & row_group, size_t num_rows) const
{
    /// Not `row_group.meta->total_compressed_size`, which would inflate `read_bytes` by `total_columns / selected_columns`.
    size_t selected_columns_compressed_bytes = 0;
    for (const auto & primitive_column : primitive_columns)
        selected_columns_compressed_bytes += size_t(
            getColumnChunk(row_group.row_group_idx, primitive_column.column_idx).meta_data.total_compressed_size);
    return selected_columns_compressed_bytes * num_rows / std::max(size_t(1), size_t(row_group.meta->num_rows));
}

size_t Reader::approxBytesReadByFilterSteps(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t last_step) const
{
    /// `first_step_to_calculate` is the step that reads the column first: 0 for the main step, which never runs here,
    /// and `SIZE_MAX` for a column that is never read.
    const auto & first_step_to_calculate = row_subgroup.file_steps->first_step_to_calculate;
    const size_t num_rows = row_subgroup.filter.rows_total;
    size_t filter_columns_compressed_bytes = 0;
    for (size_t i = 0; i < primitive_columns.size(); ++i)
        if (first_step_to_calculate[i] >= 1 && first_step_to_calculate[i] <= last_step)
            filter_columns_compressed_bytes += size_t(
                getColumnChunk(row_group.row_group_idx, primitive_columns[i].column_idx).meta_data.total_compressed_size);
    return filter_columns_compressed_bytes * num_rows / std::max(size_t(1), size_t(row_group.meta->num_rows));
}

/// Shrinking reallocates a column, so it is skipped when only a little memory would be freed.
static constexpr size_t min_bytes_to_free_by_shrinking = 4096;

void Reader::applyPrewhere(RowSubgroup & row_subgroup, const RowGroup & row_group, size_t step_idx)
{
    const auto & steps = row_subgroup.file_steps->steps;
    {
        const Step & step = steps.at(step_idx - 1);

        /// After the last prewhere step, deallocate the columns that were only needed for prewhere.
        auto remove_prewhere_only_columns = [&]
        {
            if (step_idx == steps.size())
                while (row_subgroup.output.size() > sample_block->columns())
                    row_subgroup.output.pop_back(); // because OutputColumnState has no move constructor
        };

        auto materialize_replicated = [&]
        {
            if (step_idx == steps.size())
                for (auto & state : row_subgroup.output)
                    if (state.column)
                        state.column = state.column->convertToFullColumnIfReplicated();
        };

        /// The statistics of the row group prove that the step passes every row,
        /// and the columns that only the filter reads were not read.
        if (row_group.filter_passes_all_rows && step.is_query_filter)
        {
            remove_prewhere_only_columns();
            materialize_replicated();
            return;
        }

        Block block;
        for (size_t idx_in_output_block : step.input_idxs)
        {
            if (idx_in_output_block >= extended_sample_block.columns())
            {
                const auto & intermediate = prewhere_intermediates.at(idx_in_output_block - extended_sample_block.columns());
                const ColumnPtr & column = row_subgroup.output.at(idx_in_output_block).column;
                chassert(column && column->size() == row_subgroup.filter.rows_pass);
                block.insert({column, intermediate.type, intermediate.name});
                continue;
            }
            const ColumnWithTypeAndName & col = extended_sample_block.getByPosition(idx_in_output_block);
            block.insert({getOrFormOutputColumn(row_group, row_subgroup, idx_in_output_block), col.type, col.name});
        }
        addDummyColumnWithRowCount(block, row_subgroup.filter.rows_pass);

        ProfileEvents::increment(ProfileEvents::ParquetRowsFilterExpression, block.rows());
        ProfileEvents::increment(ProfileEvents::ParquetColumnsFilterExpression, block.columns());

        if (block.rows() == 0)
        {
            row_subgroup.filter.rows_pass = 0;
            return;
        }
        step.actions->execute(block);

        for (const auto & [name, idx] : step.idxs_in_output_block)
        {
            OutputColumnState & state = row_subgroup.output.at(idx);
            chassert(!state.column);
            state.column = block.getByName(name).column;
        }

        remove_prewhere_only_columns();

        if (!step.filter_column_name.has_value())
        {
            materialize_replicated();
            return;
        }

        ColumnPtr filter_column = block.getByName(step.filter_column_name.value()).column;
        filter_column = FilterDescription::preprocessFilterColumn(std::move(filter_column));
        IColumnFilterView filter = typeid_cast<const ColumnUInt8 &>(*filter_column).getData();
        chassert(filter.size() == row_subgroup.filter.rows_pass);
        size_t rows_pass = countBytesInFilter(filter.data(), 0, filter.size());
        if (rows_pass == 0 || !row_group.need_to_process)
        {
            /// Whole row group was filtered out.
            row_subgroup.filter.rows_pass = 0;
            return;
        }

        if (rows_pass == filter.size())
            return;

        /// Columns referenced only by this subgroup can then be filtered in place.
        block.clear();

        /// Filter columns that were already read.
        const bool filter_in_place = rows_pass * 2 >= filter.size();
        for (auto & state : row_subgroup.output)
        {
            if (!state.column)
                continue;
            if (filter_in_place && canInplaceFilter(state.column))
            {
                auto mutable_column = IColumn::mutate(std::move(state.column));
                mutable_column->filter(filter);
                if (mutable_column->allocatedBytes() >= mutable_column->byteSize() + min_bytes_to_free_by_shrinking)
                    mutable_column->shrinkToFit();
                state.column = std::move(mutable_column);
            }
            else
                state.column = state.column->filter(filter, /*result_size_hint=*/ rows_pass);
        }
        materialize_replicated();

        /// Expand the filter to correspond to all column subchunk rows, rather than only rows that
        /// passed previous filters (previous prewhere steps).
        if (row_subgroup.filter.rows_pass != row_subgroup.filter.rows_total)
            narrowFilterByVerdicts(row_subgroup.filter.filter, filter);
        else
        {
            auto mut_col = IColumn::mutate(std::move(filter_column));
            auto & mut_filter = typeid_cast<ColumnUInt8 &>(*mut_col);
            row_subgroup.filter.filter = std::move(mut_filter.getData());
        }
        row_subgroup.filter.rows_pass = rows_pass;
    }
}

/// The chunks of the column of the row group in the cache, empty unless all of them are there.
static VectorWithMemoryTracking<ColumnPtr> getCachedColumnChunks(ColumnsCache & cache, const UInt128 & identity, const Reader::RowGroup & row_group)
{
    const size_t num_rows = size_t(row_group.meta->num_rows);
    const size_t num_chunks = (num_rows + Reader::COLUMNS_CACHE_CHUNK_ROWS - 1) / Reader::COLUMNS_CACHE_CHUNK_ROWS;
    const size_t first_stripe = row_group.row_group_idx * Reader::COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP;
    auto entries = num_chunks <= Reader::COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP
        ? cache.getMany(identity, first_stripe, first_stripe + num_chunks)
        : std::vector<ColumnsCache::MappedPtr>{}; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `ColumnsCache::getMany` returns std::vector
    bool all_chunks = !entries.empty();
    for (size_t chunk = 0; chunk < entries.size() && all_chunks; ++chunk)
        all_chunks = entries[chunk] && entries[chunk]->rows == std::min(Reader::COLUMNS_CACHE_CHUNK_ROWS, num_rows - chunk * Reader::COLUMNS_CACHE_CHUNK_ROWS);

    VectorWithMemoryTracking<ColumnPtr> chunks;
    if (!all_chunks)
        return chunks;
    chunks.reserve(entries.size());
    for (const auto & entry : entries)
        chunks.push_back(entry->column);
    return chunks;
}

void Reader::serveFromColumnsCache(RowGroup & row_group, size_t idx_in_output_block, VectorWithMemoryTracking<ColumnPtr> chunks)
{
    if (row_group.cached_columns.empty())
        row_group.cached_columns.resize(extended_sample_block.columns());
    row_group.cached_columns[idx_in_output_block] = std::move(chunks);
    const OutputColumnInfo & info = output_columns.at(*sample_block_to_output_columns_idx.at(idx_in_output_block));
    for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
        row_group.columns[i].served_from_cache = true;
}

bool Reader::initColumnsCacheIdentities()
{
    const ColumnsCacheOptions & cache_options = *options.columns_cache;

    /// The identity of an output column in the cache is made of what determines its values: the
    /// file, its version and the format settings (all in `file_identity`), the columns of the file it
    /// is read from, and the types it is decoded into and converted to. The name of the column alone
    /// is not enough: a data lake can map a name to another column of the file after a schema change,
    /// and the same column can be read as different types. The owning table (the nil UUID for a
    /// table function) is a part of the identity too: the same file read by a table and by a table
    /// function gives different entries, so an entry never takes the access rules of another path
    /// in `system.columns_cache`. An Iceberg name mapping decides which tuple element a column of a
    /// file without field ids is read into, so its hash is a part of the identity too.
    columns_cache_identities.assign(extended_sample_block.columns(), 0);
    bool any_column = false;
    const IcebergNameMapping * name_mapping = format_filter_info && format_filter_info->column_mapper
        ? format_filter_info->column_mapper->getIcebergNameMapping().get()
        : nullptr;
    /// A tuple can have elements absent from the file, filled with these defaults.
    const UInt64 defaults_hash = format_filter_info && format_filter_info->column_mapper
        ? format_filter_info->column_mapper->getIcebergInitialDefaultsHash()
        : 0;
    for (size_t idx = 0; idx < extended_sample_block.columns(); ++idx)
    {
        const auto & output_idx = sample_block_to_output_columns_idx.at(idx);
        if (!output_idx.has_value())
            continue;
        const OutputColumnInfo & info = output_columns.at(*output_idx);
        if (info.is_missing_column || info.report_as_missing || info.primitive_start == info.primitive_end)
            continue;

        SipHash hash;
        hash.update(cache_options.file_identity);
        if (name_mapping)
            hash.update(name_mapping->hash);
        hash.update(info.input_type->getName());
        hash.update(info.output_type->getName());
        hash.update(info.nullable_group);
        hash.update(defaults_hash);
        bool decoded = true;
        for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
        {
            const PrimitiveColumnInfo & primitive = primitive_columns[i];
            /// A column read only for its statistics is never decoded.
            if (primitive.first_step_to_calculate == SIZE_MAX)
                decoded = false;
            hash.update(primitive.column_idx);
            hash.update(primitive.decoded_type->getName());
            hash.update(primitive.output_type->getName());
            hash.update(primitive.output_nullable);
            hash.update(primitive.group_nullable);
            hash.update(primitive.levels_only_arrays);
        }
        if (!decoded)
            continue;

        columns_cache_identities[idx] = getColumnsCacheColumnIdentity(
            cache_options.table_uuid, cache_options.file_path, extended_sample_block.getByPosition(idx).name, hash.get64());
        any_column = true;
    }

    if (!any_column)
        columns_cache_identities.clear();
    return any_column;
}

void Reader::initColumnsCache()
{
    if (!options.columns_cache)
        return;
    const ColumnsCacheOptions & cache_options = *options.columns_cache;
    ColumnsCache & cache = *cache_options.cache;

    if (!initColumnsCacheIdentities())
        return;

    columns_cache_writes_possible = cache_options.enable_writes && canWriteToColumnsCache();
    if (columns_cache_writes_possible)
        columns_cache_generation = cache.getInvalidationGeneration(cache_options.table_uuid);

    /// Not taken from `steps`: this must not depend on `preparePrewhere` having been called.
    const std::optional<size_t> top_k_filter_column = topKFilterStepColumn();

    size_t hits = 0;
    size_t misses = 0;
    size_t estimated_bytes_to_write = 0;
    /// A dictionary decoded early is read before `PREWHERE`, even if no row that passes it needs the column, so only
    /// small dictionary pages are read for that: within the memory budget of the reader, and a small part of the memory
    /// limit of the query. The budget is for all the dictionary pages of a row group together, since they are read
    /// in the same stage, all at once, before any of them is decoded (see `ReadStage::Dictionary`). Since several row
    /// groups may be in that stage at the same time, the pages are also charged to one budget of all row groups of the
    /// reader when the stage starts, see `ReadManager::finishRowGroupStage`. Both limits are for
    /// the whole query, so the files read in parallel split the budget, each taking its share.
    /// The same budget bounds the decoded dictionaries, see `ReadManager::runTask`: a compressed page may be much smaller.
    const size_t memory_limit = memoryLimitOfCurrentThread();
    max_early_dictionary_bytes = memoryEstimateLimit();
    if (memory_limit)
        max_early_dictionary_bytes = std::min(max_early_dictionary_bytes, memory_limit / 4);
    max_early_dictionary_bytes = size_t(static_cast<double>(max_early_dictionary_bytes) * memory_fraction_per_reader);
    for (RowGroup & row_group : row_groups)
    {
        if (!row_group.need_to_process)
            continue;

        size_t early_dictionary_bytes = 0;

        for (size_t idx = 0; idx < columns_cache_identities.size(); ++idx)
        {
            const UInt128 & identity = columns_cache_identities[idx];
            if (identity == 0)
                continue;
            const OutputColumnInfo & info = output_columns.at(*sample_block_to_output_columns_idx[idx]);

            /// Nothing forms this column in this row group, so it is neither taken from the cache nor written to it.
            if (isSkippedWithFilter(row_group, info.primitive_start))
                continue;

            /// An entry holds a chunk of the column of a row group, see `COLUMNS_CACHE_CHUNK_ROWS`. The column
            /// is served from the cache only if all its chunks are there: otherwise the column chunk is read
            /// from the file anyway.
            if (cache_options.enable_reads)
            {
                if (auto chunks = getCachedColumnChunks(cache, identity, row_group); !chunks.empty())
                {
                    serveFromColumnsCache(row_group, idx, std::move(chunks));
                    ++hits;
                    continue;
                }
                ++misses;
            }

            /// The filter by the running threshold of a TopN query is the first step, see `preparePrewhere`: it passes
            /// every row until the threshold is set, and few rows after that. So of a column that is decoded after it
            /// (every column but the sort column, which the filter reads), the first chunk of a row group is decoded
            /// whole and written at once, and a next one is not, which withdraws the column, see
            /// `addToColumnsCacheWrite`. The entry of the first chunk has evicted other entries for nothing by then,
            /// and if a later step filters the column (e.g. `notEmpty` of an array under `ARRAY JOIN`), its rows have
            /// been copied out of the chunk instead of filtered in place, because the entry shares it: every run of
            /// the query pays for a write that never completes. In a row group of one chunk nothing is written before
            /// the column is known to be whole.
            if (top_k_filter_column && idx != *top_k_filter_column && size_t(row_group.meta->num_rows) > COLUMNS_CACHE_CHUNK_ROWS)
                continue;

            if (columns_cache_writes_possible && cache.shouldAdmit())
            {
                if (row_group.columns_cache_writes.empty())
                    row_group.columns_cache_writes.resize(extended_sample_block.columns());
                row_group.columns_cache_writes[idx].active = true;
                for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                {
                    ColumnChunk & column = row_group.columns[i];
                    estimated_bytes_to_write += size_t(std::max<Int64>(0, column.meta->meta_data.total_uncompressed_size));
                    const auto & meta = column.meta->meta_data;
                    /// The dictionary also bounds the size of a chunk tighter than `size_statistics`, which has only the
                    /// total length of the strings of the row group, all of which a chunk may hold. So it is decoded
                    /// early also when that total would take a large part of the memory limit.
                    /// It does not bound the strings of the pages that are not encoded with it if they may expand on decoding.
                    const bool need_dictionary = meta.__isset.dictionary_page_offset && !stringsMayExpandOnDecoding(meta)
                        && !decoderMayExpandStrings(primitive_columns[i])
                        && (decodedSizeIsUnknown(column, primitive_columns[i])
                            || (memory_limit != 0 && !primitive_columns[i].output_type->haveMaximumSizeOfValue()
                                && estimateMaxColumnMemoryBytesOfChunk(column, row_group, primitive_columns[i]) > maxColumnsCacheChunkBytes(memory_limit)));
                    if (need_dictionary && meta.data_page_offset > meta.dictionary_page_offset)
                    {
                        const size_t dictionary_bytes = size_t(meta.data_page_offset) - size_t(meta.dictionary_page_offset);
                        column.decode_dictionary_early = dictionary_bytes <= max_early_dictionary_bytes - early_dictionary_bytes;
                        if (column.decode_dictionary_early)
                            early_dictionary_bytes += dictionary_bytes;
                    }
                }
            }
        }
    }

    ProfileEvents::increment(ProfileEvents::ColumnsCacheHits, hits);
    ProfileEvents::increment(ProfileEvents::ColumnsCacheMisses, misses);

    /// The estimate budget of the query, charged with the uncompressed size of the column chunks
    /// that are to be written, before anything is read. Once the query exceeds it, the writes are
    /// disabled for the rest of the query, here and in all other readers.
    if (estimated_bytes_to_write)
    {
        ColumnsCacheWriteBudget & budget = *cache_options.write_budget;
        const size_t max_estimated_bytes = cache_options.max_estimated_bytes_to_write != 0
            ? cache_options.max_estimated_bytes_to_write
            : cache.maxSizeInBytes() / 2;
        const size_t estimated_bytes = budget.estimated_bytes.fetch_add(estimated_bytes_to_write, std::memory_order_relaxed) + estimated_bytes_to_write;
        if (estimated_bytes > max_estimated_bytes)
            budget.writes_disabled.store(true, std::memory_order_relaxed);
    }

    if (columns_cache_writes_possible && !canWriteToColumnsCache())
    {
        columns_cache_writes_possible = false;
        for (RowGroup & row_group : row_groups)
        {
            row_group.columns_cache_writes.clear();
            for (ColumnChunk & column : row_group.columns)
                column.decode_dictionary_early = false;
        }
    }
}

bool Reader::serveFromColumnsCacheOnly()
{
    if (!options.columns_cache || !options.columns_cache->enable_reads)
        return false;
    ColumnsCache & cache = *options.columns_cache->cache;
    initColumnsCacheIdentities();

    size_t hits = 0;
    for (size_t idx = 0; idx < sample_block->columns(); ++idx)
    {
        const auto & output_idx = sample_block_to_output_columns_idx.at(idx);
        if (!output_idx.has_value())
            return false;
        const OutputColumnInfo & info = output_columns.at(*output_idx);
        if (info.primitive_start == info.primitive_end)
            continue;
        const UInt128 identity = idx < columns_cache_identities.size() ? columns_cache_identities[idx] : UInt128(0);
        if (identity == 0)
            return false;
        for (RowGroup & row_group : row_groups)
        {
            if (!row_group.need_to_process)
                continue;
            auto chunks = getCachedColumnChunks(cache, identity, row_group);
            if (chunks.empty())
                return false;
            serveFromColumnsCache(row_group, idx, std::move(chunks));
            ++hits;
        }
    }
    ProfileEvents::increment(ProfileEvents::ColumnsCacheHits, hits);
    return true;
}

bool Reader::canWriteToColumnsCache() const
{
    const ColumnsCacheOptions & cache_options = *options.columns_cache;
    const ColumnsCacheWriteBudget & budget = *cache_options.write_budget;
    if (budget.writes_disabled.load(std::memory_order_relaxed))
        return false;

    /// 0 means half of the size limit the cache has now, which shrinks under memory pressure, so it
    /// is resolved on every check.
    const size_t max_bytes = cache_options.max_bytes_to_write != 0
        ? cache_options.max_bytes_to_write
        : cache_options.cache->maxSizeInBytes() / 2;
    return budget.bytes_written.load(std::memory_order_relaxed) < max_bytes;
}

void Reader::addToColumnsCacheWrite(
    RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block, ColumnPtr & column, bool has_substituted_defaults)
{
    auto & write = row_group.columns_cache_writes.at(idx_in_output_block);
    if (!write.active)
        return;

    /// Only a whole chunk is kept, see `COLUMNS_CACHE_CHUNK_ROWS`: the row subgroups of a row group written to
    /// the cache are its chunks, and one filtered by PREWHERE before this column was decoded, or cut short by the
    /// column index, is not kept. Neither is a column with values replaced with defaults
    /// (`input_format_null_as_default`): the cache does not keep which values are replaced, which a later query
    /// may need for the block missing values, even if this query does not (e.g. the column is `PREWHERE`-only).
    const size_t num_rows = size_t(row_group.meta->num_rows);
    const size_t chunk = row_subgroup.start_row_idx / COLUMNS_CACHE_CHUNK_ROWS;
    const size_t chunk_rows = std::min(COLUMNS_CACHE_CHUNK_ROWS, num_rows - chunk * COLUMNS_CACHE_CHUNK_ROWS);
    const bool complete = row_subgroup.start_row_idx == chunk * COLUMNS_CACHE_CHUNK_ROWS
        && row_subgroup.filter.rows_total == chunk_rows
        && row_subgroup.filter.rows_pass == row_subgroup.filter.rows_total
        && column->size() == chunk_rows
        && !has_substituted_defaults;

    /// The column is served from the cache only with all its chunks, see `initColumnsCache`: once a chunk cannot
    /// be written, neither can the column, and the chunks already written only take space.
    if (!complete)
    {
        withdrawColumnsCacheWrite(write);
        return;
    }

    /// The budget is checked once for the column of the row group, before its first chunk: it is a soft threshold,
    /// and the column that crosses it is written in full.
    if (write.chunks_written == 0 && !canWriteToColumnsCache())
    {
        write.active = false;
        return;
    }

    /// Give back the capacity the column holds beyond its values: the decoder reserves memory by an estimate,
    /// which can be far off (for dictionary-encoded strings, it is the average length of the values of the
    /// dictionary, not of the rows), and an entry retains - and is charged for - all its memory.
    /// The column has just been formed and is not shared yet, so this reallocates it in place, without a copy.
    if (column->use_count() == 1 && column->allocatedBytes() >= column->byteSize() + min_bytes_to_free_by_shrinking)
    {
        auto mutable_column = IColumn::mutate(std::move(column));
        mutable_column->shrinkToFit();
        column = std::move(mutable_column);
    }

    /// The decoded column itself becomes the entry, shared with the result of the read: no copy is made. It was
    /// allocated by this query, and its memory is handed over to the server when the cache admits it, see `setMany`.
    /// It is written at once rather than with the other chunks of the column: kept until then, the decoded chunks
    /// of the whole row group would be charged to the query, although the query itself needs only the block it
    /// is processing.
    const ColumnsCacheOptions & cache_options = *options.columns_cache;
    auto entry = makeColumnsCacheEntry();
    {
        /// The rest of the entry is the server's from the start, see `makeColumnsCacheEntry`.
        ServerOwnedMemoryScope not_charged_to_query_or_user;
        entry->part_name = cache_options.file_path;
        entry->column_name = extended_sample_block.getByPosition(idx_in_output_block).name;
    }
    entry->table_uuid = cache_options.table_uuid;
    /// Kept also for an entry of a table: once the table is dropped, its entries can stay in the
    /// cache with an unresolvable UUID, and only the source grant can be checked for them.
    entry->source = cache_options.source;
    entry->schema_identity = cache_options.file_identity;
    entry->first_mark = 0;
    entry->end_mark = 1;
    entry->row_begin = row_group.start_global_row_idx + row_subgroup.start_row_idx;
    entry->rows = chunk_rows;
    entry->key = ColumnsCacheKey{columns_cache_identities.at(idx_in_output_block), row_group.row_group_idx * COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP + chunk};
    entry->column = column;

    std::vector<bool> resident; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- filled by `ColumnsCache::setMany`
    const size_t bytes_admitted = cache_options.cache->setMany({entry}, columns_cache_generation, &resident);
    if (bytes_admitted)
        cache_options.write_budget->bytes_written.fetch_add(bytes_admitted, std::memory_order_relaxed);

    /// The cache can reject the chunk, e.g. one larger than a shard of the cache, or one written after the cache was
    /// dropped. Then the column cannot be served from the cache, and the chunks of it written before are of no use.
    if (!resident.at(0))
    {
        withdrawColumnsCacheWrite(write);
        return;
    }

    ++write.chunks_written;
    write.entries.push_back(entry);
}

void Reader::withdrawColumnsCacheWrite(RowGroup::ColumnsCacheWrite & write) const
{
    write.active = false;

    std::vector<ColumnsCache::MappedPtr> entries; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- passed to `ColumnsCache::removeEntries`
    entries.reserve(write.entries.size());
    for (const auto & weak_entry : write.entries)
        if (auto entry = weak_entry.lock())
            entries.push_back(std::move(entry));
    write.entries.clear();

    if (!entries.empty())
        options.columns_cache->cache->removeEntries(entries);
}

void Reader::flushColumnsCacheWrites(RowGroup & row_group)
{
    if (row_group.columns_cache_writes.empty())
        return;

    /// A column of a row group is served from the cache only if all its chunks are there, see `initColumnsCache`.
    /// A chunk is not written when no row subgroup decoded it, e.g. when the column index skipped its rows.
    /// And a chunk that was admitted can be evicted by the chunks written after it, even of the same column,
    /// when the column does not fit into the cache as a whole while each of its chunks does.
    const size_t num_rows = size_t(row_group.meta->num_rows);
    const size_t num_chunks = (num_rows + COLUMNS_CACHE_CHUNK_ROWS - 1) / COLUMNS_CACHE_CHUNK_ROWS;
    std::vector<ColumnsCacheKey> keys; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- passed to `ColumnsCache::containsAll`
    for (size_t idx = 0; idx < row_group.columns_cache_writes.size(); ++idx)
    {
        auto & write = row_group.columns_cache_writes[idx];
        if (!write.active)
            continue;

        bool complete = write.chunks_written == num_chunks;
        if (complete)
        {
            keys.clear();
            for (size_t chunk = 0; chunk < num_chunks; ++chunk)
                keys.push_back(ColumnsCacheKey{
                    columns_cache_identities.at(idx), row_group.row_group_idx * COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP + chunk});
            complete = options.columns_cache->cache->containsAll(keys);
        }

        if (!complete)
            withdrawColumnsCacheWrite(write);
    }
    row_group.columns_cache_writes.clear();
}

void Reader::withdrawColumnsCacheWrites()
{
    for (RowGroup & row_group : row_groups)
    {
        for (auto & write : row_group.columns_cache_writes)
            if (write.active)
                withdrawColumnsCacheWrite(write);
        row_group.columns_cache_writes.clear();
    }
}

Reader::PrimitiveColumnInfo::~PrimitiveColumnInfo() = default;

}
