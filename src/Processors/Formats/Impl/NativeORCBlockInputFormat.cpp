#include <Processors/Formats/Impl/NativeORCBlockInputFormat.h>
#include <Columns/ColumnLowCardinality.h>

#if USE_ORC

#include <Common/checkStackSize.h>
#include <base/demangle.h>
#include <Core/Defines.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/castColumnToRequestedType.h>
#include <Formats/FormatFactory.h>
#include <Formats/SchemaInferenceUtils.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadSettings.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/SharedThreadPools.h>
#include <IO/WithFileSize.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Functions/DateTimeTransforms.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Set.h>
#include <Processors/Formats/Impl/Parquet/VariantEncoding.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/DateLUTImpl.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/setThreadName.h>
#include <Common/Allocator.h>
#include <Common/logger_useful.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>
#include <Common/memory.h>
#include <Common/AllocationInterceptors.h>


#include <algorithm>
#include <boost/algorithm/string.hpp>


namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int UNKNOWN_TYPE;
extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
extern const int INCORRECT_DATA;
extern const int ARGUMENT_OUT_OF_BOUND;
extern const int TOO_DEEP_RECURSION;
}


ORCInputStream::ORCInputStream(SeekableReadBuffer & in_, size_t file_size_, bool use_prefetch)
    : in(in_)
    , file_size(file_size_)
    , use_offset_based_read(in_.supportsReadAt())
    , use_async_prefetch(use_prefetch && use_offset_based_read)
{
    if (use_async_prefetch)
        async_runner = threadPoolCallbackRunnerUnsafe<void>(getIOThreadPool().get(), ThreadName::ORC_FILE);
}

UInt64 ORCInputStream::getLength() const
{
    return file_size;
}

void ORCInputStream::read(void * buf, UInt64 length, UInt64 offset)
{
    if (use_offset_based_read)
    {
        size_t bytes_read = 0;
        while (bytes_read < length)
        {
            size_t bytes_to_read = length - bytes_read;
            size_t n = in.readBigAt(reinterpret_cast<char *>(buf) + bytes_read, bytes_to_read, offset + bytes_read, nullptr);
            if (n == 0)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Truncated or corrupted ORC input: readBigAt returned 0 bytes at offset {} ({} bytes remaining of {} requested from base offset {})",
                    offset + bytes_read,
                    bytes_to_read,
                    length,
                    offset);
            bytes_read += n;
        }
    }
    else
    {
        if (offset != static_cast<UInt64>(in.getPosition()))
            in.seek(offset, SEEK_SET);
        in.readStrict(reinterpret_cast<char *>(buf), length);
    }
}

std::future<void> ORCInputStream::readAsync(void * buf, uint64_t length, uint64_t offset)
{
    if (use_async_prefetch)
    {
        return async_runner(
            [this, buf, length, offset]
            {
                Stopwatch time;
                read(buf, length, offset);
                LOG_TEST(
                    getLogger("NativeORCBlockInputFormat"),
                    "Read {} bytes from {} offset in {} ms",
                    length,
                    offset,
                    time.elapsed() / 1000000);
            },
            Priority{});
    }
    else
    {
        read(buf, length, offset);
        std::promise<void> promise;
        promise.set_value();
        return promise.get_future();
    }
}

std::unique_ptr<ORC::InputStream>
asORCInputStream(ReadBuffer & in, const FormatSettings & settings, bool use_prefetch, std::atomic<int> & is_cancelled)
{
    bool has_file_size = isBufferWithFileSize(in);
    auto * seekable_in = dynamic_cast<SeekableReadBuffer *>(&in);

    if (has_file_size && seekable_in && settings.seekable_read && seekable_in->checkIfActuallySeekable())
        return std::make_unique<ORCInputStream>(*seekable_in, getFileSizeFromReadBuffer(in), use_prefetch);

    /// Fallback to loading the entire file in memory
    return asORCInputStreamLoadIntoMemory(in, is_cancelled);
}

std::unique_ptr<ORC::InputStream> asORCInputStreamLoadIntoMemory(ReadBuffer & in, std::atomic<int> & is_cancelled)
{
    static constexpr std::string_view orc_magic_bytes = "ORC";
    size_t magic_size = orc_magic_bytes.size();
    std::string file_data(magic_size, '\0');

    /// Avoid loading the whole file if it doesn't seem to even be in the correct format.
    size_t bytes_read = in.read(file_data.data(), magic_size);
    if (bytes_read < magic_size || file_data != orc_magic_bytes)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an ORC file");

    {
        WriteBufferFromString file_buffer(file_data, AppendModeTag{});
        copyData(in, file_buffer, is_cancelled);
    }

    size_t file_size = file_data.size();
    return std::make_unique<ORCInputStreamFromString>(std::move(file_data), file_size);
}

struct ORCPredicateColumnTypes
{
    DataTypePtr result_type;
    DataTypePtr declared_type;
    /// The header column that is the predicate column, or has it as the tuple element at `path`.
    const ColumnWithTypeAndName * header_column = nullptr;
    ISerialization::SubstreamPath path;
};

/// Defined below, next to the read path whose binding of columns and tuple elements to the file schema it repeats,
/// so pruning and reading always agree on the column.
static const ORC::Type * findORCTypeOfPredicateColumn(const ORCPredicateColumnTypes & column, const ORC::Type & schema, bool ignore_case);

/// True when `path` is a named tuple element at every level, so it is a file leaf with its own
/// statistics. Nullable, LowCardinality and Array are transparent; anything else is refused,
/// which is what rejects Map/Variant/JSON/Dynamic and `.null`, `.size0`, `.keys`, `.values`.
static bool isNamedTupleElementPath(const IDataType & type, std::string_view path, bool ignore_case)
{
    const IDataType * current = &type;
    while (true)
    {
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(current))
            current = nullable->getNestedType().get();
        else if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(current))
            current = low_cardinality->getDictionaryType().get();
        else if (const auto * array = typeid_cast<const DataTypeArray *>(current))
            current = array->getNestedType().get();
        else
            break;
    }

    const auto * tuple = typeid_cast<const DataTypeTuple *>(current);
    if (!tuple || !tuple->hasExplicitNames())
        return false;

    if (tuple->tryGetPositionByName(path, ignore_case))
        return true;

    /// An element name may itself contain dots, so every split has to be considered.
    for (size_t dot = path.find('.'); dot != std::string_view::npos; dot = path.find('.', dot + 1))
    {
        auto head = path.substr(0, dot);
        auto tail = path.substr(dot + 1);
        if (head.empty() || tail.empty())
            continue;
        if (auto position = tuple->tryGetPositionByName(head, ignore_case))
            if (isNamedTupleElementPath(*tuple->getElement(*position), tail, ignore_case))
                return true;
    }
    return false;
}

/// The header column named `name`, else the only one whose name differs from it only by case.
static const ColumnWithTypeAndName * findHeaderColumn(const Block & header, const String & name, bool ignore_case)
{
    bool ambiguous = false;
    const auto position = DataTypeTuple::matchElementsByName(header.getNames(), {name}, ignore_case, &ambiguous).front();
    return position ? &header.getByPosition(*position) : nullptr;
}

/// Resolves a named tuple element and retains its declared type before ancestor wrappers are applied.
static std::optional<ORCPredicateColumnTypes> findTupleElementKeyTypes(
    const Block & header, const String & name, bool ignore_case)
{
    for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        const auto * column = findHeaderColumn(header, String(column_name), ignore_case);
        if (!column || !isNamedTupleElementPath(*column->type, subcolumn_name, ignore_case))
            continue;
        if (auto subcolumn = column->type->tryGetSubcolumnInfo(subcolumn_name))
        {
            const auto & path = subcolumn->substreams_path;
            chassert(!path.empty() && path.back().data.type);
            /// A dotted field name can also resolve to a virtual subcolumn of another element.
            if (path.back().type != ISerialization::Substream::TupleElement)
                continue;
            return ORCPredicateColumnTypes{subcolumn->data.type, path.back().data.type, column, path};
        }
    }
    return {};
}

/// Resolves predicate types from the reader header, which can contain only the parent tuple column.
static std::optional<ORCPredicateColumnTypes> findHeaderTypesByPath(
    const Block & header, const String & name, bool ignore_case)
{
    if (const auto * column = findHeaderColumn(header, name, ignore_case))
        return ORCPredicateColumnTypes{column->type, column->type, column, {}};
    return findTupleElementKeyTypes(header, name, ignore_case);
}

/// KeyCondition derives its key names from this block, and the ORC header carries only the parent
/// column, so a tuple element predicate would degrade to `unknown`. Only the local copy grows;
/// the reader header stays as it is, so the read path is unaffected.
static Block buildORCKeyConditionBlock(const Block & header, const ActionsDAG * filter_dag, bool ignore_case)
{
    if (!filter_dag)
        return header;

    Block keys = header;
    for (const auto & required : filter_dag->getRequiredColumns())
    {
        if (keys.has(required.name))
            continue;
        if (auto types = findTupleElementKeyTypes(header, required.name, ignore_case))
            keys.insert({types->result_type->createColumn(), types->result_type, required.name});
    }
    return keys;
}

static bool isDictionaryEncoded(const ORC::Proto::StripeFooter * stripe_footer, const ORC::Type * orc_type)
{
    if (!stripe_footer)
        return false;

    UInt64 column_id = orc_type->getColumnId();
    if (column_id >= stripe_footer->columns.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Failed to read ORC schema: the first stripe has no encoding for column {}, it has {} column encodings",
            column_id,
            stripe_footer->columns.size());

    auto encoding = stripe_footer->columns[column_id].kind;
    return encoding == ORC::Proto::ColumnEncodingKind::DICTIONARY || encoding == ORC::Proto::ColumnEncodingKind::DICTIONARY_V2;
}

/// Iceberg writes a `uuid` field to ORC as `binary` with this attribute, 16 big-endian bytes per value.
static bool isIcebergUUIDBinary(const ORC::Type & orc_type)
{
    return orc_type.getKind() == ORC::TypeKind::BINARY && orc_type.hasAttributeKey("iceberg.binary-type")
        && orc_type.getAttributeValue("iceberg.binary-type") == "UUID";
}

static DataTypePtr parseORCType(
    const ORC::Type * orc_type,
    bool skip_columns_with_unsupported_types,
    bool dictionary_as_low_cardinality,
    const ORC::Proto::StripeFooter * stripe_info,
    bool & skipped,
    size_t max_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH,
    size_t depth = 0,
    bool union_branch = false)
{
    chassert(orc_type != nullptr);

    /// ORC LIST/MAP/STRUCT types can be nested deep (the ORC reader allows up to 2000 levels)
    /// so reject deep nesting early (before building the type) with an explicit limit.
    /// This keeps schema inference cheap and interruptible instead of recursing over (and later
    /// walking) a pathologically deep type. checkStackSize is a last-resort backstop.
    /// max_depth == 0 means unlimited (matching the SQL parser), leaving only checkStackSize.
    if (max_depth != 0 && depth > max_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Too deep recursion while parsing the ORC schema: the nesting depth exceeds the limit ({}). "
            "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
            max_depth);
    checkStackSize();

    const int subtype_count = static_cast<int>(orc_type->getSubtypeCount());

    /// ORC union maps to the ClickHouse Variant type. It is handled before the switch below so the
    /// switch stays non-exhaustive (its default handles unsupported types). Variant sorts and
    /// de-duplicates its nested types, but ORC keeps a separate physical stream per branch, so two
    /// branches with identical types cannot be represented as a Variant; reject them explicitly
    /// instead of silently squashing them. A branch that is itself a union is rejected too: it
    /// would map to a Variant, which Variant does not allow to nest.
    if (orc_type->getKind() == ORC::TypeKind::UNION)
    {
        /// A union with more branches than Variant can hold (ColumnVariant::MAX_NESTED_COLUMNS)
        /// is valid ORC but not representable; reject it through the normal unsupported-type /
        /// skip path before any branch is parsed - otherwise the DataTypeVariant constructor
        /// throws a generic BAD_ARGUMENTS and the skip setting is never consulted.
        if (static_cast<size_t>(subtype_count) > ColumnVariant::MAX_NESTED_COLUMNS)
        {
            if (skip_columns_with_unsupported_types)
            {
                skipped = true;
                return {};
            }
            throw Exception(
                ErrorCodes::UNKNOWN_TYPE,
                "ORC union type with {} branches is not supported: Variant supports at most {} nested types",
                subtype_count, ColumnVariant::MAX_NESTED_COLUMNS);
        }

        DataTypes nested_types;
        UnorderedSetWithMemoryTracking<String> seen_type_names;
        nested_types.reserve(subtype_count);
        for (int i = 0; i < subtype_count; ++i)
        {
            const auto * subtype = orc_type->getSubtype(i);

            /// A union branch that is itself a union would map to a Variant, and Variant does not
            /// allow a nested Variant. Reject it through the normal unsupported-type / skip path
            /// here, before the outer DataTypeVariant is constructed - otherwise its constructor
            /// throws a confusing BAD_ARGUMENTS ("Nested Variant types are not allowed") and the
            /// skip setting is never consulted because the inner union has already been parsed.
            if (subtype->getKind() == ORC::TypeKind::UNION)
            {
                if (skip_columns_with_unsupported_types)
                {
                    skipped = true;
                    return {};
                }
                throw Exception(
                    ErrorCodes::UNKNOWN_TYPE,
                    "ORC union type '{}' has a nested union branch, which is not supported",
                    orc_type->toString());
            }

            auto parsed_type = parseORCType(
                subtype, skip_columns_with_unsupported_types, dictionary_as_low_cardinality, stripe_info, skipped, max_depth, depth + 1,
                /*union_branch=*/true);
            if (skipped)
                return {};

            /// Branch identity must not depend on the stripe's physical encoding: a
            /// dictionary-encoded branch parses as LowCardinality(...), which would let e.g.
            /// uniontype<string,string> with one dictionary-encoded branch slip past this check
            /// (and the read would then fail on any stripe where the encodings agree).
            if (!seen_type_names.insert(recursiveRemoveLowCardinality(parsed_type)->getName()).second)
            {
                if (skip_columns_with_unsupported_types)
                {
                    skipped = true;
                    return {};
                }
                throw Exception(
                    ErrorCodes::UNKNOWN_TYPE,
                    "ORC union type '{}' has branches with identical types, which is not supported",
                    orc_type->toString());
            }
            nested_types.push_back(parsed_type);
        }
        return make_intrusive<DataTypeVariant>(nested_types);
    }

    switch (orc_type->getKind())
    {
        case ORC::TypeKind::BOOLEAN:
            return DataTypeFactory::instance().get("Bool");
        case ORC::TypeKind::BYTE:
            return make_intrusive<DataTypeInt8>();
        case ORC::TypeKind::SHORT:
            return make_intrusive<DataTypeInt16>();
        case ORC::TypeKind::INT:
            return make_intrusive<DataTypeInt32>();
        case ORC::TypeKind::LONG:
            return make_intrusive<DataTypeInt64>();
        case ORC::TypeKind::FLOAT:
            return make_intrusive<DataTypeFloat32>();
        case ORC::TypeKind::DOUBLE:
            return make_intrusive<DataTypeFloat64>();
        case ORC::TypeKind::DATE:
            return make_intrusive<DataTypeDate32>();
        case ORC::TypeKind::TIMESTAMP:
            return make_intrusive<DataTypeDateTime64>(9);
        case ORC::TypeKind::TIMESTAMP_INSTANT:
            return make_intrusive<DataTypeDateTime64>(9, "UTC");
        case ORC::TypeKind::CHAR:
        case ORC::TypeKind::VARCHAR:
        case ORC::TypeKind::BINARY:
        case ORC::TypeKind::STRING: {
            if (isIcebergUUIDBinary(*orc_type))
                return make_intrusive<DataTypeUUID>();

            DataTypePtr type;
            /// ORC `CHAR` counts characters. Keep the legacy byte width throughout union branches
            /// so even `array<char(3)>` and `array<string>` remain distinct `Variant` alternatives.
            if (union_branch && orc_type->getKind() == ORC::TypeKind::CHAR)
                type = make_intrusive<DataTypeFixedString>(orc_type->getMaximumLength());
            else
                type = make_intrusive<DataTypeString>();

            /// Wrap type in LowCardinality if ORC column is dictionary encoded and dictionary_as_low_cardinality is true
            if (dictionary_as_low_cardinality && isDictionaryEncoded(stripe_info, orc_type))
                type = make_intrusive<DataTypeLowCardinality>(type);

            return type;
        }
        case ORC::TypeKind::DECIMAL: {
            UInt64 precision = orc_type->getPrecision();
            UInt64 scale = orc_type->getScale();
            if (precision == 0)
            {
                // In HIVE 0.11/0.12 precision is set as 0, but means max precision
                return createDecimal<DataTypeDecimal>(38, 6);
            }
            return createDecimal<DataTypeDecimal>(precision, scale);
        }
        case ORC::TypeKind::LIST: {
            if (subtype_count != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid Orc List type {}", orc_type->toString());

            DataTypePtr nested_type = parseORCType(
                orc_type->getSubtype(0), skip_columns_with_unsupported_types, dictionary_as_low_cardinality, stripe_info, skipped,
                max_depth, depth + 1, union_branch);
            if (skipped)
                return {};

            return make_intrusive<DataTypeArray>(nested_type);
        }
        case ORC::TypeKind::MAP: {
            if (subtype_count != 2)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid Orc Map type {}", orc_type->toString());

            DataTypePtr key_type = parseORCType(
                orc_type->getSubtype(0), skip_columns_with_unsupported_types, dictionary_as_low_cardinality, stripe_info, skipped,
                max_depth, depth + 1, union_branch);
            if (skipped)
                return {};

            DataTypePtr value_type = parseORCType(
                orc_type->getSubtype(1), skip_columns_with_unsupported_types, dictionary_as_low_cardinality, stripe_info, skipped,
                max_depth, depth + 1, union_branch);
            if (skipped)
                return {};

            return make_intrusive<DataTypeMap>(key_type, value_type);
        }
        case ORC::TypeKind::STRUCT: {
            DataTypes nested_types;
            Strings nested_names;
            nested_types.reserve(subtype_count);
            nested_names.reserve(subtype_count);

            for (size_t i = 0; i < orc_type->getSubtypeCount(); ++i)
            {
                auto parsed_type = parseORCType(
                    orc_type->getSubtype(i), skip_columns_with_unsupported_types, dictionary_as_low_cardinality, stripe_info, skipped,
                    max_depth, depth + 1, union_branch);
                if (skipped)
                    return {};

                nested_types.push_back(parsed_type);
                nested_names.push_back(orc_type->getFieldName(i));
            }
            return make_intrusive<DataTypeTuple>(nested_types, nested_names);
        }
        default: {
            if (skip_columns_with_unsupported_types)
            {
                skipped = true;
                return {};
            }

            throw Exception(
                ErrorCodes::UNKNOWN_TYPE,
                "Unsupported ORC type '{}'. "
                "If you want to skip columns with unsupported types, "
                "you can enable setting input_format_orc_skip_columns_with_unsupported_types_in_schema_inference",
                orc_type->toString());
        }
    }
}

static std::optional<ORC::PredicateDataType> convertORCTypeToPredicateType(const ORC::Type & orc_type)
{
    switch (orc_type.getKind())
    {
        case ORC::BOOLEAN:
            return ORC::PredicateDataType::BOOLEAN;
        case ORC::BYTE:
        case ORC::SHORT:
        case ORC::INT:
        case ORC::LONG:
            return ORC::PredicateDataType::LONG;
        case ORC::FLOAT:
        case ORC::DOUBLE:
            return ORC::PredicateDataType::FLOAT;
        case ORC::VARCHAR:
        case ORC::CHAR:
        case ORC::STRING:
            return ORC::PredicateDataType::STRING;
        case ORC::DATE:
            return ORC::PredicateDataType::DATE;
        case ORC::TIMESTAMP:
            return ORC::PredicateDataType::TIMESTAMP;
        case ORC::DECIMAL:
            return ORC::PredicateDataType::DECIMAL;
        default:
            return {};
    }
}

static String getColumnNameFromKeyCondition(const KeyCondition & key_condition, size_t indice)
{
    const auto & key_columns = key_condition.getKeyColumns();
    for (const auto & [name, i] : key_columns)
    {
        if (i == indice)
            return name;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't get column from KeyCondition with indice {}", indice);
}

static std::optional<ORC::Literal>
convertFieldToORCLiteral(const ORC::Type & orc_type, const Field & field, DataTypePtr type_hint = nullptr)
{
    try
    {
        /// We always fallback to return null if possible CH type hint not consistent with ORC type
        switch (orc_type.getKind())
        {
            case ORC::BOOLEAN: {
                /// May throw exception
                auto val = field.safeGet<UInt64>();
                if (val > 1)
                    return std::nullopt;
                return ORC::Literal(val != 0);
            }
            case ORC::BYTE:
            case ORC::SHORT:
            case ORC::INT:
            case ORC::LONG: {
                /// May throw exception.
                /// `safeGet<Int64>` would turn a `UInt64` above `INT64_MAX` into a negative value.
                if (field.getType() == Field::Types::UInt64
                    && field.safeGet<UInt64>() > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                    return std::nullopt;
                auto val = field.safeGet<Int64>();
                return ORC::Literal(val);
            }
            case ORC::FLOAT:
            case ORC::DOUBLE: {
                Float64 val = 0;
                if (field.tryGet(val))
                    return ORC::Literal(val);
                break;
            }
            case ORC::VARCHAR:
            case ORC::CHAR:
            case ORC::STRING: {
                String str;
                if (field.tryGet(str))
                {
                    /// The reader zero-pads short CHAR values for FixedString. Only a full-width
                    /// literal ending in a nonzero byte compares the same before and after padding.
                    if (type_hint && WhichDataType(type_hint).isFixedString()
                        && (str.size() != orc_type.getMaximumLength() || str.ends_with('\0')))
                        return std::nullopt;
                    return ORC::Literal(str.data(), str.size());
                }
                break;
            }
            case ORC::DATE: {
                Int64 val = 0;
                if (field.tryGet(val))
                    return ORC::Literal(ORC::PredicateDataType::DATE, val);
                break;
            }
            case ORC::TIMESTAMP: {
                if (type_hint && isDateTime64(type_hint))
                {
                    const auto * datetime64_type = typeid_cast<const DataTypeDateTime64 *>(type_hint.get());
                    if (datetime64_type->getScale() != 9)
                        return std::nullopt;
                }

                DecimalField<Decimal64> ts;
                if (field.tryGet(ts) && ts.getScale() <= 9)
                {
                    /// The nanoseconds are not negative, as in the reference implementation and in the statistics.
                    const Int64 value = ts.getValue().value;
                    const Int64 multiplier = ts.getScaleMultiplier().value;
                    Int64 secs = value / multiplier;
                    Int64 rest = value % multiplier;
                    if (rest < 0)
                    {
                        rest += multiplier;
                        --secs;
                    }
                    return ORC::Literal(secs, static_cast<Int32>(rest * (1'000'000'000 / multiplier)));
                }
                break;
            }
            case ORC::DECIMAL: {
                auto precision = orc_type.getPrecision();
                if (precision == 0)
                    precision = 38;

                if (precision <= DecimalUtils::max_precision<Decimal32>)
                {
                    DecimalField<Decimal32> val;
                    if (field.tryGet(val))
                    {
                        Int64 right = val.getValue().convertTo<Int64>();
                        return ORC::Literal(
                            Int128(right), static_cast<Int32>(orc_type.getPrecision()), static_cast<Int32>(orc_type.getScale()));
                    }
                }
                else if (precision <= DecimalUtils::max_precision<Decimal64>)
                {
                    DecimalField<Decimal64> val;
                    if (field.tryGet(val))
                    {
                        Int64 right = val.getValue().convertTo<Int64>();
                        return ORC::Literal(
                            Int128(right), static_cast<Int32>(orc_type.getPrecision()), static_cast<Int32>(orc_type.getScale()));
                    }
                }
                else if (precision <= DecimalUtils::max_precision<Decimal128>)
                {
                    DecimalField<Decimal128> val;
                    if (field.tryGet(val))
                    {
                        return ORC::Literal(
                            val.getValue().value, static_cast<Int32>(orc_type.getPrecision()), static_cast<Int32>(orc_type.getScale()));
                    }
                }
                break;
            }
            default:
                break;
        }
        return std::nullopt;
    }
    catch (Exception &)
    {
        return std::nullopt;
    }
}

/// Attention: evaluateRPNElement is only invoked in buildORCSearchArgumentImpl.
/// So it is guaranteed that:
///     1. elem has no monotonic_functions_chains.
///     2. if elem function is FUNCTION_IN_RANGE/FUNCTION_NOT_IN_RANGE, `set_index` is not null and `set_index->getOrderedSet().size()` is 1.
///     3. elem function should be FUNCTION_IN_RANGE/FUNCTION_NOT_IN_RANGE/FUNCTION_IN_SET/FUNCTION_NOT_IN_SET/FUNCTION_IS_NULL/FUNCTION_IS_NOT_NULL
static bool evaluateRPNElement(const Field & field, const KeyCondition::RPNElement & elem)
{
    Range key_range(field);
    switch (elem.function)
    {
        case KeyCondition::RPNElement::FUNCTION_IN_RANGE:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE: {
            /// Rows with null values should never output when filters like ">=", ">", "<=", "<", '=' are applied
            if (field.isNull())
                return false;

            bool res = elem.range.intersectsRange(key_range);
            if (elem.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE)
                res = !res;
            return res;
        }
        case KeyCondition::RPNElement::FUNCTION_IN_SET:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_SET: {
            const auto & set_index = elem.set_index;
            const auto & ordered_set = set_index->getOrderedSet();
            const auto & set_column = ordered_set[0];

            bool res = false;
            for (size_t i = 0; i < set_column->size(); ++i)
            {
                if (Range::equals(field, (*set_column)[i]))
                {
                    res = true;
                    break;
                }
            }

            if (elem.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_SET)
                res = !res;
            return res;
        }
        case KeyCondition::RPNElement::FUNCTION_IS_NULL:
        case KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL: {
            if (field.isNull())
                return elem.function == KeyCondition::RPNElement::FUNCTION_IS_NULL;
            return elem.function == KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL;
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected RPNElement Function {}", elem.toString());
    }
}

/// Make sure key column in header has exactly the same type with key column in ORC file schema
/// Counter-example 1:
///     Column a has type "Nullable(Int64)" in ORC file, but in header column a has type "Int64", which is allowed in CH.
///     For queries with where condition like "a is null", if a column contains null value, pushing or not pushing down filters
///     would result in different outputs.
/// Counter-example 2:
///     Column a has type "Nullable(Int64)" in ORC file, but in header column a has type "Nullable(UInt64)".
///     For queries with where condition like "a > 10", if a column contains negative values such as "-1", pushing or not pushing
///     down filters would result in different outputs.
static bool isSameTypeAsInORCFile(const DataTypePtr & column_type, const ORC::Type & orc_type, const FormatSettings & format_settings)
{
    bool skipped = false;
    auto expect_type = makeNullableRecursively(parseORCType(&orc_type, true, false, nullptr, skipped, format_settings.max_parser_depth), format_settings);
    if (!expect_type)
        return false;

    auto nested_type = removeNullable(recursiveRemoveLowCardinality(column_type));
    if (orc_type.getKind() == ORC::CHAR)
    {
        if (const auto * fixed = typeid_cast<const DataTypeFixedString *>(nested_type.get()))
            return fixed->getN() == orc_type.getMaximumLength();
    }
    auto expect_nested_type = removeNullable(expect_type);
    return nested_type->equals(*expect_nested_type);
}

static void buildORCSearchArgumentImpl(
    const KeyCondition & key_condition,
    const Block & header,
    const ORC::Type & schema,
    KeyCondition::RPN & rpn_stack,
    ORC::SearchArgumentBuilder & builder,
    const FormatSettings & format_settings,
    /// True under an odd number of NOTs.
    bool negated)
{
    checkStackSize();

    if (rpn_stack.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty rpn stack in buildORCSearchArgumentImpl");

    const auto & curr = rpn_stack.back();
    switch (curr.function)
    {
        case KeyCondition::RPNElement::FUNCTION_IN_RANGE:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE:
        case KeyCondition::RPNElement::FUNCTION_IN_SET:
        case KeyCondition::RPNElement::FUNCTION_NOT_IN_SET:
        case KeyCondition::RPNElement::FUNCTION_IS_NULL:
        case KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL:
        {
            const bool need_wrap_not = curr.function == KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL
                || curr.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE
                || curr.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_SET;
            const bool contains_is_null = curr.function == KeyCondition::RPNElement::FUNCTION_IS_NULL
                || curr.function == KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL;
            const bool contains_in_set = curr.function == KeyCondition::RPNElement::FUNCTION_IN_SET
                || curr.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_SET;
            const bool contains_in_range = curr.function == KeyCondition::RPNElement::FUNCTION_IN_RANGE
                || curr.function == KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE;

            SCOPE_EXIT({ rpn_stack.pop_back(); });


            /// A `SearchArgument` cannot express a function of the column, see `buildORCRowGroupFilter`.
            if (!curr.monotonic_functions_chain.empty())
            {
                builder.literal(ORC::TruthValue::YES_NO_NULL);
                break;
            }

            /// key filter expressions like "(a, b, c) in " or "(func(a), b) in " are not supported for ORC filter push down
            /// Only expressions like "a in " are supported currently, maybe we can improve it later.
            auto set_index = curr.set_index;
            if (contains_in_set)
            {
                if (!set_index || set_index->getOrderedSet().size() != 1 || set_index->hasMonotonicFunctionsChain())
                {
                    builder.literal(ORC::TruthValue::YES_NO_NULL);
                    break;
                }
            }

            String column_name = getColumnNameFromKeyCondition(key_condition, curr.getKeyColumn());
            const bool ignore_case = format_settings.orc.case_insensitive_column_matching;

            /// The predicate column may be a tuple element (`t.x`), which the ORC header does not
            /// carry as a flat entry, so resolve it through the type as well as through the schema.
            auto column_types = findHeaderTypesByPath(header, column_name, ignore_case);
            if (!column_types)
            {
                builder.literal(ORC::TruthValue::YES_NO_NULL);
                break;
            }

            const auto & column_type = column_types->result_type;
            const auto * orc_type = findORCTypeOfPredicateColumn(*column_types, schema, ignore_case);
            if (!orc_type)
            {
                builder.literal(ORC::TruthValue::YES_NO_NULL);
                break;
            }

            if (!isSameTypeAsInORCFile(column_type, *orc_type, format_settings))
            {
                builder.literal(ORC::TruthValue::YES_NO_NULL);
                break;
            }

            bool and_not_null = false;

            /// A non-nullable element converts NULL to its default even when a nullable ancestor makes
            /// its extracted type nullable. Pruning must agree with the values produced by the reader.
            const auto & declared_type = column_types->declared_type;
            if (format_settings.null_as_default && !isNullableOrLowCardinalityNullable(declared_type))
            {
                /// The default a NULL row of `declared_type` gets.
                auto default_column = declared_type->createColumn();
                declared_type->insertDefaultInto(*default_column);
                const bool match_if_null = evaluateRPNElement({}, curr);
                const bool match_if_default = evaluateRPNElement((*default_column)[0], curr);
                if (match_if_default != match_if_null)
                {
                    builder.literal(ORC::TruthValue::YES_NO_NULL);
                    break;
                }

                /// Under a negation ORC keeps the atom NULL for a NULL, which the reader returns as the default,
                /// so read the row groups with NULLs. Element statistics need not count the NULLs of ancestors.
                if (negated)
                {
                    bool is_top_level = false;
                    for (UInt64 i = 0; i < schema.getSubtypeCount() && !is_top_level; ++i)
                        is_top_level = schema.getSubtype(i) == orc_type;
                    if (!is_top_level)
                    {
                        builder.literal(ORC::TruthValue::YES_NO_NULL);
                        break;
                    }
                    and_not_null = true;
                }
            }

            auto predicate_type = convertORCTypeToPredicateType(*orc_type);
            if (!predicate_type.has_value())
            {
                builder.literal(ORC::TruthValue::YES_NO_NULL);
                break;
            }

            if (and_not_null)
            {
                builder.startAnd();
                builder.startNot();
                builder.isNull(orc_type->getColumnId(), *predicate_type);
                builder.end();
            }

            if (need_wrap_not)
                builder.startNot();

            /// A relaxed atom can be false even when its approximation is true. Preserve that
            /// possibility before negation, as `KeyCondition` does with `can_be_false`.
            if (curr.relaxed)
            {
                builder.startAnd();
                builder.literal(ORC::TruthValue::YES_NO);
            }

            const auto char_hint = orc_type->getKind() == ORC::CHAR ? removeLowCardinalityAndNullable(column_type) : nullptr;
            /// The ORC C++ writer can omit padded CHAR values from bloom filters.
            /// Their stored bytes are still comparable to the min/max statistics.
            const auto may_be_padded = [is_char = orc_type->getKind() == ORC::CHAR](const ORC::Literal & literal)
            {
                return is_char && literal.getString().ends_with(' ');
            };
            if (contains_is_null)
            {
                builder.isNull(orc_type->getColumnId(), *predicate_type);
            }
            else if (contains_in_range)
            {
                const auto & range = curr.range;
                bool has_left_bound = !range.left.isNegativeInfinity();
                bool has_right_bound = !range.right.isPositiveInfinity();
                if (!has_left_bound && !has_right_bound)
                {
                    /// Transform whole range ORC::TruthValue::YES_NULL
                    builder.literal(ORC::TruthValue::YES_NULL);
                }
                else if (has_left_bound && has_right_bound && range.left_included && range.right_included && range.left == range.right)
                {
                    /// Transform range with the same left bound and right bound to equal, which could utilize bloom filters in ORC
                    auto literal = convertFieldToORCLiteral(*orc_type, range.left, char_hint);
                    if (literal.has_value())
                        builder.equals(orc_type->getColumnId(), *predicate_type, *literal, may_be_padded(*literal));
                    else
                        builder.literal(ORC::TruthValue::YES_NO_NULL);
                }
                else
                {
                    std::optional<ORC::Literal> left_literal;
                    if (has_left_bound)
                        left_literal = convertFieldToORCLiteral(*orc_type, range.left, char_hint);

                    std::optional<ORC::Literal> right_literal;
                    if (has_right_bound)
                        right_literal = convertFieldToORCLiteral(*orc_type, range.right, char_hint);

                    if (has_left_bound && has_right_bound)
                        builder.startAnd();

                    if (has_left_bound)
                    {
                        if (left_literal.has_value())
                        {
                            /// >= is transformed to not < and > is transformed to not <=
                            builder.startNot();
                            if (range.left_included)
                                builder.lessThan(orc_type->getColumnId(), *predicate_type, *left_literal);
                            else
                                builder.lessThanEquals(orc_type->getColumnId(), *predicate_type, *left_literal);
                            builder.end();
                        }
                        else
                            builder.literal(ORC::TruthValue::YES_NO_NULL);
                    }

                    if (has_right_bound)
                    {
                        if (right_literal.has_value())
                        {
                            if (range.right_included)
                                builder.lessThanEquals(orc_type->getColumnId(), *predicate_type, *right_literal);
                            else
                                builder.lessThan(orc_type->getColumnId(), *predicate_type, *right_literal);
                        }
                        else
                            builder.literal(ORC::TruthValue::YES_NO_NULL);
                    }

                    if (has_left_bound && has_right_bound)
                        builder.end();
                }
            }
            else if (contains_in_set)
            {
                /// Build literals from MergeTreeSetIndex
                const auto & ordered_set = set_index->getOrderedSet();
                const auto & set_column = ordered_set[0];

                bool fail = false;
                bool skip_bloom_filter = false;
                VectorWithMemoryTracking<ORC::Literal> literals;
                literals.reserve(set_column->size());
                for (size_t i = 0; i < set_column->size(); ++i)
                {
                    auto literal = convertFieldToORCLiteral(*orc_type, (*set_column)[i], char_hint);
                    if (!literal.has_value())
                    {
                        fail = true;
                        break;
                    }

                    skip_bloom_filter = skip_bloom_filter || may_be_padded(*literal);
                    literals.emplace_back(*literal);
                }

                if (fail)
                    builder.literal(ORC::TruthValue::YES_NO_NULL);
                else if (literals.empty())
                    builder.literal(ORC::TruthValue::NO);
                else
                {
                    /// A set without NULL has no NULL matches. ORC evaluates `IN` as NULL for a
                    /// NULL key, so exclude NULL explicitly before applying any outer negation.
                    /// This preserves `nullIn` and `notNullIn` semantics. For regular nullable
                    /// `IN`, it can only retain extra rows, which the query filter removes.
                    builder.startAnd();
                    builder.startNot();
                    builder.isNull(orc_type->getColumnId(), *predicate_type);
                    builder.end();
                    builder.in(orc_type->getColumnId(), *predicate_type, literals, skip_bloom_filter);
                    builder.end();
                }
            }

            if (curr.relaxed)
                builder.end();

            if (need_wrap_not)
                builder.end();

            if (and_not_null)
                builder.end();

            break;
        }
        case KeyCondition::RPNElement::FUNCTION_ATOM_GROUP:
        {
            /// Each atom approximates the whole predicate leaf, so ORC may skip the data that any of the
            /// atoms rules out, which is what their conjunction does.
            auto atoms = std::move(rpn_stack.back().group_atoms);
            rpn_stack.pop_back();
            builder.startAnd();
            for (auto & atom : atoms)
            {
                rpn_stack.push_back(std::move(atom));
                buildORCSearchArgumentImpl(key_condition, header, schema, rpn_stack, builder, format_settings, negated);
            }
            builder.end();
            break;
        }
        /// There is no optimization with space-filling curves for ORC.
        case KeyCondition::RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE:
        /// There is no optimization with pointInPolygon for ORC.
        case KeyCondition::RPNElement::FUNCTION_POINT_IN_POLYGON:
        case KeyCondition::RPNElement::FUNCTION_UNKNOWN:
        {
            builder.literal(ORC::TruthValue::YES_NO_NULL);
            rpn_stack.pop_back();
            break;
        }
        case KeyCondition::RPNElement::FUNCTION_NOT:
        {
            builder.startNot();
            rpn_stack.pop_back();
            buildORCSearchArgumentImpl(key_condition, header, schema, rpn_stack, builder, format_settings, !negated);
            builder.end();
            break;
        }
        case KeyCondition::RPNElement::FUNCTION_AND:
        case KeyCondition::RPNElement::FUNCTION_OR:
        {
            const auto function = curr.function;
            if (function == KeyCondition::RPNElement::FUNCTION_AND)
                builder.startAnd();
            else
                builder.startOr();
            rpn_stack.pop_back();

            /// In the RPN, `and(x1, ..., xn)` is n - 1 nested binary operators, so its depth grows with n.
            size_t operands = 2;
            while (operands > 0)
            {
                if (!rpn_stack.empty() && rpn_stack.back().function == function)
                {
                    rpn_stack.pop_back();
                    ++operands;
                }
                else
                {
                    buildORCSearchArgumentImpl(key_condition, header, schema, rpn_stack, builder, format_settings, negated);
                    --operands;
                }
            }
            builder.end();
            break;
        }
        case KeyCondition::RPNElement::ALWAYS_FALSE:
        {
            builder.literal(ORC::TruthValue::NO);
            rpn_stack.pop_back();
            break;
        }
        case KeyCondition::RPNElement::ALWAYS_TRUE:
        {
            builder.literal(ORC::TruthValue::YES);
            rpn_stack.pop_back();
            break;
        }
    }
}

std::unique_ptr<ORC::SearchArgument> buildORCSearchArgument(
    const KeyCondition & key_condition, const Block & header, const ORC::Type & schema, const FormatSettings & format_settings)
{
    auto rpn_stack = key_condition.getRPN();
    if (rpn_stack.empty())
        return nullptr;

    auto builder = std::make_unique<ORC::SearchArgumentBuilder>();
    buildORCSearchArgumentImpl(key_condition, header, schema, rpn_stack, *builder, format_settings, /*negated=*/ false);
    return builder->build();
}

namespace
{

struct ORCRowGroupFilterColumn
{
    size_t key_column;
    UInt64 orc_column_id;
    ORC::TypeKind kind;
    /// What the reader returns for NULL when it is not NULL (`input_format_null_as_default`).
    std::optional<Field> null_value;
    VectorWithMemoryTracking<UInt64> ancestors;
};

}

/// The ids of the columns strictly between `root` and its descendant `column`.
static VectorWithMemoryTracking<UInt64> getORCAncestorColumnIds(const ORC::Type & root, const ORC::Type & column)
{
    VectorWithMemoryTracking<UInt64> ancestors;
    const ORC::Type * node = &root;
    while (node != &column)
    {
        if (node != &root)
            ancestors.push_back(node->getColumnId());
        const ORC::Type * next = nullptr;
        for (UInt64 i = 0; i < node->getSubtypeCount() && !next; ++i)
        {
            const auto * subtype = node->getSubtype(i);
            if (subtype->getColumnId() <= column.getColumnId() && column.getColumnId() <= subtype->getMaximumColumnId())
                next = subtype;
        }
        if (!next)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ORC column {} is not in the subtree of column {}",
                column.getColumnId(), node->getColumnId());
        node = next;
    }
    return ancestors;
}

static std::optional<std::pair<Field, Field>> getORCStatisticsBounds(
    const ORC::Proto::ColumnStatistics & stats, ORC::TypeKind kind, bool timestamps_comparable)
{
    switch (kind)
    {
        case ORC::TypeKind::BYTE:
        case ORC::TypeKind::SHORT:
        case ORC::TypeKind::INT:
        case ORC::TypeKind::LONG:
        {
            const auto & ints = stats.int_statistics;
            if (!ints || !ints->minimum || !ints->maximum || *ints->minimum > *ints->maximum)
                return {};
            return std::pair{Field(*ints->minimum), Field(*ints->maximum)};
        }
        case ORC::TypeKind::DATE:
        {
            /// A day outside the range of `Date32` is not read as it is (`date_time_overflow_behavior`).
            const auto & dates = stats.date_statistics;
            if (!dates || !dates->minimum || !dates->maximum || *dates->minimum > *dates->maximum
                || *dates->minimum < DATE_LUT_MIN_EXTEND_DAY_NUM || *dates->maximum > DATE_LUT_MAX_EXTEND_DAY_NUM)
                return {};
            return std::pair{Field(static_cast<Int64>(*dates->minimum)), Field(static_cast<Int64>(*dates->maximum))};
        }
        case ORC::TypeKind::TIMESTAMP:
        {
            /// ORC stores the UTC milliseconds and the sub-millisecond nanoseconds plus one.
            const auto & ts = stats.timestamp_statistics;
            auto valid_nanos = [](const std::optional<UInt64> & nanos) { return !nanos || (*nanos >= 1 && *nanos <= 1'000'000); };
            if (!timestamps_comparable || !ts || !ts->minimum_utc || !ts->maximum_utc || !valid_nanos(ts->minimum_nanos)
                || !valid_nanos(ts->maximum_nanos))
                return {};
            /// Writers disagree on timestamps before the epoch, and `DateTime64(9)` cannot hold nanoseconds out of Int64.
            constexpr Int64 max_millis = std::numeric_limits<Int64>::max() / 1'000'000 - 1;
            if (*ts->minimum_utc < 0 || *ts->minimum_utc > *ts->maximum_utc || *ts->maximum_utc > max_millis)
                return {};
            const Int64 min_nanos = *ts->minimum_utc * 1'000'000 + (ts->minimum_nanos ? static_cast<Int64>(*ts->minimum_nanos) - 1 : 0);
            const Int64 max_nanos = *ts->maximum_utc * 1'000'000 + (ts->maximum_nanos ? static_cast<Int64>(*ts->maximum_nanos) - 1 : 999'999);
            if (min_nanos > max_nanos)
                return {};
            return std::pair{Field(DecimalField<DateTime64>(DateTime64(min_nanos), 9)), Field(DecimalField<DateTime64>(DateTime64(max_nanos), 9))};
        }
        default:
            return {};
    }
}

static Range getRangeFromORCStatistics(
    const ORC::Proto::ColumnStatistics & stats, const ORCRowGroupFilterColumn & column, bool timestamps_comparable)
{
    /// Some writers omit `has_null`; without bounds (no non-NULL values) nothing is known either.
    /// A NULL read as NULL has no position in a Range that every chain and set respects (`ifNull`, `transform_null_in`).
    if (!stats.has_null || (*stats.has_null && !column.null_value))
        return Range::createWholeUniverse();
    auto bounds = getORCStatisticsBounds(stats, column.kind, timestamps_comparable);
    if (!bounds)
        return Range::createWholeUniverse();
    Range range(std::move(bounds->first), true, std::move(bounds->second), true);
    if (*stats.has_null)
    {
        if (accurateLess(*column.null_value, range.left))
            range.left = *column.null_value;
        if (accurateLess(range.right, *column.null_value))
            range.right = *column.null_value;
    }
    return range;
}

/// Prunes row groups by the predicates with a monotonic function chain, which a `SearchArgument` cannot express. Empty if none.
static ORC::RowGroupFilter buildORCRowGroupFilter(
    const FormatFilterInfo & format_filter_info, const Block & header, const ORC::Type & schema, const FormatSettings & format_settings)
{
    const auto & key_condition = format_filter_info.key_condition;
    if (!key_condition || !key_condition->hasMonotonicFunctionsChain())
        return {};

    const bool ignore_case = format_settings.orc.case_insensitive_column_matching;
    Block key_block = buildORCKeyConditionBlock(header, format_filter_info.filter_actions_dag.get(), ignore_case);
    for (const auto & column : format_filter_info.additional_columns)
        key_block.insert(column);

    DataTypes key_types(key_condition->getNumKeyColumns());
    Names key_names(key_condition->getNumKeyColumns());
    for (const auto & [name, key_column] : key_condition->getKeyColumns())
    {
        const auto * key = key_block.findByName(name);
        if (!key)
            return {};
        key_names[key_column] = name;
        key_types[key_column] = key->type;
    }

    VectorWithMemoryTracking<ORCRowGroupFilterColumn> columns;
    for (size_t key_column : key_condition->getUsedColumnsInOrder())
    {
        const String & name = key_names[key_column];
        auto column_types = findHeaderTypesByPath(header, name, ignore_case);
        if (!column_types)
            continue;

        const auto * orc_type = findORCTypeOfPredicateColumn(*column_types, schema, ignore_case);
        if (!orc_type)
            continue;

        const auto kind = orc_type->getKind();
        const bool is_integer = kind == ORC::TypeKind::BYTE || kind == ORC::TypeKind::SHORT || kind == ORC::TypeKind::INT
            || kind == ORC::TypeKind::LONG;
        if (!is_integer && kind != ORC::TypeKind::DATE && kind != ORC::TypeKind::TIMESTAMP)
            continue;

        if (!isSameTypeAsInORCFile(column_types->result_type, *orc_type, format_settings))
            continue;

        std::optional<Field> null_value;
        const auto & declared_type = column_types->declared_type;
        /// A DATE or TIMESTAMP NULL may be read as a column `DEFAULT`, unknown here, so its row group is not bounded.
        if (is_integer && format_settings.null_as_default && !isNullableOrLowCardinalityNullable(declared_type))
        {
            auto default_column = declared_type->createColumn();
            default_column->insertDefault();
            null_value = (*default_column)[0];
        }
        columns.push_back({key_column, orc_type->getColumnId(), kind, std::move(null_value), getORCAncestorColumnIds(schema, *orc_type)});
    }
    if (columns.empty())
        return {};

    return [key_condition, key_types, columns](
               const std::function<const ORC::Proto::ColumnStatistics *(UInt64)> & get_statistics, bool timestamps_comparable)
    {
        Hyperrectangle hyperrectangle(key_types.size(), Range::createWholeUniverse());
        for (const auto & column : columns)
        {
            const auto * stats = get_statistics(column.orc_column_id);
            if (!stats)
                continue;
            /// A field has no value where a struct holding it is NULL, so its statistics bound
            /// only the row groups where no such struct is NULL.
            if (!std::ranges::all_of(column.ancestors, [&](UInt64 id)
                {
                    const auto * ancestor = get_statistics(id);
                    return ancestor && ancestor->has_null == false;
                }))
                continue;
            hyperrectangle[column.key_column] = getRangeFromORCStatistics(*stats, column, timestamps_comparable);
        }
        return key_condition->checkInHyperrectangle(hyperrectangle, key_types).can_be_true;
    };
}

std::unique_ptr<ORC::Reader> createORCReader(std::unique_ptr<ORC::InputStream> stream, const ORC::ReaderOptions & options)
{
    auto reader = std::make_unique<ORC::Reader>(std::move(stream), options);
    if (reader->getType().getKind() != ORC::STRUCT)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "ORC files whose root type is not a struct are not supported, the file has root type {}",
            reader->getType().toString());
    return reader;
}

static void getFileReader(
    ReadBuffer & in,
    std::unique_ptr<ORC::Reader> & file_reader,
    const FormatSettings & format_settings,
    bool use_prefetch,
    size_t min_bytes_for_seek,
    std::atomic<int> & is_stopped)
{
    if (is_stopped)
        return;

    /// The ranges with the gaps up to `min_bytes_for_seek` are read with one request.
    static constexpr UInt64 default_range_size_limit = 10 * 1024 * 1024UL;
    ORC::ReaderOptions options;
    options.hole_size_limit = min_bytes_for_seek;
    options.range_size_limit = std::max<UInt64>(default_range_size_limit, min_bytes_for_seek);

    auto input_stream = asORCInputStream(in, format_settings, use_prefetch, is_stopped);
    file_reader = createORCReader(std::move(input_stream), options);
}

static VectorWithMemoryTracking<std::optional<size_t>> matchORCStructFieldsByName(
    const ORC::Type * orc_type, const Strings & element_names, bool ignore_case, bool * ambiguous);

/// With `ambiguous`, a name that matches several fields only case-insensitively sets it and resolves to nothing instead of throwing.
static const ORC::Type * traverseDownORCTypeByName(
    const std::string & target, const ORC::Type * orc_type, DataTypePtr & type, bool ignore_case, bool * ambiguous = nullptr)
{
    /// Recurses the file-controlled ORC type tree. The matching CH type (and the requested column
    /// name) bound the depth in practice, but keep a stack backstop here too, since this runs in
    /// prepareFileReader before the readColumnFromORCColumn guard is reached.
    checkStackSize();

    if (target.empty())
        return orc_type;

    auto search_struct_field = [&](const std::string & target_, const ORC::Type * type_) -> std::pair<std::string, const ORC::Type *>
    {
        auto search_pass = [&](bool fold) -> std::pair<std::string, const ORC::Type *>
        {
            auto target_copy = target_;
            if (fold)
                boost::to_lower(target_copy);

            std::optional<size_t> match;
            for (size_t i = 0; i < type_->getSubtypeCount(); ++i)
            {
                auto field_name = type_->getFieldName(i);
                if (fold)
                    boost::to_lower(field_name);

                if (startsWith(target_copy, field_name) && (target_copy.size() == field_name.size() || target_copy[field_name.size()] == '.'))
                {
                    if (!fold)
                        return {target_copy.size() == field_name.size() ? "" : target_.substr(field_name.size() + 1), type_->getSubtype(i)};
                    if (match && ambiguous)
                    {
                        *ambiguous = true;
                        return {"", nullptr};
                    }
                    if (match)
                        DataTypeTuple::throwAmbiguousCaseInsensitiveName(target_, type_->getFieldName(*match), type_->getFieldName(i));
                    match = i;
                }
            }
            if (!match)
                return {"", nullptr};
            const size_t length = type_->getFieldName(*match).size();
            return {target_.size() == length ? "" : target_.substr(length + 1), type_->getSubtype(*match)};
        };

        /// A field spelled exactly like the request always wins: a struct may hold several fields
        /// whose names differ only by case.
        auto exact_match = search_pass(/*fold=*/false);
        if (exact_match.second || !ignore_case)
            return exact_match;
        return search_pass(/*fold=*/true);
    };

    if (ORC::STRUCT == orc_type->getKind())
    {
        /// The fields of the root are columns, and one named like a dotted request wins over a subcolumn of another one.
        if (orc_type->getColumnId() == 0 && target.contains('.'))
        {
            if (auto column = matchORCStructFieldsByName(orc_type, {target}, ignore_case, ambiguous).front())
                return orc_type->getSubtype(*column);
            if (ambiguous && *ambiguous)
                return nullptr;
        }
        const auto [next_target, next_orc_type] = search_struct_field(target, orc_type);
        return next_orc_type ? traverseDownORCTypeByName(next_target, next_orc_type, type, ignore_case, ambiguous) : nullptr;
    }
    if (ORC::LIST == orc_type->getKind())
    {
        /// For cases in which header contains subcolumns flattened from nested columns.
        /// For example, "a Nested(x String, y Int64)" is flattened to "a.x Array(String), a.y Array(Int64)", and ORC file schema is still "a array<struct<x string, y long>>".
        /// In this case, we should skip possible array type and traverse down to its nested struct type.
        const auto * array_type = typeid_cast<const DataTypeArray *>(removeNullable(type).get());
        const auto * orc_nested_type = orc_type->getSubtype(0);
        if (array_type && ORC::STRUCT == orc_nested_type->getKind())
        {
            auto next_type_and_target = search_struct_field(target, orc_nested_type);
            const auto & next_target = next_type_and_target.first;
            const auto * next_orc_type = next_type_and_target.second;
            if (next_orc_type)
            {
                /// Adjust CH type to avoid inconsistency between CH and ORC type brought by flattened Nested type.
                type = array_type->getNestedType();
                return traverseDownORCTypeByName(next_target, next_orc_type, type, ignore_case, ambiguous);
            }
        }
    }
    return nullptr;
}

/// Forward declarations: updateIncludeTypeIds needs the union branch-hint machinery (defined
/// below, near readColumnFromORCColumn, which is where it is also used) to prune struct-branch
/// fields the same way the read path does. See computeOrcUnionBranchHints.
static bool orcUnionBranchMatchesType(
    const ORC::Type * orc_branch_type, const DataTypePtr & target_type, bool case_insensitive, bool * ambiguous);
static bool orcUnionBranchPrefersType(const ORC::Type * orc_branch_type, const DataTypePtr & target_type);
static DataTypes computeOrcUnionBranchHints(const ORC::Type * orc_type, const DataTypePtr & type_hint, bool case_insensitive_matching);

/// The field of an ORC struct that each of the element names of a named tuple takes, paired as the cast to the tuple pairs them.
static VectorWithMemoryTracking<std::optional<size_t>> matchORCStructFieldsByName(
    const ORC::Type * orc_type, const Strings & element_names, bool ignore_case, bool * ambiguous = nullptr)
{
    Strings field_names(orc_type->getSubtypeCount());
    for (size_t i = 0; i < field_names.size(); ++i)
        field_names[i] = orc_type->getFieldName(i);
    return DataTypeTuple::matchElementsByName(field_names, element_names, ignore_case, ambiguous);
}

static std::optional<size_t> findORCStructFieldByName(const ORC::Type * orc_type, const String & name, bool ignore_case)
{
    return matchORCStructFieldsByName(orc_type, {name}, ignore_case).front();
}

static const ORC::Type * findORCTypeOfPredicateColumn(const ORCPredicateColumnTypes & column, const ORC::Type & schema, bool ignore_case)
{
    auto type = column.header_column->type;
    const auto * orc_type = traverseDownORCTypeByName(column.header_column->name, &schema, type, ignore_case);
    for (const auto & substream : column.path)
    {
        if (!orc_type)
            return nullptr;

        if (substream.type == ISerialization::Substream::NullableElements)
        {
            type = removeNullable(type);
            continue;
        }

        /// An element under an Array is an array column, whose predicates are not pushed down.
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
        if (substream.type != ISerialization::Substream::TupleElement || !tuple_type || !tuple_type->hasExplicitNames()
            || orc_type->getKind() != ORC::STRUCT)
            return nullptr;
        const auto element = tuple_type->tryGetPositionByName(substream.name_of_substream);
        if (!element)
            return nullptr;
        const auto field = matchORCStructFieldsByName(orc_type, tuple_type->getElementNames(), ignore_case)[*element];
        type = tuple_type->getElement(*element);
        orc_type = field ? orc_type->getSubtype(*field) : nullptr;
    }
    return orc_type;
}

/// Whether `orc_type` is an unshredded variant, a struct of exactly two binary fields `metadata` and `value`, requested as
/// `Dynamic` or `JSON`.
static bool isORCVariantRead(const ORC::Type & orc_type, const DataTypePtr & type_hint)
{
    if (orc_type.getKind() != ORC::STRUCT || orc_type.getSubtypeCount() != 2 || !type_hint)
        return false;

    const DataTypePtr target = removeNullable(type_hint);
    if (!isDynamic(target) && !isObject(target))
        return false;

    for (const char * name : {"metadata", "value"})
    {
        const auto pos = findORCStructFieldByName(&orc_type, name, /*ignore_case=*/false);
        if (!pos || orc_type.getSubtype(*pos)->getKind() != ORC::BINARY)
            return false;
    }
    return true;
}

static std::optional<VectorWithMemoryTracking<Int64>> getORCFieldIcebergIds(const ORC::Type & struct_type);

/// Selects the ORC type ids to read for `type`. Under the data lake schema (`column_mapper` and the path `mapper_path` of
/// the column in its storage encoding are given), an element of a tuple is selected from the struct field with its Iceberg
/// field id if all the fields of the struct have one, as `readColumnFromORCColumn` reads it, so a renamed field is
/// selected and an element whose field id the file does not have selects nothing. Also collects the ORC structs that are
/// requested as a `Tuple`.
static void updateIncludeTypeIds(
    DataTypePtr type,
    const ORC::Type * orc_type,
    bool ignore_case,
    UnorderedSetWithMemoryTracking<UInt64> & include_typeids,
    VectorWithMemoryTracking<const ORC::Type *> & requested_structs,
    const ColumnMapper * column_mapper = nullptr,
    const String & mapper_path = {})
{
    /// Recurses the file-controlled ORC type tree in lockstep with the (parser-bounded) CH type.
    /// Keep a stack backstop here too: this runs in prepareFileReader, before the
    /// readColumnFromORCColumn guard is reached, also for explicit-schema reads.
    checkStackSize();

    /// For primitive types, directly append column id into result
    if (orc_type->getSubtypeCount() == 0)
    {
        include_typeids.insert(orc_type->getColumnId());
        return;
    }

    auto non_nullable_type = removeNullable(type);
    switch (orc_type->getKind())
    {
        case ORC::LIST: {
            const auto * array_type = typeid_cast<const DataTypeArray *>(non_nullable_type.get());
            if (array_type)
            {
                updateIncludeTypeIds(
                    array_type->getNestedType(),
                    orc_type->getSubtype(0),
                    ignore_case,
                    include_typeids,
                    requested_structs,
                    column_mapper,
                    mapper_path.empty() ? String{} : mapper_path + ".element");
                return;
            }
            break;
        }
        case ORC::MAP: {
            const auto * map_type = typeid_cast<const DataTypeMap *>(non_nullable_type.get());
            if (map_type)
            {
                updateIncludeTypeIds(
                    map_type->getKeyType(),
                    orc_type->getSubtype(0),
                    ignore_case,
                    include_typeids,
                    requested_structs,
                    column_mapper,
                    mapper_path.empty() ? String{} : mapper_path + ".key");
                updateIncludeTypeIds(
                    map_type->getValueType(),
                    orc_type->getSubtype(1),
                    ignore_case,
                    include_typeids,
                    requested_structs,
                    column_mapper,
                    mapper_path.empty() ? String{} : mapper_path + ".value");
                return;
            }
            break;
        }
        case ORC::STRUCT: {
            /// To make sure tuple field pruning work fine, we should include only the fields of ORC struct type which are also contained in CH tuple types, instead of all fields of ORC struct type.
            /// For example, CH tupe type in header is "x Tuple(a String)", ORC struct type is "x struct<a:string, b:long>", then only type id of field "x.a" should be included.
            /// For tuple field pruning purpose, we should never include "x.b" for it is not required in format header.
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(non_nullable_type.get());
            if (tuple_type)
            {
                requested_structs.push_back(orc_type);
                if (tuple_type->hasExplicitNames())
                {
                    std::optional<VectorWithMemoryTracking<Int64>> file_field_ids;
                    if (column_mapper && !mapper_path.empty())
                        file_field_ids = getORCFieldIcebergIds(*orc_type);
                    const auto & element_names = tuple_type->getElementNames();
                    VectorWithMemoryTracking<std::optional<size_t>> field_positions(element_names.size());
                    /// An element with a field id is selected from the field with its id, so only the others are paired by name.
                    VectorWithMemoryTracking<size_t> named_elements;
                    Strings names;
                    for (size_t tuple_i = 0; tuple_i < element_names.size(); ++tuple_i)
                    {
                        std::optional<Int64> element_field_id;
                        if (file_field_ids)
                        {
                            const auto & encoding = column_mapper->getStorageColumnEncoding();
                            if (auto it = encoding.find(mapper_path + "." + element_names[tuple_i]); it != encoding.end())
                                element_field_id = it->second;
                        }
                        if (element_field_id)
                        {
                            /// The field with the id of the element, whatever its name: none if the element is absent from the file.
                            auto it = std::find(file_field_ids->begin(), file_field_ids->end(), *element_field_id);
                            if (it != file_field_ids->end())
                                field_positions[tuple_i] = static_cast<size_t>(it - file_field_ids->begin());
                            continue;
                        }
                        named_elements.push_back(tuple_i);
                        names.push_back(element_names[tuple_i]);
                    }
                    const auto named_positions = matchORCStructFieldsByName(orc_type, names, ignore_case);
                    for (size_t j = 0; j < named_positions.size(); ++j)
                        field_positions[named_elements[j]] = named_positions[j];
                    for (size_t tuple_i = 0; tuple_i < element_names.size(); ++tuple_i)
                    {
                        const String element_path = mapper_path.empty() ? String{} : mapper_path + "." + element_names[tuple_i];
                        const auto & field_i = field_positions[tuple_i];
                        if (field_i)
                        {
                            updateIncludeTypeIds(
                                tuple_type->getElement(tuple_i),
                                orc_type->getSubtype(*field_i),
                                ignore_case,
                                include_typeids,
                                requested_structs,
                                column_mapper,
                                element_path);
                        }
                    }
                }
                else
                {
                    for (size_t i = 0; i < tuple_type->getElements().size() && i < orc_type->getSubtypeCount(); ++i)
                        updateIncludeTypeIds(tuple_type->getElement(i), orc_type->getSubtype(i), ignore_case, include_typeids, requested_structs);
                }
                return;
            }
            break;
        }
        case ORC::UNION: {
            /// ORC union maps to the ClickHouse Variant type. A branch that gets a forced type hint
            /// (the same way readColumnFromORCColumn computes it - see computeOrcUnionBranchHints)
            /// is selected by recursing into the hint, so a STRUCT branch keeps the named-tuple
            /// field pruning above: a field the hint's tuple does not reference (e.g. an
            /// unsupported or corrupt one) is never added to include_typeids. A branch without a
            /// forced hint is read in full, matching readColumnFromORCColumn's "no guess is ever
            /// made" policy, so its entire subtree is selected. Every branch always contributes at
            /// least one id, so ORC's ColumnSelector::selectParents never falls back to its "fully
            /// select every branch or none" override for partial branch selection, and the union's
            /// own tag stream is selected as the automatic parent of the selected branches.
            const DataTypes branch_hints = computeOrcUnionBranchHints(orc_type, non_nullable_type, ignore_case);
            for (size_t i = 0; i < orc_type->getSubtypeCount(); ++i)
            {
                const auto * branch_orc_type = orc_type->getSubtype(i);
                if (branch_hints[i])
                    updateIncludeTypeIds(branch_hints[i], branch_orc_type, ignore_case, include_typeids, requested_structs);
                else
                    include_typeids.insert(branch_orc_type->getColumnId());
            }
            return;
        }
        default:
            return;
    }

    /// A requested type of another kind reads the whole node, and the cast to the requested type converts it or throws.
    include_typeids.insert(orc_type->getColumnId());
}

/// Whether a column of the subtree of `orc_type`, or one of its ancestors (which reads the subtree whole), is included.
static bool isORCTypeRead(
    const ORC::Type & root, const ORC::Type & orc_type, const UnorderedSetWithMemoryTracking<UInt64> & include_typeids)
{
    for (UInt64 id = orc_type.getColumnId(); id <= orc_type.getMaximumColumnId(); ++id)
    {
        if (include_typeids.contains(id))
            return true;
    }

    const ORC::Type * node = &root;
    while (node && node->getColumnId() < orc_type.getColumnId())
    {
        if (include_typeids.contains(node->getColumnId()))
            return true;

        const ORC::Type * child = nullptr;
        for (UInt64 i = 0; i < node->getSubtypeCount() && !child; ++i)
        {
            if (node->getSubtype(i)->getMaximumColumnId() >= orc_type.getColumnId())
                child = node->getSubtype(i);
        }
        node = child;
    }
    return false;
}

/// The field of an ORC struct with the fewest columns, or the struct itself if it has no fields.
static const ORC::Type & getNarrowestORCStructField(const ORC::Type & orc_struct)
{
    const ORC::Type * narrowest = &orc_struct;
    for (UInt64 i = 0; i < orc_struct.getSubtypeCount(); ++i)
    {
        const auto * field = orc_struct.getSubtype(i);
        if (narrowest == &orc_struct
            || field->getMaximumColumnId() - field->getColumnId() < narrowest->getMaximumColumnId() - narrowest->getColumnId())
            narrowest = field;
    }
    return *narrowest;
}

NativeORCBlockInputFormat::NativeORCBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    bool use_prefetch_,
    size_t min_bytes_for_seek_,
    FormatFilterInfoPtr format_filter_info_)
    : IInputFormat(std::move(header_), &in_)
    , block_missing_values(getPort().getHeader().columns())
    , format_settings(format_settings_)
    , skip_stripes(format_settings.orc.skip_stripes)
    , use_prefetch(use_prefetch_)
    , min_bytes_for_seek(min_bytes_for_seek_)
    , format_filter_info(std::move(format_filter_info_))
{
}

/// The Iceberg field ids of the fields of an ORC struct, in order, or nullopt if one of them has none.
static std::optional<VectorWithMemoryTracking<Int64>> getORCFieldIcebergIds(const ORC::Type & struct_type)
{
    VectorWithMemoryTracking<Int64> result;
    result.reserve(struct_type.getSubtypeCount());
    for (size_t i = 0; i < struct_type.getSubtypeCount(); ++i)
    {
        const auto * subtype = struct_type.getSubtype(i);
        Int64 field_id = 0;
        if (!subtype->hasAttributeKey("iceberg.id") || !tryParse(field_id, subtype->getAttributeValue("iceberg.id")))
            return {};
        result.push_back(field_id);
    }
    return result;
}

/// The parsed Iceberg field ids of the ORC structs of one file (see `getORCFieldIcebergIds`), by struct.
using ORCFieldIdsCache = UnorderedMapWithMemoryTracking<const ORC::Type *, std::optional<VectorWithMemoryTracking<Int64>>>;

/// The field of the ORC struct `struct_type` with the Iceberg field id `field_id`: nullptr if no field has it, nullopt if
/// `struct_type` is not a struct or one of its fields has no id (absence cannot be proven).
static std::optional<const ORC::Type *> findORCFieldByIcebergId(const ORC::Type & struct_type, Int64 field_id, ORCFieldIdsCache & cache)
{
    if (struct_type.getKind() != ORC::STRUCT)
        return std::nullopt;
    auto [cached, inserted] = cache.try_emplace(&struct_type);
    if (inserted)
        cached->second = getORCFieldIcebergIds(struct_type);
    const auto & field_ids = cached->second;
    if (!field_ids)
        return std::nullopt;
    auto it = std::find(field_ids->begin(), field_ids->end(), field_id);
    if (it == field_ids->end())
        return static_cast<const ORC::Type *>(nullptr);
    return struct_type.getSubtype(static_cast<uint64_t>(it - field_ids->begin()));
}

/// The fields of the data lake schema from the top-level one down to the field `path`, with their field ids: empty if `path` is
/// not a field.
static VectorWithMemoryTracking<std::pair<String, Int64>> getIcebergFieldLevels(const String & path, const ColumnMapper & column_mapper)
{
    const auto & encoding = column_mapper.getStorageColumnEncoding();
    VectorWithMemoryTracking<std::pair<String, Int64>> levels;
    for (String level = path; !level.empty(); level = column_mapper.getIcebergParentPath(level))
    {
        auto field = encoding.find(level);
        if (field == encoding.end())
            return {};
        levels.emplace_back(level, field->second);
    }
    std::ranges::reverse(levels);
    return levels;
}

/// Whether the column `path` (a field of the data lake schema or a tuple element of one) is absent from the file, matching
/// each struct on its way from the root by Iceberg field id, and whether its `initial-default` applies: inside an absent
/// struct it applies only if every struct from the absent one down has a struct default (else NULL, as in Parquet).
static std::pair<bool, bool> getORCFieldAbsence(
    const String & path, const ColumnMapper & column_mapper, const ORC::Type & file_schema, ORCFieldIdsCache & cache)
{
    const auto levels = getIcebergFieldLevels(path, column_mapper);
    const ORC::Type * level_type = &file_schema;
    for (size_t i = 0; i < levels.size(); ++i)
    {
        auto orc_field = findORCFieldByIcebergId(*level_type, levels[i].second, cache);
        if (!orc_field)
            return {false, false};
        if (!*orc_field)
        {
            for (size_t j = i; j + 1 < levels.size(); ++j)
            {
                /// The struct is the one that has the next field, not a column that has its dot-joined name.
                const Field * struct_default = column_mapper.getIcebergInitialDefault(
                    levels[j].first, column_mapper.getIcebergParentKind(levels[j + 1].first));
                if (!struct_default || struct_default->getType() != Field::Types::Tuple)
                    return {true, false};
            }
            return {true, true};
        }
        level_type = *orc_field;
    }
    return {false, false};
}

/// The reader finds a column of the header that the file does not have at the top level as an element of the top-level struct,
/// or list of structs, of the file that has the first part of its name. A column of the data lake schema with such a name
/// (a column `s.c` beside a struct `s`, or a list `s` of structs) is not an element of `s`, whether `s` has a field `c` or
/// not: a column name is resolved before a subcolumn.
static bool isColumnOfDataLakeSchema(const String & name, const ColumnMapper * column_mapper)
{
    return column_mapper && column_mapper->isIcebergColumnName(name);
}

static DataTypePtr makeTypeHintFromSubcolumns(
    const String & path,
    const ORC::Type * orc_type,
    VectorWithMemoryTracking<std::pair<String, DataTypePtr>> subcolumns,
    const ColumnMapper * column_mapper,
    bool ignore_case,
    ORCFieldIdsCache & field_ids_cache);

/// The ORC type of the column `path` of the data lake schema, matching each struct on its way from the root as the reader
/// selects it: by Iceberg field id if all the fields of the struct have one, else by name. nullptr if it is absent from the
/// file, nullopt if a list or a map is on the way, in which case the reader matches it by name.
static std::optional<const ORC::Type *> resolveORCFieldByIcebergId(
    const String & path, const ColumnMapper & column_mapper, const ORC::Type & file_schema, bool ignore_case, ORCFieldIdsCache & cache)
{
    const auto levels = getIcebergFieldLevels(path, column_mapper);
    if (levels.empty())
        return std::nullopt;
    const ORC::Type * level_type = &file_schema;
    for (size_t i = 0; i < levels.size(); ++i)
    {
        auto orc_field = findORCFieldByIcebergId(*level_type, levels[i].second, cache);
        if (!orc_field && level_type->getKind() == ORC::STRUCT)
        {
            const String name = i == 0 ? levels[i].first : levels[i].first.substr(levels[i - 1].first.size() + 1);
            const auto field = findORCStructFieldByName(level_type, name, ignore_case);
            orc_field = field ? level_type->getSubtype(*field) : nullptr;
        }
        if (!orc_field || !*orc_field)
            return orc_field;
        level_type = *orc_field;
    }
    return level_type;
}

static std::optional<UnorderedMapWithMemoryTracking<UInt64, String>>
getORCTopLevelReadNames(const ORC::Type & file_schema, const ColumnMapper & column_mapper)
{
    const auto field_ids = getORCFieldIcebergIds(file_schema);
    if (!field_ids)
        return std::nullopt;
    const auto & names = column_mapper.getFieldIdToClickHouseName();
    UnorderedMapWithMemoryTracking<UInt64, String> read_names;
    for (size_t i = 0; i < field_ids->size(); ++i)
    {
        const UInt64 column_id = file_schema.getSubtype(i)->getColumnId();
        if (auto it = names.find((*field_ids)[i]); it != names.end())
            read_names.emplace(column_id, it->second);
        else if (ColumnMapper::isReservedIcebergFieldId((*field_ids)[i]))
            read_names.emplace(column_id, file_schema.getFieldName(i));
    }
    return read_names;
}

void NativeORCBlockInputFormat::prepareFileReader()
{
    getFileReader(*in, file_reader, format_settings, use_prefetch, min_bytes_for_seek, is_stopped);
    if (is_stopped)
        return;

    if (format_filter_info)
        format_filter_info->initKeyConditionOnce(buildORCKeyConditionBlock(
            getPort().getHeader(),
            format_filter_info->filter_actions_dag.get(),
            format_settings.orc.case_insensitive_column_matching));

    const bool ignore_case = format_settings.orc.case_insensitive_column_matching;
    const auto & header = getPort().getHeader();
    const auto & file_schema = file_reader->getType();

    /// A column of the data lake schema is absent from the file if a struct on its way identifies all its fields by Iceberg
    /// field id and none of them has the id of the column or of its struct.
    const ColumnMapper * column_mapper = format_filter_info ? format_filter_info->column_mapper.get() : nullptr;
    NameSet absent_columns;
    UnorderedMapWithMemoryTracking<String, Field> absent_column_defaults;
    ORCFieldIdsCache field_ids_cache;
    if (column_mapper)
    {
        for (const auto & column : header)
        {
            const String field = column_mapper->getIcebergFieldPath(column.name);
            const auto [absent, default_applies] = getORCFieldAbsence(field, *column_mapper, file_schema, field_ids_cache);
            if (!absent)
                continue;
            absent_columns.insert(column.name);
            if (!default_applies)
                continue;
            /// A column of the header, or the field that has it as a subcolumn.
            if (auto value = column_mapper->getIcebergInitialDefault(field, column.name, column.type, ColumnMapper::IcebergPathKind::Column))
                absent_column_defaults.emplace(column.name, std::move(*value));
        }
    }

    auto top_level_read_names = column_mapper ? getORCTopLevelReadNames(file_schema, *column_mapper) : std::nullopt;
    UnorderedMapWithMemoryTracking<String, size_t> top_level_fields_by_read_name;
    if (top_level_read_names)
        for (size_t i = 0; i < file_schema.getSubtypeCount(); ++i)
            if (auto it = top_level_read_names->find(file_schema.getSubtype(i)->getColumnId()); it != top_level_read_names->end())
                top_level_fields_by_read_name.emplace(it->second, i);
    auto find_top_level_field = [&](const String & name) -> std::optional<size_t>
    {
        if (!top_level_read_names)
            return findORCStructFieldByName(&file_schema, name, ignore_case);
        auto it = top_level_fields_by_read_name.find(name);
        return it == top_level_fields_by_read_name.end() ? std::nullopt : std::make_optional(it->second);
    };

    UnorderedSetWithMemoryTracking<UInt64> include_typeids;
    VectorWithMemoryTracking<const ORC::Type *> requested_structs;
    /// A same-named field of an absent column has another field id: it is not read. The filter push-down resolves the
    /// columns of the filter by name, so it is disabled if that is not the field that the reader reads by field id.
    bool absent_column_has_namesake = false;
    /// Under the data lake schema, the top-level struct and list columns of the file whose elements are requested, selected
    /// with the type hint that `orcColumnsToCHChunk` reads them with, so that their fields are matched by field id.
    UnorderedMapWithMemoryTracking<String, DataTypePtr> nested_table_type_hints;
    for (const auto & column : header)
    {
        auto adjusted_type = column.type;
        /// Under the data lake schema the fields of a struct are selected below by field id, so the name of a column is
        /// resolved through the structs only for an absent one.
        const ORC::Type * orc_type = nullptr;
        const bool absent = absent_columns.contains(column.name);
        bool name_is_ambiguous = false;
        if (!column_mapper || absent)
            orc_type = traverseDownORCTypeByName(
                column.name, &file_schema, adjusted_type, ignore_case, absent ? &name_is_ambiguous : nullptr);
        if (absent && (orc_type || name_is_ambiguous))
        {
            absent_column_has_namesake = true;
            continue;
        }
        if (column_mapper)
        {
            if (auto field = find_top_level_field(column.name))
            {
                updateIncludeTypeIds(
                    column.type,
                    file_schema.getSubtype(*field),
                    ignore_case,
                    include_typeids,
                    requested_structs,
                    column_mapper,
                    column.name);
                continue;
            }
            /// The file does not have this column: it is not an element of another column that has the first part of its name.
            if (isColumnOfDataLakeSchema(column.name, column_mapper))
                continue;
            const String nested_table_name = Nested::extractTableName(column.name);
            if (auto field = find_top_level_field(nested_table_name); field && nested_table_name != column.name)
            {
                const auto * nested_table_orc_type = file_schema.getSubtype(*field);
                const auto orc_kind = nested_table_orc_type->getKind();
                if (orc_kind == ORC::STRUCT || orc_kind == ORC::LIST)
                {
                    if (!nested_table_type_hints.contains(nested_table_name))
                    {
                        VectorWithMemoryTracking<std::pair<String, DataTypePtr>> subcolumns;
                        for (const auto & name_and_type : header.getNamesAndTypesList())
                            if (name_and_type.name.starts_with(nested_table_name + ".")
                                && !isColumnOfDataLakeSchema(name_and_type.name, column_mapper))
                                subcolumns.emplace_back(name_and_type.name.substr(nested_table_name.size() + 1), name_and_type.type);
                        auto nested_table_type = makeTypeHintFromSubcolumns(
                            nested_table_name,
                            nested_table_orc_type,
                            std::move(subcolumns),
                            column_mapper,
                            ignore_case,
                            field_ids_cache);
                        updateIncludeTypeIds(
                            nested_table_type,
                            nested_table_orc_type,
                            ignore_case,
                            include_typeids,
                            requested_structs,
                            column_mapper,
                            nested_table_name);
                        nested_table_type_hints.emplace(nested_table_name, std::move(nested_table_type));
                    }
                    continue;
                }
            }
        }
        if (orc_type)
            updateIncludeTypeIds(adjusted_type, orc_type, ignore_case, include_typeids, requested_structs);
    }

    /// A requested struct none of whose requested fields is in the file is still read, through its narrowest field,
    /// for its presence and the sizes of the lists and maps around it; the cast to the requested type then fills the
    /// requested fields with defaults. Inner structs first, as a read inner one makes its parents read.
    std::ranges::sort(requested_structs, std::greater{}, &ORC::Type::getColumnId);
    UnorderedSetWithMemoryTracking<UInt64> count_only_fields;
    for (const auto * orc_struct : requested_structs)
    {
        if (isORCTypeRead(file_schema, *orc_struct, include_typeids))
            continue;
        const auto & narrowest = getNarrowestORCStructField(*orc_struct);
        include_typeids.insert(narrowest.getColumnId());
        if (&narrowest != orc_struct)
            count_only_fields.insert(narrowest.getColumnId());
    }
    include_indices.assign(include_typeids.begin(), include_typeids.end());

    /// A struct is read with only its selected fields, so whether they are matched by field id is told on the file's struct.
    UnorderedSetWithMemoryTracking<UInt64> structs_without_field_ids;
    if (column_mapper)
    {
        for (const auto * orc_struct : requested_structs)
            if (!getORCFieldIcebergIds(*orc_struct))
                structs_without_field_ids.insert(orc_struct->getColumnId());
    }

    /// The filter names the columns of the current schema, also tuple elements that the header has only through their parent.
    const ColumnMapper * filter_column_mapper = format_filter_info && format_filter_info->current_schema_column_mapper
        ? format_filter_info->current_schema_column_mapper.get()
        : column_mapper;
    if (filter_column_mapper && format_filter_info->filter_actions_dag && !absent_column_has_namesake)
    {
        for (const auto & required : format_filter_info->filter_actions_dag->getRequiredColumns())
        {
            /// Either the column is absent and a dropped field has its name, or the field with its name is another one
            /// (a field renamed to the name of a dropped one), while the reader reads the field with its field id.
            auto adjusted_type = required.type;
            bool name_is_ambiguous = false;
            const auto * field_by_name
                = traverseDownORCTypeByName(required.name, &file_schema, adjusted_type, ignore_case, &name_is_ambiguous);
            const auto field_by_id
                = resolveORCFieldByIcebergId(required.name, *filter_column_mapper, file_schema, ignore_case, field_ids_cache);
            if (name_is_ambiguous || (field_by_name && field_by_id && *field_by_id != field_by_name))
            {
                absent_column_has_namesake = true;
                break;
            }
        }
    }

    orc_column_to_ch_column = std::make_unique<ORCColumnToCHColumn>(
        header,
        file_schema,
        format_settings,
        std::move(count_only_fields),
        column_mapper,
        std::move(absent_columns),
        std::move(absent_column_defaults),
        std::move(nested_table_type_hints),
        std::move(structs_without_field_ids),
        std::move(top_level_read_names));

    if (format_settings.orc.filter_push_down && format_filter_info && format_filter_info->key_condition && !sargs
        && !absent_column_has_namesake)
    {
        sargs = buildORCSearchArgument(*format_filter_info->key_condition, header, file_schema, format_settings);
        row_group_filter = buildORCRowGroupFilter(*format_filter_info, header, file_schema, format_settings);
    }

    selected_stripes = calculateSelectedStripes(static_cast<int>(file_reader->getNumberOfStripes()), skip_stripes);
    read_iterator = 0;
    prefetch_iterator = 0;

    if (use_prefetch)
        prefetchStripes();
}

void NativeORCBlockInputFormat::prefetchStripes()
{
    if (prefetch_iterator >= selected_stripes.size())
        return;

    size_t total_stripe_size = 0;
    VectorWithMemoryTracking<uint32_t> stripes;
    while (prefetch_iterator < selected_stripes.size() && total_stripe_size < min_bytes_for_seek)
    {
        int stripe = selected_stripes[prefetch_iterator];
        stripes.push_back(stripe);

        total_stripe_size += ORC::Reader::getStripeLength(file_reader->getStripe(stripe));
        ++prefetch_iterator;
    }

    Stopwatch time;
    file_reader->preBuffer(stripes, include_indices);
    LOG_TEST(
        getLogger("NativeORCBlockInputFormat"),
        "Prefetch {} stripes with {} columns and {} bytes takes {} ms",
        stripes.size(),
        include_indices.size(),
        total_stripe_size,
        time.elapsedMilliseconds());
}

VectorWithMemoryTracking<int> NativeORCBlockInputFormat::calculateSelectedStripes(int num_stripes, const UnorderedSetWithMemoryTracking<int> & skip_stripes)
{
    VectorWithMemoryTracking<int> result;
    result.reserve(std::max<ssize_t>(num_stripes - skip_stripes.size(), 0));
    for (int stripe = 0; stripe < num_stripes; ++stripe)
    {
        if (skip_stripes.contains(stripe))
            continue;

        result.push_back(stripe);
    }
    return result;
}

bool NativeORCBlockInputFormat::prepareStripeReader()
{
    chassert(file_reader);

    if (read_iterator >= selected_stripes.size())
        return false;

    int current_stripe = selected_stripes[read_iterator];
    current_stripe_info = &file_reader->getStripe(current_stripe);
    if (!current_stripe_info->number_of_rows)
        throw Exception(ErrorCodes::INCORRECT_DATA, "ORC stripe {} has no rows", current_stripe);

    ORC::RowReaderOptions row_reader_options;
    row_reader_options.enable_lazy_decoding = format_settings.orc.dictionary_as_low_cardinality;
    row_reader_options.include_types = include_indices;
    row_reader_options.timezone_name = format_settings.orc.reader_time_zone_name;
    row_reader_options.range_offset = current_stripe_info->offset;
    row_reader_options.range_length = ORC::Reader::getStripeLength(*current_stripe_info);
    if (format_settings.orc.filter_push_down && sargs)
    {
        row_reader_options.search_argument = sargs;
        row_reader_options.row_group_filter = row_group_filter;
    }
    stripe_reader = file_reader->createRowReader(row_reader_options);
    ++read_iterator;

    if (use_prefetch)
    {
        /// Release outdated buffer before boundary to avoid OOM
        file_reader->releaseBuffer(current_stripe_info->offset);

        /// Prefetch next selected stripe
        prefetchStripes();
    }

    return true;
}

Chunk NativeORCBlockInputFormat::read()
{
    block_missing_values.clear();

    if (!file_reader)
        prepareFileReader();

    if (need_only_count)
    {
        if (read_iterator >= selected_stripes.size())
            return {};

        int current_stripe = selected_stripes[read_iterator];
        ++read_iterator;
        return getChunkForCount(file_reader->getStripe(current_stripe).number_of_rows);
    }

    if (!stripe_reader)
    {
        if (!prepareStripeReader())
            return {};
    }

    if (is_stopped)
        return {};

    /// The values are decoded directly into the columns of the batch, which are then handed over to the chunk.
    Stopwatch time;
    auto batch = stripe_reader->createRowBatch();
    while (true)
    {
        if (stripe_reader->next(*batch, static_cast<size_t>(format_settings.orc.row_batch_size)))
            break;

        /// No more rows to read in current stripe, continue to prepare reading next stripe
        if (!prepareStripeReader())
            return {};
    }

    Chunk res;
    size_t num_rows = batch->numElements;
    LOG_TEST(getLogger("NativeORCBlockInputFormat"), "Read {} rows take {} ms", num_rows, time.elapsedMilliseconds());

    time.restart();
    const auto & schema = stripe_reader->getSelectedType();
    orc_column_to_ch_column->orcTableToCHChunk(res, &schema, batch.get(), num_rows, &block_missing_values);
    LOG_TEST(getLogger("NativeORCBlockInputFormat"), "Convert {} rows take {} ms", num_rows, time.elapsedMilliseconds());

    if (format_filter_info && format_filter_info->need_row_numbers)
        res.getChunkInfos().add(std::make_shared<ChunkInfoRowNumbers>(stripe_reader->getRowNumber()));

    approx_bytes_read_for_chunk = num_rows * ORC::Reader::getStripeLength(*current_stripe_info) / current_stripe_info->number_of_rows;
    return res;
}

void NativeORCBlockInputFormat::resetParser()
{
    IInputFormat::resetParser();

    file_reader.reset();
    stripe_reader.reset();
    include_indices.clear();
    sargs.reset();
    row_group_filter = nullptr;
    block_missing_values.clear();
}

const BlockMissingValues * NativeORCBlockInputFormat::getMissingValues() const
{
    return &block_missing_values;
}

NativeORCSchemaReader::NativeORCSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : ISchemaReader(in_), format_settings(format_settings_)
{
}

void NativeORCSchemaReader::initializeIfNeeded()
{
    if (initialized)
        return;
    getFileReader(in, file_reader, format_settings, false, 0, is_stopped);
    initialized = true;
}

NamesAndTypesList NativeORCSchemaReader::readSchema()
{
    initializeIfNeeded();

    const auto & schema = file_reader->getType();
    Block header;
    std::optional<ORC::Proto::StripeFooter> first_stripe_footer;
    if (file_reader->getNumberOfStripes())
        first_stripe_footer = file_reader->readStripeFooter(0);

    {
        for (size_t i = 0; i < schema.getSubtypeCount(); ++i)
        {
            const std::string & name = schema.getFieldName(i);
            const ORC::Type * orc_type = schema.getSubtype(i);

            bool skipped = false;
            DataTypePtr type = parseORCType(
                orc_type,
                format_settings.orc.skip_columns_with_unsupported_types_in_schema_inference,
                format_settings.orc.dictionary_as_low_cardinality,
                first_stripe_footer ? &*first_stripe_footer : nullptr,
                skipped,
                format_settings.max_parser_depth);
            if (!skipped)
                header.insert(ColumnWithTypeAndName{type, name});
        }
    }

    /// ORC doesn't have non-nullable data types.
    if (format_settings.schema_inference_make_columns_nullable != 0)
        return getNamesAndRecursivelyNullableTypes(header, format_settings);
    return header.getNamesAndTypesList();
}

std::optional<size_t> NativeORCSchemaReader::readNumberOrRows()
{
    initializeIfNeeded();
    return file_reader->getNumberOfRows();
}

ORCColumnToCHColumn::ORCColumnToCHColumn(
    const Block & header_,
    const ORC::Type & file_schema_,
    const FormatSettings & format_settings_,
    UnorderedSetWithMemoryTracking<UInt64> count_only_fields_,
    const ColumnMapper * column_mapper_,
    NameSet absent_columns_,
    UnorderedMapWithMemoryTracking<String, Field> absent_column_defaults_,
    UnorderedMapWithMemoryTracking<String, DataTypePtr> nested_table_type_hints_,
    UnorderedSetWithMemoryTracking<UInt64> structs_without_field_ids_,
    std::optional<UnorderedMapWithMemoryTracking<UInt64, String>> top_level_read_names_)
    : header(header_)
    , format_settings(format_settings_)
    , file_schema(file_schema_)
    , allow_missing_columns(format_settings.orc.allow_missing_columns)
    , null_as_default(format_settings.null_as_default)
    , case_insensitive_matching(format_settings.orc.case_insensitive_column_matching)
    , dictionary_as_low_cardinality(format_settings.orc.dictionary_as_low_cardinality)
    , date_time_overflow_behavior(format_settings.date_time_overflow_behavior)
    , count_only_fields(std::move(count_only_fields_))
    , column_mapper(column_mapper_)
    , absent_columns(std::move(absent_columns_))
    , absent_column_defaults(std::move(absent_column_defaults_))
    , nested_table_type_hints(std::move(nested_table_type_hints_))
    , structs_without_field_ids(std::move(structs_without_field_ids_))
    , top_level_read_names(std::move(top_level_read_names_))
{
}

void ORCColumnToCHColumn::orcTableToCHChunk(
    Chunk & res, const ORC::Type * schema, const ORC::ColumnVectorBatch * table, size_t num_rows, BlockMissingValues * block_missing_values)
{
    const auto * struct_batch = dynamic_cast<const ORC::StructVectorBatch *>(table);
    if (!struct_batch)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ORC table must be StructVectorBatch but is {}", demangle(typeid(*table).name()));

    if (schema->getSubtypeCount() != struct_batch->fields.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "ORC table has {} fields but schema has {}", struct_batch->fields.size(), schema->getSubtypeCount());

    size_t field_num = struct_batch->fields.size();
    NameToColumnPtr name_to_column_ptr;
    /// The file's own spellings, in file order: the keys above are what a request is matched
    /// against, and a case-folded match has to pick among them in a fixed order.
    Names orc_field_names;
    orc_field_names.reserve(field_num);
    for (size_t i = 0; i < field_num; ++i)
    {
        String name = schema->getFieldName(i);
        const auto * field = struct_batch->fields[i];
        if (!field)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ORC table field {} is null", name);

        if (top_level_read_names)
        {
            auto it = top_level_read_names->find(schema->getSubtype(i)->getColumnId());
            if (it == top_level_read_names->end())
                continue;
            name = it->second;
        }
        name_to_column_ptr[name] = {field, schema->getSubtype(i)};
        orc_field_names.push_back(name);
    }

    orcColumnsToCHChunk(res, name_to_column_ptr, orc_field_names, num_rows, block_missing_values);
}

/// Creates a null bytemap from ORC's not-null bytemap
static ColumnPtr readByteMapFromORCColumn(const ORC::ColumnVectorBatch * orc_column)
{
    if (!orc_column->hasNulls)
        return ColumnUInt8::create(orc_column->numElements, static_cast<UInt8>(0));

    auto nullmap_column = ColumnUInt8::create();
    PaddedPODArray<UInt8> & bytemap_data = assert_cast<ColumnVector<UInt8> &>(*nullmap_column).getData();
    bytemap_data.resize(orc_column->numElements);

    for (size_t i = 0; i < orc_column->numElements; ++i)
        bytemap_data[i] = 1 - orc_column->notNull[i];
    return nullmap_column;
}


static const ORC::ColumnVectorBatch * getNestedORCColumn(const ORC::ListVectorBatch * orc_column)
{
    return orc_column->elements.get();
}

/// The reader decodes the lengths directly into the end offsets, as in `ColumnArray`.
template <typename BatchType>
static ColumnPtr readOffsetsFromORCListColumn(const BatchType * orc_column)
{
    return orc_column->offsets;
}

/// The values of the primitive types are decoded directly into the columns (with zeros for the nulls).
static ColumnWithTypeAndName
readColumnWithBooleanData(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    const auto & orc_bool_column = typeid_cast<const ORC::BoolVectorBatch &>(*orc_column);
    return {orc_bool_column.column, DataTypeFactory::instance().get("Bool"), column_name};
}


template <typename NumericType>
static ColumnWithTypeAndName
readColumnWithNumericData(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    const auto & orc_numeric_column = typeid_cast<const ORC::NumericVectorBatch<NumericType> &>(*orc_column);
    return {orc_numeric_column.column, make_intrusive<DataTypeNumber<NumericType>>(), column_name};
}


static ColumnWithTypeAndName readColumnWithEncodedStringOrFixedStringData(
    const ORC::ColumnVectorBatch * orc_column, const String & column_name, bool nullable,
    const DataTypeFixedString * fixed_type = nullptr)
{
    const auto & orc_str_column = dynamic_cast<const ORC::EncodedStringVectorBatch &>(*orc_column);
    /// NULL rows stay NULL: the conversion to the requested type gives them its default.
    nullable = nullable || orc_str_column.hasNulls;

    /// Fill CH holder_column with ORC dictionary
    /// Note that holder_column is always a ColumnString or ColumnFixedstring whether nullable is true or false, because ORC dictionary doesn't contain null values.
    DataTypePtr holder_type;
    if (fixed_type)
        holder_type = make_intrusive<DataTypeFixedString>(fixed_type->getN());
    else
        holder_type = make_intrusive<DataTypeString>();

    DataTypePtr nested_type = nullable ? make_intrusive<DataTypeNullable>(holder_type) : holder_type;
    auto internal_type = make_intrusive<DataTypeLowCardinality>(std::move(nested_type));

    size_t rows = orc_str_column.numElements;
    const auto & orc_dict = assert_cast<const ColumnString &>(*orc_str_column.dictionary->column);
    size_t dict_size = orc_dict.size();
    if (dict_size == 0)
    {
        /// Only nulls can be encoded with an empty dictionary.
        for (size_t i = 0; i < rows; ++i)
        {
            if (!orc_str_column.hasNulls || orc_str_column.notNull[i])
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "ORC dictionary index {} at row {} is out of range [0, 0)",
                    orc_str_column.index[i], i);
        }
        auto result_column = internal_type->createColumn();
        result_column->insertManyDefaults(rows);
        return {std::move(result_column), internal_type, column_name};
    }

    /// The dictionary of ORC is already a `ColumnString`, which is the holder for `String`.
    ColumnPtr holder_column = orc_str_column.dictionary->column;
    if (fixed_type)
    {
        const size_t n = fixed_type->getN();
        auto fixed_holder_column = ColumnFixedString::create(n);
        PaddedPODArray<UInt8> & column_chars = fixed_holder_column->getChars();
        column_chars.resize_fill(dict_size * n);
        for (size_t i = 0; i < dict_size; ++i)
        {
            auto value = orc_dict.getDataAt(i);
            if (value.size() > n)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "ORC dictionary entry {} has size {} that exceeds the declared FixedString length {}",
                    i, value.size(), n);
            memcpy(&column_chars[i * n], value.data(), value.size());
        }
        holder_column = std::move(fixed_holder_column);
    }

    /// Insert CH dictionary_column from holder_column
    auto tmp_internal_column = internal_type->createColumn();
    auto dictionary_column = IColumn::mutate(assert_cast<ColumnLowCardinality *>(tmp_internal_column.get())->getDictionaryPtr());
    auto index_column
        = dynamic_cast<IColumnUnique *>(dictionary_column.get())->uniqueInsertRangeFrom(*holder_column, 0, holder_column->size());

    auto check_index = [&](Int64 orc_index, size_t row) -> Int64
    {
        if (orc_index < 0 || static_cast<size_t>(orc_index) >= dict_size)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "ORC dictionary index {} at row {} is out of range [0, {})",
                orc_index, row, dict_size);
        return orc_index;
    };

    /// Fill index_column and wrap it with LowCardinality
    auto call_by_type = [&](auto index_type) -> MutableColumnPtr
    {
        using IndexType = decltype(index_type);
        const ColumnVector<IndexType> * concrete_index_column = checkAndGetColumn<ColumnVector<IndexType>>(index_column.get());
        if (!concrete_index_column)
            return nullptr;

        const auto & index_data = concrete_index_column->getData();
        auto new_index_column = ColumnVector<IndexType>::create(rows);
        auto & new_index_data = dynamic_cast<ColumnVector<IndexType> &>(*new_index_column).getData();

        if (!orc_str_column.hasNulls)
        {
            for (size_t i = 0; i < rows; ++i)
            {
                /// First map row index to ORC dictionary index, then map ORC dictionary index to CH dictionary index
                new_index_data[i] = index_data[check_index(orc_str_column.index[i], i)];
            }
        }
        else
        {
            for (size_t i = 0; i < rows; ++i)
            {
                /// Index 0 of the nullable dictionary is the NULL value.
                new_index_data[i] = orc_str_column.notNull[i] ? index_data[check_index(orc_str_column.index[i], i)] : 0;
            }
        }

        return ColumnLowCardinality::create(std::move(dictionary_column), std::move(new_index_column), /*is_shared=*/false);
    };

    MutableColumnPtr internal_column;
    if (!internal_column)
        internal_column = call_by_type(UInt8());
    if (!internal_column)
        internal_column = call_by_type(UInt16());
    if (!internal_column)
        internal_column = call_by_type(UInt32());
    if (!internal_column)
        internal_column = call_by_type(UInt64());
    return {std::move(internal_column), internal_type, column_name};
}

static const ColumnString & getStringColumnFromBatch(const ORC::ColumnVectorBatch * orc_column, ColumnPtr & holder)
{
    holder = ORC::getStringColumn(dynamic_cast<const ORC::StringVectorBatch &>(*orc_column));
    return assert_cast<const ColumnString &>(*holder);
}

static ColumnWithTypeAndName
readColumnWithStringData(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    ColumnPtr column;
    getStringColumnFromBatch(orc_column, column);
    return {column, make_intrusive<DataTypeString>(), column_name};
}

static ColumnWithTypeAndName readColumnWithFixedStringData(
    const ORC::ColumnVectorBatch * orc_column,
    const String & column_name,
    size_t fixed_len)
{
    ColumnPtr holder;
    const auto & strings = getStringColumnFromBatch(orc_column, holder);
    auto internal_type = make_intrusive<DataTypeFixedString>(fixed_len);
    auto internal_column = internal_type->createColumn();
    PaddedPODArray<UInt8> & column_chars = assert_cast<ColumnFixedString &>(*internal_column).getChars();
    column_chars.reserve(orc_column->numElements * fixed_len);

    for (size_t i = 0; i < orc_column->numElements; ++i)
    {
        /// The null values are empty strings.
        auto value = strings.getDataAt(i);
        if (value.size() > fixed_len)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "ORC string value at row {} has size {} that doesn't fit into FixedString({})",
                i, value.size(), fixed_len);

        column_chars.insert_assume_reserved(value.data(), value.data() + value.size());
        /// Zero-pad shorter values to the fixed width to keep the FixedString layout consistent.
        if (value.size() < fixed_len)
            column_chars.resize_fill(column_chars.size() + (fixed_len - value.size()));
    }

    return {std::move(internal_column), internal_type, column_name};
}


template <typename DecimalType, typename BatchType>
static ColumnWithTypeAndName readColumnWithDecimalDataCast(
    const ORC::ColumnVectorBatch * orc_column, const String & column_name, DataTypePtr internal_type)
{
    using NativeType = typename DecimalType::NativeType;
    static_assert(std::is_same_v<BatchType, ORC::Decimal128VectorBatch> || std::is_same_v<BatchType, ORC::Decimal64VectorBatch>);

    auto internal_column = internal_type->createColumn();
    auto & column_data = static_cast<ColumnDecimal<DecimalType> &>(*internal_column).getData();
    column_data.reserve(orc_column->numElements);

    const auto * orc_decimal_column = dynamic_cast<const BatchType *>(orc_column);
    for (size_t i = 0; i < orc_decimal_column->numElements; ++i)
    {
        if (!orc_decimal_column->hasNulls || orc_decimal_column->notNull[i])
        {
            DecimalType decimal_value{};
            if constexpr (std::is_same_v<BatchType, ORC::Decimal128VectorBatch>)
            {
                decimal_value.value = static_cast<NativeType>(orc_decimal_column->values[i]);
            }
            else
                decimal_value.value = static_cast<NativeType>(orc_decimal_column->values[i]);

            column_data.push_back(std::move(decimal_value));
        }
        else
            column_data.push_back(DecimalType{});
    }

    return {std::move(internal_column), internal_type, column_name};
}

static ColumnWithTypeAndName
readIPv6ColumnFromBinaryData(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    ColumnPtr holder;
    const auto & strings = getStringColumnFromBatch(orc_column, holder);

    for (size_t i = 0; i < orc_column->numElements; ++i)
    {
        /// If at least one value size is not 16 bytes, fallback to reading String column and further cast to IPv6.
        if ((!orc_column->hasNulls || orc_column->notNull[i]) && strings.getDataAt(i).size() != sizeof(IPv6))
            return {holder, make_intrusive<DataTypeString>(), column_name};
    }

    auto internal_type = make_intrusive<DataTypeIPv6>();
    auto internal_column = internal_type->createColumn();
    auto & ipv6_column = assert_cast<ColumnIPv6 &>(*internal_column);
    ipv6_column.reserve(orc_column->numElements);

    for (size_t i = 0; i < orc_column->numElements; ++i)
    {
        if (!orc_column->hasNulls || orc_column->notNull[i])
        {
            auto value = strings.getDataAt(i);
            ipv6_column.insertData(value.data(), value.size());
        }
        else
            ipv6_column.insertDefault();
    }

    return {std::move(internal_column), internal_type, column_name};
}

static ColumnWithTypeAndName
readUUIDColumnFromIcebergBinaryData(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    ColumnPtr holder;
    const auto & strings = getStringColumnFromBatch(orc_column, holder);

    auto internal_type = make_intrusive<DataTypeUUID>();
    auto internal_column = internal_type->createColumn();
    auto & data = assert_cast<ColumnUUID &>(*internal_column).getData();
    data.resize_fill(orc_column->numElements);

    for (size_t i = 0; i < orc_column->numElements; ++i)
    {
        if (orc_column->hasNulls && !orc_column->notNull[i])
            continue;
        auto value = strings.getDataAt(i);
        if (value.size() != sizeof(UUID))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Value of Iceberg uuid column {} in ORC has {} bytes, expected {}", column_name, value.size(), sizeof(UUID));
        UUIDHelpers::getHighBytes(data[i]) = unalignedLoadBigEndian<UInt64>(value.data());
        UUIDHelpers::getLowBytes(data[i]) = unalignedLoadBigEndian<UInt64>(value.data() + sizeof(UInt64));
    }
    return {std::move(internal_column), internal_type, column_name};
}

static ColumnWithTypeAndName
readIPv4ColumnWithInt32Data(const ORC::ColumnVectorBatch * orc_column, const String & column_name)
{
    const auto & data = typeid_cast<const ORC::IntVectorBatch &>(*orc_column).getData();

    auto internal_type = make_intrusive<DataTypeIPv4>();
    auto internal_column = internal_type->createColumn();
    auto & column_data = assert_cast<ColumnIPv4 &>(*internal_column).getData();
    column_data.resize(data.size());
    /// The null values are zeros.
    for (size_t i = 0; i < data.size(); ++i)
        column_data[i] = static_cast<UInt32>(data[i]);

    return {std::move(internal_column), internal_type, column_name};
}

template <typename ColumnType>
static ColumnWithTypeAndName readColumnWithBigNumberFromBinaryData(
    const ORC::ColumnVectorBatch * orc_column, const String & column_name, const DataTypePtr & column_type)
{
    ColumnPtr holder;
    const auto & strings = getStringColumnFromBatch(orc_column, holder);

    auto internal_column = column_type->createColumn();
    auto & integer_column = assert_cast<ColumnType &>(*internal_column);
    integer_column.reserve(orc_column->numElements);

    for (size_t i = 0; i < orc_column->numElements; ++i)
    {
        if (!orc_column->hasNulls || orc_column->notNull[i])
        {
            auto value = strings.getDataAt(i);
            if (sizeof(typename ColumnType::ValueType) != value.size())
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "ValueType size {} of column {} is not equal to size of binary data {}",
                    sizeof(typename ColumnType::ValueType),
                    integer_column.getName(),
                    value.size());

            integer_column.insertData(value.data(), value.size());
        }
        else
        {
            integer_column.insertDefault();
        }
    }
    return {std::move(internal_column), column_type, column_name};
}

static ColumnWithTypeAndName readColumnWithDateData(
    const ORC::ColumnVectorBatch * orc_column,
    const String & column_name,
    const DataTypePtr & raw_type_hint,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior)
{
    /// The hint is the raw header type: `readColumnFromORCColumn` strips an outer Nullable but not
    /// LowCardinality, so e.g. a LowCardinality(DateTime('UTC')) target would fall through to the
    /// raw Int32 branch below and the later context-less cast would read the day count as unix
    /// seconds. Strip the wrappers so such targets take the same branches as the plain types.
    const DataTypePtr type_hint = raw_type_hint ? removeNullable(recursiveRemoveLowCardinality(raw_type_hint)) : nullptr;

    DataTypePtr internal_type;
    bool check_date32_range = false;
    bool check_date_range = false;
    bool check_datetime_range = false;
    bool check_datetime64_range = false;
    Int32 datetime64_min_day = 0;
    Int32 datetime64_max_day = 0;

    /// Make result type Date32 when requested type is actually Date32 or when we use schema inference
    if (!type_hint || isDate32(*type_hint))
    {
        internal_type = make_intrusive<DataTypeDate32>();
        check_date32_range = true;
    }
    else if (isDate(*type_hint))
    {
        /// Date type is not supported in ORC format according to the docs
        /// ORC date type is INT32, which can represent dates outside the Date
        /// type range [0, 65535]. Validate the range and throw an error
        internal_type = make_intrusive<DataTypeInt32>();
        check_date_range = true;
    }
    else if (isDateTime(*type_hint))
    {
        /// Keep the intermediate as Date32, so the later cast converts the day count to midnight
        /// of that day instead of reading it as unix seconds. The cast is context-less, so
        /// `date_time_overflow_behavior` does not reach it and a day number whose midnight does
        /// not fit into DateTime would wrap to an unrelated timestamp. Validate the range here
        /// against the same [0, MAX_DATETIME_DAY_NUM] window that `ToDateTimeImpl` uses.
        internal_type = make_intrusive<DataTypeDate32>();
        check_datetime_range = true;
    }
    else if (isDateTime64(*type_hint))
    {
        /// Keep the intermediate as Date32, so the later cast converts the day count to midnight
        /// of that day instead of reading it as raw DateTime64 ticks. The cast is context-less and
        /// therefore clamps whole seconds that do not fit the target scale, so validate the day
        /// number here against what the scale can represent - at scale 9 that is only up to
        /// `2262-04-11`, far below the Date32 upper bound.
        const auto & dt64_type = assert_cast<const DataTypeDateTime64 &>(*type_hint);
        const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<DateTime64::NativeType>(dt64_type.getScale());
        std::tie(datetime64_min_day, datetime64_max_day) = getDateTime64DayNumRange(scale_multiplier, dt64_type.getTimeZone());
        internal_type = make_intrusive<DataTypeDate32>();
        check_datetime64_range = true;
    }
    else
    {
        internal_type = make_intrusive<DataTypeInt32>();
    }

    const auto * orc_int_column = dynamic_cast<const ORC::LongVectorBatch *>(orc_column);
    const auto & orc_int_data = orc_int_column->getData();
    auto internal_column = internal_type->createColumn();
    PaddedPODArray<Int32> & column_data = assert_cast<ColumnVector<Int32> &>(*internal_column).getData();
    column_data.reserve(orc_int_column->numElements);

    for (size_t i = 0; i < orc_int_column->numElements; ++i)
    {
        if (!orc_int_column->hasNulls || orc_int_column->notNull[i])
        {
            /// Range-check the original Int64 day count before narrowing to Int32,
            /// otherwise a malformed value could wrap into an apparently valid date.
            Int64 days_num = orc_int_data[i];
            if (check_date32_range && (days_num > DATE_LUT_MAX_EXTEND_DAY_NUM || days_num < DATE_LUT_MIN_EXTEND_DAY_NUM))
            {
                if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    days_num = (days_num < DATE_LUT_MIN_EXTEND_DAY_NUM) ? DATE_LUT_MIN_EXTEND_DAY_NUM : DATE_LUT_MAX_EXTEND_DAY_NUM;
                else
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Input value {} of a column \"{}\" exceeds the range of type Date32, which is [{}, {}]",
                        days_num,
                        column_name,
                        DATE_LUT_MIN_EXTEND_DAY_NUM,
                        DATE_LUT_MAX_EXTEND_DAY_NUM);
            }

            if (check_date_range && (days_num > DATE_LUT_MAX_DAY_NUM || days_num < 0))
            {
                if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    days_num = (days_num < 0) ? 0 : DATE_LUT_MAX_DAY_NUM;
                else
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Input value {} of a column \"{}\" exceeds the range of type Date, which is [0, {}]",
                        days_num,
                        column_name,
                        DATE_LUT_MAX_DAY_NUM);
            }

            if (check_datetime64_range && (days_num > datetime64_max_day || days_num < datetime64_min_day))
            {
                if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    days_num = (days_num < datetime64_min_day) ? datetime64_min_day : datetime64_max_day;
                else
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Input value {} of a column \"{}\" exceeds the day range representable by type {}, which is [{}, {}]",
                        days_num,
                        column_name,
                        type_hint->getName(),
                        datetime64_min_day,
                        datetime64_max_day);
            }

            if (check_datetime_range && (days_num > MAX_DATETIME_DAY_NUM || days_num < 0))
            {
                if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    days_num = (days_num < 0) ? 0 : MAX_DATETIME_DAY_NUM;
                else
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Input value {} of a column \"{}\" exceeds the day range of type DateTime, which is [0, {}]",
                        days_num,
                        column_name,
                        MAX_DATETIME_DAY_NUM);
            }

            column_data.push_back(static_cast<Int32>(days_num));
        }
        else
        {
            column_data.push_back(0);
        }
    }

    return {std::move(internal_column), internal_type, column_name};
}

static ColumnWithTypeAndName readColumnWithTimestampData(
    const ORC::ColumnVectorBatch * orc_column,
    const String & column_name,
    const DataTypePtr & type_hint,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior)
{
    const auto * orc_ts_column = dynamic_cast<const ORC::TimestampVectorBatch *>(orc_column);

    /// ORC stores timestamps as (seconds, nanoseconds). ClickHouse used to convert them through a fixed
    /// DateTime64(9) intermediate (seconds * 1e9 + nanoseconds), which overflows Int64 for timestamps beyond
    /// ~year 2262 even when the requested DateTime64 scale can represent the value (e.g. Iceberg's DateTime64(6)).
    /// Read directly at the requested scale so such values round-trip like Parquet, and only handle overflow when
    /// even the target scale does not fit Int64.
    UInt32 scale = 9;
    if (type_hint)
    {
        const auto * dt64_hint = typeid_cast<const DataTypeDateTime64 *>(removeNullable(recursiveRemoveLowCardinality(type_hint)).get());
        if (dt64_hint)
            scale = dt64_hint->getScale();
    }

    auto internal_type = make_intrusive<DataTypeDateTime64>(scale);
    auto internal_column = internal_type->createColumn();
    auto & column_data = assert_cast<ColumnDateTime64 &>(*internal_column).getData();
    column_data.reserve(orc_ts_column->numElements);

    /// Factor to go from nanoseconds down to the target scale (scale is in [0, 9]).
    const Int128 divisor = DecimalUtils::scaleMultiplier<Int128>(9 - scale);
    const Int128 int64_min = std::numeric_limits<Int64>::min();
    const Int128 int64_max = std::numeric_limits<Int64>::max();

    for (size_t i = 0; i < orc_ts_column->numElements; ++i)
    {
        if (!orc_ts_column->hasNulls || orc_ts_column->notNull[i])
        {
            const Int64 seconds = orc_ts_column->data[i];
            const Int64 nanoseconds = orc_ts_column->nanoseconds[i];

            /// seconds * 1e9 + nanoseconds cannot overflow Int128 (|seconds| < 2^63, product < ~9.2e27 << Int128 max).
            const Int128 nanos_total = static_cast<Int128>(seconds) * 1'000'000'000 + nanoseconds;
            /// Integer division truncates toward zero, matching the DateTime64(9) -> DateTime64(scale) cast that ran afterwards.
            Int128 value = nanos_total / divisor;

            if (value < int64_min || value > int64_max)
            {
                if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    value = value < int64_min ? int64_min : int64_max;
                else
                    /// Throw for both `throw` and `ignore` (the default): keep the historical behavior and never silently corrupt data.
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Timestamp value in column \"{}\" is out of range for DateTime64({}): seconds={}, nanoseconds={}",
                        column_name,
                        scale,
                        seconds,
                        nanoseconds);
            }

            column_data.push_back(DateTime64(static_cast<Int64>(value)));
        }
        else
            column_data.push_back(0);
    }
    return {std::move(internal_column), internal_type, column_name};
}

/// Whether a DateTime/DateTime64 target carries an explicit timezone - schema inference produces one
/// (UTC) for the ORC `TIMESTAMP_INSTANT` ("timestamp with local timezone") kind, but an explicit
/// schema may name any timezone. Used to tell the two ORC timestamp kinds apart when matching union
/// branches (see `orcUnionBranchMatchesType`).
static bool orcTimestampTargetHasExplicitTimeZone(const DataTypePtr & type)
{
    const auto * timezone = dynamic_cast<const TimezoneMixin *>(type.get());
    return timezone && timezone->hasExplicitTimeZone();
}

/// Whether a ClickHouse numeric type is a widening of an ORC integer branch whose values occupy
/// `orc_size` bytes: a strictly wider integer, or a float that represents every value of that width
/// exactly. The ordinary (non-union) ORC column path gets these conversions for free from the final
/// cast in `orcColumnsToCHChunk`; a union branch has to request them as a per-branch hint, because
/// the final cast of a union column is a `Variant` -> `Variant` cast, which only extends the set of
/// alternatives by exact type name and cannot widen an alternative. Equal-width targets are listed
/// explicitly by the caller (they include the writer's own mappings, such as the unsigned and `Enum`
/// types), so only strictly wider integers are accepted here.
static bool orcIntegerBranchWidensTo(const DataTypePtr & type, size_t orc_size)
{
    const WhichDataType which(type);
    if (which.isFloat32())
        return orc_size <= 2;
    if (which.isFloat64())
        return orc_size <= 4;
    return which.isInteger() && type->getSizeOfValueInMemory() > orc_size;
}

/// Whether a ClickHouse type can serve as the per-branch type hint for an ORC union branch of the
/// given ORC type. The correspondence is structural (up to Nullable and LowCardinality wrappers),
/// extended with the explicit-schema conversions the reader supports: the integer targets the
/// ordinary column path accepts through the final cast (the unsigned and Enum types of the
/// matching width - they are what the ORC writer maps to these ORC types - int -> IPv4, and the
/// widenings of `orcIntegerBranchWidensTo`, e.g. `Variant(Int64, String)` over
/// `uniontype<int,string>`) and
/// the special binary readers (binary -> IPv6/Int128/UInt128/Int256/UInt256/Decimal256,
/// char -> big integers and Decimal256). Custom type names matter here: `Bool` is a custom-named
/// `UInt8`, but the writer maps it to BOOLEAN while a plain `UInt8` goes to BYTE, so only BOOLEAN
/// accepts `Bool` - otherwise `Variant(Bool, UInt8)` over `uniontype<boolean,tinyint>` would leave
/// both branches ambiguous. The two ORC timestamp kinds need the same care: both read back as plain
/// `DateTime64(9)`, but `TIMESTAMP` is inferred as `DateTime64(9)` and `TIMESTAMP_INSTANT` as
/// `DateTime64(9, 'UTC')`, so `TIMESTAMP_INSTANT` matches only an explicitly time-zoned target while
/// `TIMESTAMP` stays permissive - otherwise `uniontype<timestamp,timestamp with local timezone>`,
/// inferred as `Variant(DateTime64(9), DateTime64(9, 'UTC'))`, would leave both branches ambiguous,
/// collapse them to identical `DateTime64(9)`, and be rejected by the duplicate-branch check. Any
/// explicit timezone is accepted (not only `UTC`) so that an explicit schema like
/// `Variant(DateTime64(9), DateTime64(9, 'Europe/Berlin'))` is not rejected; the singles-elimination
/// step decides whether the assignment is forced, and the repair cast relabels the branch to the
/// target timezone (value-preserving for `DateTime64`). Variant sorts its nested types, so the
/// positional correspondence between ORC union branches and Variant alternatives is lost; this
/// predicate is used to reconstruct it.
///
/// STRUCT branches follow the same named-tuple rules as the non-union ORC struct path: a target
/// tuple with explicit names matches by field name and may project and reorder the ORC struct's
/// fields (the per-branch repair cast then projects/reorders the read tuple to exactly the target),
/// while an unnamed target tuple is matched positionally with the same arity. `case_insensitive`
/// mirrors `input_format_orc_case_insensitive_column_matching` for that name-based matching. A name
/// that matches several fields only case-insensitively sets `*ambiguous` and does not match, or, if
/// `ambiguous` is null, throws AMBIGUOUS_COLUMN_NAME.
static bool orcUnionBranchMatchesType(
    const ORC::Type * orc_branch_type, const DataTypePtr & target_type, bool case_insensitive, bool * ambiguous)
{
    checkStackSize();

    const DataTypePtr type = removeLowCardinality(removeNullableOrLowCardinalityNullable(target_type));
    const WhichDataType which(type);

    switch (orc_branch_type->getKind())
    {
        case ORC::TypeKind::BOOLEAN:
            /// A boolean holds only 0 and 1, so every integer type is a widening of it.
            return which.isUInt8() || which.isEnum8() || orcIntegerBranchWidensTo(type, 0);
        case ORC::TypeKind::BYTE:
            return which.isInt8() || (which.isUInt8() && !isBool(type)) || which.isEnum8() || orcIntegerBranchWidensTo(type, 1);
        case ORC::TypeKind::SHORT:
            return which.isInt16() || which.isUInt16() || which.isEnum16() || orcIntegerBranchWidensTo(type, 2);
        case ORC::TypeKind::INT:
            return which.isInt32() || which.isUInt32() || which.isIPv4() || orcIntegerBranchWidensTo(type, 4);
        case ORC::TypeKind::LONG:
            return which.isInt64() || which.isUInt64() || orcIntegerBranchWidensTo(type, 8);
        case ORC::TypeKind::FLOAT:
            return which.isFloat32() || which.isFloat64();
        case ORC::TypeKind::DOUBLE:
            return which.isFloat64();
        case ORC::TypeKind::DATE:
            return which.isDate32() || which.isDate();
        case ORC::TypeKind::TIMESTAMP:
            /// Permissive: matches any DateTime/DateTime64 alternative. The repair cast relabels the
            /// branch to the alternative's timezone, which is value-preserving for DateTime64.
            return which.isDateTime64() || which.isDateTime();
        case ORC::TypeKind::TIMESTAMP_INSTANT:
            /// Matches only an explicitly time-zoned target so it stays distinct from a TIMESTAMP
            /// branch in the same union (both read back as DateTime64(9)); see the comment above the
            /// function.
            return (which.isDateTime64() || which.isDateTime()) && orcTimestampTargetHasExplicitTimeZone(type);
        case ORC::TypeKind::DECIMAL:
            return which.isDecimal();
        case ORC::TypeKind::STRING:
        case ORC::TypeKind::VARCHAR:
            return which.isStringOrFixedString();
        case ORC::TypeKind::BINARY:
            return which.isStringOrFixedString() || which.isIPv6() || which.isInt128() || which.isUInt128() || which.isInt256()
                || which.isUInt256() || which.isDecimal256() || which.isInt512() || which.isUInt512() || which.isDecimal512()
                || (which.isUUID() && isIcebergUUIDBinary(*orc_branch_type));
        case ORC::TypeKind::CHAR:
            return which.isStringOrFixedString() || which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256()
                || which.isDecimal256() || which.isInt512() || which.isUInt512() || which.isDecimal512();
        case ORC::TypeKind::LIST:
            return which.isArray() && orc_branch_type->getSubtypeCount() == 1
                && orcUnionBranchMatchesType(
                    orc_branch_type->getSubtype(0), assert_cast<const DataTypeArray &>(*type).getNestedType(), case_insensitive, ambiguous);
        case ORC::TypeKind::MAP:
        {
            if (!which.isMap() || orc_branch_type->getSubtypeCount() != 2)
                return false;
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            return orcUnionBranchMatchesType(orc_branch_type->getSubtype(0), map_type.getKeyType(), case_insensitive, ambiguous)
                && orcUnionBranchMatchesType(orc_branch_type->getSubtype(1), map_type.getValueType(), case_insensitive, ambiguous);
        }
        case ORC::TypeKind::STRUCT:
        {
            if (!which.isTuple())
                return false;
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            const auto & elements = tuple_type.getElements();
            if (tuple_type.hasExplicitNames())
            {
                /// Match by field name, like the non-union ORC struct path: the target tuple may be
                /// a subset of the ORC struct's fields, in any order. Each target field must map to
                /// an ORC field with a recursively matching type; extra ORC fields are projected out
                /// by the repair cast.
                const auto field_positions
                    = matchORCStructFieldsByName(orc_branch_type, tuple_type.getElementNames(), case_insensitive, ambiguous);
                for (size_t i = 0; i < elements.size(); ++i)
                    if (!field_positions[i]
                        || !orcUnionBranchMatchesType(
                            orc_branch_type->getSubtype(*field_positions[i]), elements[i], case_insensitive, ambiguous))
                        return false;
                return true;
            }

            /// Unnamed tuple: positional, same arity (no ORC field is silently dropped).
            if (elements.size() != orc_branch_type->getSubtypeCount())
                return false;
            for (size_t i = 0; i < elements.size(); ++i)
                if (!orcUnionBranchMatchesType(orc_branch_type->getSubtype(i), elements[i], case_insensitive, ambiguous))
                    return false;
            return true;
        }
        case ORC::TypeKind::UNION:
            return which.isVariant();
        case ORC::TypeKind::GEOMETRY:
        case ORC::TypeKind::GEOGRAPHY:
            /// Added in ORC 2.3. We do not read these, so no target type can match such a branch.
            return false;
    }

    return false;
}

/// The natural inference pairing of the string-like ORC kinds, used to tie-break their union-branch
/// matching: `CHAR` branches infer `FixedString` of the same length and `STRING`/`VARCHAR` infer `String`, but
/// all of them can be *read* as either (see orcUnionBranchMatchesType), so e.g.
/// uniontype<char(1),string> with the inferred Variant(FixedString(1), String) leaves both branches
/// with two candidates. Without a hint each branch would materialize per the current stripe's
/// physical encoding (a dictionary-encoded stripe comes back as LowCardinality), making a supported
/// schema fail depending on per-stripe encoding choices; preferring the natural pairing keeps the
/// assignment stable. The target is inspected with the LowCardinality/Nullable wrappers stripped,
/// so a LowCardinality-wrapped alternative (inferred from a dictionary-encoded stripe) pairs the
/// same way. An unmarked BINARY deliberately has no preference: it is the conversion-rich kind (IPv6, big
/// integers, Decimal256), so a preference could steal a String alternative from a STRING branch.
///
/// The numeric kinds are tie-broken the same way, for the same reason: they match their widenings
/// too (see `orcIntegerBranchWidensTo`), so e.g. `uniontype<tinyint,bigint>` with the explicit
/// schema `Variant(Int8, Int64)` leaves the `BYTE` branch with two candidates. Preferring the
/// natural pairing keeps the exact-width alternative with its own branch and lets the wider
/// alternative go to the branch that needs it.
static bool orcUnionBranchPrefersType(const ORC::Type * orc_branch_type, const DataTypePtr & target_type)
{
    const DataTypePtr type = removeLowCardinality(removeNullableOrLowCardinalityNullable(target_type));
    const WhichDataType which(type);

    switch (orc_branch_type->getKind())
    {
        case ORC::TypeKind::BOOLEAN:
            return isBool(type);
        case ORC::TypeKind::BYTE:
            return which.isInt8();
        case ORC::TypeKind::SHORT:
            return which.isInt16();
        case ORC::TypeKind::INT:
            return which.isInt32();
        case ORC::TypeKind::LONG:
            return which.isInt64();
        case ORC::TypeKind::FLOAT:
            return which.isFloat32();
        case ORC::TypeKind::DOUBLE:
            return which.isFloat64();
        case ORC::TypeKind::CHAR:
            return which.isFixedString()
                && assert_cast<const DataTypeFixedString &>(*type).getN() == orc_branch_type->getMaximumLength();
        case ORC::TypeKind::STRING:
        case ORC::TypeKind::VARCHAR:
            return which.isString();
        case ORC::TypeKind::BINARY:
            return which.isUUID() && isIcebergUUIDBinary(*orc_branch_type);
        case ORC::TypeKind::LIST:
            /// An array of the natural pairing of the element, e.g. `Array(Nullable(UUID))` for `array<binary>` with the
            /// attribute `iceberg.binary-type=UUID`, over `Array(IPv6)`.
            return which.isArray() && orc_branch_type->getSubtypeCount() == 1
                && orcUnionBranchPrefersType(
                    orc_branch_type->getSubtype(0), assert_cast<const DataTypeArray &>(*type).getNestedType());
        default:
            return false;
    }
}

static const ORC::Type & getORCTypeByColumnId(const ORC::Type & root, UInt64 id)
{
    const ORC::Type * node = &root;
    while (node->getColumnId() != id)
    {
        UInt64 i = 0;
        while (node->getSubtype(i)->getMaximumColumnId() < id)
            ++i;
        node = node->getSubtype(i);
    }
    return *node;
}

/// Variant sorts its nested types, so the positional correspondence between ORC union branches
/// and the alternatives of an explicit (or inferred) Variant type hint is lost. Reconstruct it
/// structurally: collect the alternatives each branch can be read as (orcUnionBranchMatchesType),
/// then keep only the forced assignments (a branch takes an alternative when it is its only
/// remaining candidate), tie-breaking the string-like branches by their natural inference pairing
/// (orcUnionBranchPrefersType). A branch whose correspondence stays ambiguous is left without a
/// hint (nullptr in the result), so no guess is ever made. Shared between
/// readColumnFromORCColumn (drives the branch conversions) and updateIncludeTypeIds (prunes a
/// hinted STRUCT branch's fields the same way the read path does), so the two stay in sync.
static DataTypes computeOrcUnionBranchHints(const ORC::Type * orc_type, const DataTypePtr & type_hint, bool case_insensitive_matching)
{
    const size_t num_children = orc_type->getSubtypeCount();
    DataTypes branch_hints(num_children);
    const auto * variant_hint = type_hint ? typeid_cast<const DataTypeVariant *>(type_hint.get()) : nullptr;
    if (!variant_hint)
        return branch_hints;

    const auto & alternatives = variant_hint->getVariants();
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> candidates(num_children);
    for (size_t i = 0; i < num_children; ++i)
    {
        bool ambiguous = false;
        for (size_t a = 0; a < alternatives.size(); ++a)
            if (orcUnionBranchMatchesType(orc_type->getSubtype(i), alternatives[a], case_insensitive_matching, &ambiguous))
                candidates[i].push_back(a);
        /// No alternative fits the branch and one of them names an ambiguous field: fail on that name, as a struct read does.
        if (candidates[i].empty() && ambiguous)
            for (const auto & alternative : alternatives)
                orcUnionBranchMatchesType(orc_type->getSubtype(i), alternative, case_insensitive_matching, /*ambiguous=*/nullptr);
    }

    VectorWithMemoryTracking<bool> alternative_taken(alternatives.size(), false);
    const auto preferred_candidates = [&](size_t i)
    {
        VectorWithMemoryTracking<size_t> preferred;
        for (const size_t a : candidates[i])
            if (orcUnionBranchPrefersType(orc_type->getSubtype(i), alternatives[a]))
                preferred.push_back(a);
        return preferred;
    };
    bool changed = true;
    while (changed)
    {
        changed = false;
        for (size_t i = 0; i < num_children; ++i)
        {
            if (branch_hints[i] || candidates[i].size() != 1)
                continue;
            const size_t a = candidates[i].front();
            if (alternative_taken[a])
            {
                /// Another branch already took this alternative; leave this branch without a hint.
                candidates[i].clear();
                continue;
            }
            alternative_taken[a] = true;
            branch_hints[i] = alternatives[a];
            changed = true;
            for (size_t j = 0; j < num_children; ++j)
                if (j != i)
                    std::erase(candidates[j], a);
        }

        if (changed)
            continue;

        /// The forced assignments are exhausted. Tie-break the string-like branches by their
        /// natural inference pairing (see orcUnionBranchPrefersType): a branch takes the single
        /// alternative it prefers among its remaining candidates, unless another unassigned
        /// branch uniquely prefers the same one - a contested preference is still ambiguous and no
        /// guess is ever made. One assignment at a time, then back to the forced-assignment loop
        /// to propagate it.
        for (size_t i = 0; i < num_children && !changed; ++i)
        {
            if (branch_hints[i] || candidates[i].size() < 2)
                continue;
            const auto preferred = preferred_candidates(i);
            if (preferred.size() != 1)
                continue;
            const size_t a = preferred.front();
            bool contested = false;
            for (size_t j = 0; j < num_children && !contested; ++j)
            {
                if (j == i || branch_hints[j])
                    continue;
                const auto preferred_j = preferred_candidates(j);
                contested = preferred_j.size() == 1 && preferred_j.front() == a;
            }
            if (contested)
                continue;
            alternative_taken[a] = true;
            branch_hints[i] = alternatives[a];
            changed = true;
            for (size_t j = 0; j < num_children; ++j)
                if (j != i)
                    std::erase(candidates[j], a);
        }
    }

    return branch_hints;
}

ColumnWithTypeAndName ORCColumnToCHColumn::readVariantFromORCStruct(
    const ORC::ColumnVectorBatch * orc_column,
    const ORC::Type * orc_type,
    const std::string & column_name,
    const DataTypePtr & type_hint) const
{
    const auto metadata_pos = findORCStructFieldByName(orc_type, "metadata", /*ignore_case=*/false);
    const auto value_pos = findORCStructFieldByName(orc_type, "value", /*ignore_case=*/false);
    chassert(metadata_pos && value_pos);

    const auto & struct_column = dynamic_cast<const ORC::StructVectorBatch &>(*orc_column);
    const size_t num_rows = orc_column->numElements;

    auto read_blobs = [&](size_t pos, const char * field)
    {
        /// A dictionary-encoded field is read as LowCardinality.
        ColumnPtr blobs = readColumnFromORCColumn(struct_column.fields[pos], orc_type->getSubtype(pos), field, false)
                              .column->convertToFullColumnIfLowCardinality();
        /// A null field is read as NULL, so an empty blob is malformed: an encoded value starts with a header byte.
        const auto * nullable = typeid_cast<const ColumnNullable *>(blobs.get());
        const IColumn & strings = nullable ? nullable->getNestedColumn() : *blobs;
        for (size_t row = 0; row < num_rows; ++row)
            if ((!nullable || !nullable->isNullAt(row)) && strings.getDataAt(row).empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed ORC variant column '{}': a row has an empty `{}`", column_name, field);
        return blobs;
    };
    const ColumnPtr metadata = read_blobs(*metadata_pos, "metadata");
    const ColumnPtr value = read_blobs(*value_pos, "value");

    auto result = type_hint->createColumn();
    result->reserve(num_rows);
    Parquet::decodeVariantColumn(*metadata, *value, *result, type_hint, column_name, num_rows, Parquet::VariantSettings(format_settings));
    return {std::move(result), type_hint, column_name};
}

ColumnWithTypeAndName ORCColumnToCHColumn::readColumnFromORCColumn(
    const ORC::ColumnVectorBatch * orc_column,
    const ORC::Type * orc_type,
    const std::string & column_name,
    bool inside_nullable,
    DataTypePtr type_hint,
    const String & mapper_path,
    bool union_branch,
    bool only_hinted_fields) const
{
    /// Reading a nested LIST/MAP/STRUCT recurses through this function over the ORC type tree, whose
    /// depth is attacker-controlled, so guard the native stack on the data-read path as well.
    checkStackSize();

    /// Before the Nullable wrapping below: `Dynamic` cannot be inside `Nullable`, and the decoder makes NULLs itself.
    if (isORCVariantRead(*orc_type, type_hint))
        return readVariantFromORCStruct(orc_column, orc_type, column_name, type_hint);

    bool skipped = false;

    /// A struct read as a non-Nullable `Tuple` under the data lake schema gets no null map: its fields are already NULL in
    /// the rows where it is NULL, and the fields it lacks keep their defaults there.
    const bool is_data_lake_tuple
        = orc_type->getKind() == ORC::STRUCT && column_mapper && !mapper_path.empty() && type_hint && isTuple(type_hint);
    if (!inside_nullable && !is_data_lake_tuple
        && (orc_column->hasNulls || (type_hint && isNullableOrLowCardinalityNullable(type_hint))) && !orc_column->isEncoded
        && (orc_type->getKind() != ORC::LIST && orc_type->getKind() != ORC::MAP && orc_type->getKind() != ORC::UNION))
    {
        DataTypePtr nested_type_hint;
        if (type_hint)
            nested_type_hint = removeSimpleAggregateFunction(removeNullable(type_hint));

        auto nested_column
            = readColumnFromORCColumn(orc_column, orc_type, column_name, true, nested_type_hint, mapper_path, union_branch, only_hinted_fields);

        auto nullmap_column = readByteMapFromORCColumn(orc_column);
        auto nullable_type = make_intrusive<DataTypeNullable>(std::move(nested_column.type));
        auto nullable_column = ColumnNullable::create(nested_column.column, nullmap_column);
        return {nullable_column, nullable_type, column_name};
    }

    /// ORC union maps to the ClickHouse Variant type. Handled before the switch below so the switch
    /// stays non-exhaustive (its default handles unsupported types).
    if (orc_type->getKind() == ORC::UNION)
    {
        const auto * orc_union_column = dynamic_cast<const ORC::UnionVectorBatch *>(orc_column);
        if (!orc_union_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ORC column for union type must be a UnionVectorBatch");

        const size_t num_children = orc_type->getSubtypeCount();
        const size_t num_rows = orc_union_column->numElements;

        /// Mirror of the schema-inference guard: a union with more branches than Variant can hold
        /// (ColumnVariant::MAX_NESTED_COLUMNS) is rejected explicitly instead of letting the
        /// DataTypeVariant below throw a confusing BAD_ARGUMENTS. Only reachable with an explicit
        /// structure, since schema inference already rejects oversized unions.
        if (num_children > ColumnVariant::MAX_NESTED_COLUMNS)
            throw Exception(
                ErrorCodes::UNKNOWN_TYPE,
                "ORC union type with {} branches is not supported (Variant supports at most {} nested types), while reading column {}",
                num_children, ColumnVariant::MAX_NESTED_COLUMNS, column_name);

        /// The hints enable the explicit-schema conversions the scalar readers support (e.g.
        /// binary -> IPv6) and keep the branch types aligned with the hinted Variant (e.g.
        /// Array(Nullable(...)) produced by schema inference). See computeOrcUnionBranchHints for
        /// how a branch's forced alternative is reconstructed.
        /// Computed on the file's union, as in updateIncludeTypeIds: a pruned field can change which alternatives a branch matches.
        const auto & file_union = getORCTypeByColumnId(file_schema, orc_type->getColumnId());
        chassert(file_union.getSubtypeCount() == num_children);
        const DataTypes branch_hints = computeOrcUnionBranchHints(&file_union, type_hint, case_insensitive_matching);

        /// Read each ORC union branch into its own column. ORC keeps a separate physical batch per
        /// branch. Variant branches are non-nullable, and an ORC union row can be non-null yet
        /// select a branch whose payload is null - such a row is represented by the Variant NULL
        /// discriminator (see the row loop below). The branch null map is taken directly from the
        /// ORC batch rather than from a Nullable result column: complex (LIST/MAP) and
        /// dictionary-encoded branches never come back as ColumnNullable, yet their payload can
        /// still be null. inside_nullable is set because nulls are handled here rather than by
        /// wrapping the branch value in Nullable.
        DataTypes branch_types;
        Columns branch_columns;
        VectorWithMemoryTracking<ColumnPtr> branch_null_map_columns(num_children); /// keeps the null maps alive
        VectorWithMemoryTracking<std::optional<NullMapView>> branch_null_maps(num_children);
        branch_types.reserve(num_children);
        branch_columns.reserve(num_children);
        for (size_t i = 0; i < num_children; ++i)
        {
            /// A union branch that is itself a union would map to a nested Variant, which Variant
            /// forbids; reject it explicitly (matching the schema-inference path) instead of letting
            /// the DataTypeVariant below throw a confusing BAD_ARGUMENTS. Only reachable with an
            /// explicit structure, since schema inference already rejects nested unions.
            if (orc_type->getSubtype(i)->getKind() == ORC::UNION)
                throw Exception(
                    ErrorCodes::UNKNOWN_TYPE,
                    "ORC union type '{}' has a nested union branch, which is not supported, while reading column {}",
                    orc_type->toString(), column_name);

            auto branch = readColumnFromORCColumn(
                orc_union_column->children[i],
                orc_type->getSubtype(i),
                column_name,
                /*inside_nullable=*/true,
                branch_hints[i],
                /*mapper_path=*/{},
                /*union_branch=*/true,
                only_hinted_fields);

            if (orc_union_column->children[i]->hasNulls)
            {
                branch_null_map_columns[i] = readByteMapFromORCColumn(orc_union_column->children[i]);
                branch_null_maps[i] = assert_cast<const ColumnUInt8 &>(*branch_null_map_columns[i]).getData();
            }

            /// A dictionary-encoded branch read without a hint comes back as
            /// LowCardinality(Nullable(...)); Variant alternatives cannot be nullable, so strip the
            /// inner Nullable (the nulls are tracked by the branch null map above).
            ColumnWithTypeAndName branch_non_nullable{
                removeNullableOrLowCardinalityNullable(branch.column),
                removeNullableOrLowCardinalityNullable(branch.type),
                branch.name};

            /// With a per-branch hint the branch must end up as exactly that alternative, so that
            /// the resulting Variant type equals the hinted one (e.g. a branch of a
            /// non-dictionary-encoded file read for a LowCardinality(String) alternative comes
            /// back as plain String). Compared by name, not equals: Variant identity is name-based
            /// and e.g. equals cannot tell the custom-named Bool from a plain UInt8, which would
            /// skip the Bool -> UInt8 repair cast for a boolean branch hinted as UInt8.
            if (branch_hints[i] && branch_hints[i]->getName() != branch_non_nullable.type->getName())
            {
                /// A value-checking cast (e.g. Int8 -> Enum8) must not inspect the placeholder values ORC leaves at
                /// null-payload positions: those rows become the Variant NULL discriminator below and are never read.
                const RequestedTypeCastSettings cast_settings{
                    .null_as_default = null_as_default,
                    .case_insensitive = case_insensitive_matching,
                    .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
                    .format_settings = &format_settings};
                if (branch_null_maps[i])
                    castColumnToRequestedType(branch_non_nullable, branch_hints[i], *branch_null_maps[i], cast_settings);
                else
                    castColumnToRequestedType(branch_non_nullable, branch_hints[i], cast_settings);
                branch_non_nullable.type = branch_hints[i];
            }

            branch_types.push_back(branch_non_nullable.type);
            branch_columns.push_back(std::move(branch_non_nullable.column));
        }

        /// ORC keeps one physical stream per branch, so branches with identical types cannot be
        /// represented as a Variant (which de-duplicates types); reject them explicitly. The
        /// identity is compared with LowCardinality stripped, so it does not depend on the current
        /// stripe's physical encoding (a dictionary-encoded branch materializes as LowCardinality),
        /// mirroring the schema-inference check in parseORCType.
        UnorderedSetWithMemoryTracking<String> seen_type_names;
        for (const auto & branch_type : branch_types)
            if (!seen_type_names.insert(recursiveRemoveLowCardinality(branch_type)->getName()).second)
                throw Exception(
                    ErrorCodes::UNKNOWN_TYPE,
                    "ORC union type '{}' has branches with identical types, which is not supported, while reading column {}",
                    orc_type->toString(), column_name);

        auto variant_type = make_intrusive<DataTypeVariant>(branch_types);
        const auto & global_variants = assert_cast<const DataTypeVariant &>(*variant_type).getVariants();

        /// Variant stores its branches sorted by type name, so remap ORC tags to global (sorted)
        /// discriminators. The Variant sub-columns are built compactly (each must contain exactly
        /// the values referenced by its discriminator, in appended order), so they are cloned empty
        /// from the ORC branch columns and filled row by row below rather than placed wholesale.
        UnorderedMapWithMemoryTracking<String, ColumnVariant::Discriminator> type_name_to_global;
        for (size_t g = 0; g < global_variants.size(); ++g)
            type_name_to_global[global_variants[g]->getName()] = static_cast<ColumnVariant::Discriminator>(g);

        MutableColumns variant_columns(global_variants.size());
        VectorWithMemoryTracking<ColumnVariant::Discriminator> tag_to_global(num_children);
        for (size_t i = 0; i < num_children; ++i)
        {
            auto global = type_name_to_global.at(branch_types[i]->getName());
            tag_to_global[i] = global;
            variant_columns[global] = branch_columns[i]->cloneEmpty();
        }

        auto local_discriminators = ColumnVariant::ColumnDiscriminators::create();
        auto & discriminators_data = local_discriminators->getData();
        discriminators_data.resize_exact(num_rows);

        auto offsets = ColumnVariant::ColumnOffsets::create();
        auto & offsets_data = offsets->getData();
        offsets_data.resize_exact(num_rows);

        const UInt8 * tags = orc_union_column->tags.data();
        const uint64_t * orc_offsets = orc_union_column->offsets.data();
        const char * not_null = orc_union_column->hasNulls ? orc_union_column->notNull.data() : nullptr;

        for (size_t row = 0; row < num_rows; ++row)
        {
            if (not_null && !not_null[row])
            {
                discriminators_data[row] = ColumnVariant::NULL_DISCRIMINATOR;
                offsets_data[row] = 0;
                continue;
            }

            const size_t tag = tags[row];
            if (tag >= num_children)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Invalid ORC union tag {} for union with {} branches while reading column {}",
                    tag, num_children, column_name);

            const size_t offset = orc_offsets[row];
            /// A malformed file can point past the selected branch's values; reject it rather than
            /// reading out of bounds (the branch column and its null map share this size).
            if (offset >= branch_columns[tag]->size())
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Invalid ORC union offset {} into branch {} of size {} while reading column {}",
                    offset, tag, branch_columns[tag]->size(), column_name);

            /// A non-null union row can still select a branch whose payload is null (ORC keeps the
            /// union-level null count at 0 in that case). Variant branches are non-nullable, so
            /// represent such a row as a Variant NULL rather than the branch's nested default value.
            if (branch_null_maps[tag] && (*branch_null_maps[tag])[offset])
            {
                discriminators_data[row] = ColumnVariant::NULL_DISCRIMINATOR;
                offsets_data[row] = 0;
                continue;
            }

            const auto global = tag_to_global[tag];
            auto & variant_column = *variant_columns[global];
            discriminators_data[row] = global;
            offsets_data[row] = variant_column.size();
            variant_column.insertFrom(*branch_columns[tag], offset);
        }

        auto variant_column = ColumnVariant::create(std::move(local_discriminators), std::move(offsets), std::move(variant_columns));
        return {std::move(variant_column), variant_type, column_name};
    }

    /// In `int` and `binary` columns, `IPv4`, `IPv6` and big integers are raw values that the final cast cannot decode.
    /// The other string kinds hold text, which the final cast parses.
    if (type_hint && (orc_type->getKind() == ORC::INT || orc_type->getKind() == ORC::BINARY))
        type_hint = removeLowCardinalityAndNullable(type_hint);

    switch (orc_type->getKind())
    {
        case ORC::STRING:
        case ORC::BINARY:
        case ORC::VARCHAR:
        {
            /// Without a hint, read the type that `parseORCType` infers: an enclosing struct, map or union branch
            /// can reach this leaf without one even when the requested type has `UUID` here.
            if (isIcebergUUIDBinary(*orc_type) && (!type_hint || isUUID(removeLowCardinalityAndNullable(type_hint))))
                return readUUIDColumnFromIcebergBinaryData(orc_column, column_name);

            if (type_hint)
            {
                switch (type_hint->getTypeId())
                {
                    case TypeIndex::IPv6:
                        return readIPv6ColumnFromBinaryData(orc_column, column_name);
                    /// ORC format outputs big integers as binary column, because there is no fixed binary in ORC.
                    case TypeIndex::Int128:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt128>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt128:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt128>(orc_column, column_name, type_hint);
                    case TypeIndex::Int256:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt256>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt256:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt256>(orc_column, column_name, type_hint);
                    case TypeIndex::Int512:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt512>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt512:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt512>(orc_column, column_name, type_hint);
                    /// ORC doesn't support Decimal256/Decimal512 as separate type. We read and write them as binary data.
                    case TypeIndex::Decimal256:
                        return readColumnWithBigNumberFromBinaryData<ColumnDecimal<Decimal256>>(orc_column, column_name, type_hint);
                    case TypeIndex::Decimal512:
                        return readColumnWithBigNumberFromBinaryData<ColumnDecimal<Decimal512>>(orc_column, column_name, type_hint);
                    default:;
                }
            }

            if (orc_column->isEncoded && dictionary_as_low_cardinality)
            {
                bool nullable = type_hint ? isNullableOrLowCardinalityNullable(type_hint) : true;
                return readColumnWithEncodedStringOrFixedStringData(orc_column, column_name, nullable);
            }
            else
                return readColumnWithStringData(orc_column, column_name);
        }
        case ORC::CHAR:
        {
            if (type_hint)
            {
                switch (type_hint->getTypeId())
                {
                    case TypeIndex::Int128:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt128>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt128:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt128>(orc_column, column_name, type_hint);
                    case TypeIndex::Int256:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt256>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt256:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt256>(orc_column, column_name, type_hint);
                    case TypeIndex::Int512:
                        return readColumnWithBigNumberFromBinaryData<ColumnInt512>(orc_column, column_name, type_hint);
                    case TypeIndex::UInt512:
                        return readColumnWithBigNumberFromBinaryData<ColumnUInt512>(orc_column, column_name, type_hint);
                    case TypeIndex::Decimal512:
                        return readColumnWithBigNumberFromBinaryData<ColumnDecimal<Decimal512>>(orc_column, column_name, type_hint);
                    default:;
                }
            }

            auto nested_hint = type_hint ? removeLowCardinalityAndNullable(type_hint) : nullptr;
            /// Match parseORCType when no branch hint distinguishes CHAR from STRING.
            if (!nested_hint && union_branch)
                nested_hint = make_intrusive<DataTypeFixedString>(orc_type->getMaximumLength());
            const auto * fixed_type = nested_hint ? typeid_cast<const DataTypeFixedString *>(nested_hint.get()) : nullptr;
            if (orc_column->isEncoded && dictionary_as_low_cardinality)
            {
                bool nullable = type_hint ? isNullableOrLowCardinalityNullable(type_hint) : true;
                return readColumnWithEncodedStringOrFixedStringData(orc_column, column_name, nullable, fixed_type);
            }
            if (fixed_type)
                return readColumnWithFixedStringData(orc_column, column_name, fixed_type->getN());
            return readColumnWithStringData(orc_column, column_name);
        }
        case ORC::BOOLEAN:
            return readColumnWithBooleanData(orc_column, column_name);
        case ORC::BYTE:
            return readColumnWithNumericData<Int8>(orc_column, column_name);
        case ORC::SHORT:
            return readColumnWithNumericData<Int16>(orc_column, column_name);
        case ORC::INT:
        {
            /// ORC format doesn't have unsigned integers and we output IPv4 as Int32.
            /// We should allow to read it back from Int32.
            if (type_hint && isIPv4(type_hint))
                return readIPv4ColumnWithInt32Data(orc_column, column_name);
            return readColumnWithNumericData<Int32>(orc_column, column_name);
        }
        case ORC::LONG:
            return readColumnWithNumericData<Int64>(orc_column, column_name);
        case ORC::FLOAT:
            return readColumnWithNumericData<Float32>(orc_column, column_name);
        case ORC::DOUBLE:
            return readColumnWithNumericData<Float64>(orc_column, column_name);
        case ORC::DATE:
            return readColumnWithDateData(orc_column, column_name, type_hint, date_time_overflow_behavior);
        case ORC::TIMESTAMP: [[fallthrough]];
        case ORC::TIMESTAMP_INSTANT:
            return readColumnWithTimestampData(orc_column, column_name, type_hint, date_time_overflow_behavior);
        case ORC::DECIMAL:
        {
            auto interal_type = parseORCType(orc_type, false, false, nullptr, skipped);

            auto precision = orc_type->getPrecision();
            if (precision == 0)
                precision = 38;

            if (precision <= DecimalUtils::max_precision<Decimal32>)
                return readColumnWithDecimalDataCast<Decimal32, ORC::Decimal64VectorBatch>(orc_column, column_name, interal_type);
            if (precision <= DecimalUtils::max_precision<Decimal64>)
                return readColumnWithDecimalDataCast<Decimal64, ORC::Decimal64VectorBatch>(orc_column, column_name, interal_type);
            if (precision <= DecimalUtils::max_precision<Decimal128>)
                return readColumnWithDecimalDataCast<Decimal128, ORC::Decimal128VectorBatch>(orc_column, column_name, interal_type);
            throw Exception(
                ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Decimal precision {} in ORC type {} is out of bound", precision, orc_type->toString());
        }
        case ORC::MAP:
        {
            DataTypePtr key_type_hint;
            DataTypePtr value_type_hint;
            if (type_hint)
            {
                const auto * map_type_hint = typeid_cast<const DataTypeMap *>(type_hint.get());
                if (map_type_hint)
                {
                    key_type_hint = map_type_hint->getKeyType();
                    value_type_hint = map_type_hint->getValueType();
                }
                /// A map read as `Array(Tuple(key, value))`: the final cast converts the map to it, so the key and the
                /// value are read as its elements. A key type that a map cannot have is left to that cast.
                else if (const auto * array_type_hint = typeid_cast<const DataTypeArray *>(type_hint.get()))
                {
                    const auto * entry_type_hint = typeid_cast<const DataTypeTuple *>(array_type_hint->getNestedType().get());
                    if (entry_type_hint && entry_type_hint->getElements().size() == 2)
                    {
                        if (DataTypeMap::isValidKeyType(entry_type_hint->getElement(0)))
                            key_type_hint = entry_type_hint->getElement(0);
                        value_type_hint = entry_type_hint->getElement(1);
                    }
                }
            }

            const auto * orc_map_column = dynamic_cast<const ORC::MapVectorBatch *>(orc_column);
            const auto * orc_key_column = orc_map_column->keys.get();
            const auto * orc_value_column = orc_map_column->elements.get();
            const auto * orc_key_type = orc_type->getSubtype(0);
            const auto * orc_value_type = orc_type->getSubtype(1);

            auto key_column = readColumnFromORCColumn(
                orc_key_column,
                orc_key_type,
                "key",
                false,
                key_type_hint,
                mapper_path.empty() ? String{} : mapper_path + ".key",
                union_branch,
                only_hinted_fields);
            const bool key_type_requested = key_type_hint != nullptr;
            /// A map key cannot be Nullable.
            if (!key_type_hint && !DataTypeMap::isValidKeyType(key_column.type))
                key_type_hint = removeNullableOrLowCardinalityNullable(key_column.type);
            if (key_type_hint && !key_type_hint->equals(*key_column.type))
            {
                /// Cast key column to target type, because it can happen
                /// that parsed type cannot be ClickHouse Map key type.
                const RequestedTypeCastSettings cast_settings{
                    .null_as_default = null_as_default && key_type_requested,
                    .case_insensitive = case_insensitive_matching,
                    .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
                    .format_settings = &format_settings};
                castColumnToRequestedType(key_column, key_type_hint, cast_settings);
            }

            auto value_column = readColumnFromORCColumn(
                orc_value_column,
                orc_value_type,
                "value",
                false,
                value_type_hint,
                mapper_path.empty() ? String{} : mapper_path + ".value",
                union_branch,
                only_hinted_fields);
            if (skipped)
                return {};

            auto offsets_column = readOffsetsFromORCListColumn(orc_map_column);
            auto map_column = ColumnMap::create(key_column.column, value_column.column, offsets_column);
            auto map_type = make_intrusive<DataTypeMap>(key_column.type, value_column.type);
            return {map_column, map_type, column_name};
        }
        case ORC::LIST:
        {
            DataTypePtr nested_type_hint;
            if (type_hint)
            {
                const auto * array_type_hint = typeid_cast<const DataTypeArray *>(type_hint.get());
                if (array_type_hint)
                    nested_type_hint = array_type_hint->getNestedType();
            }

            const auto * orc_list_column = dynamic_cast<const ORC::ListVectorBatch *>(orc_column);
            const auto * orc_nested_column = getNestedORCColumn(orc_list_column);
            const auto * orc_nested_type = orc_type->getSubtype(0);
            auto nested_column = readColumnFromORCColumn(
                orc_nested_column,
                orc_nested_type,
                column_name,
                false,
                nested_type_hint,
                mapper_path.empty() ? String{} : mapper_path + ".element",
                union_branch,
                only_hinted_fields);

            /// A struct read only for its size has no elements, which `createNested` below rejects. Otherwise the elements
            /// are matched after a subcolumn is extracted, as a hint for one can name a path, such as `x.v`.
            const auto * read_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(nested_column.type).get());
            if (type_hint && isNested(type_hint) && read_tuple_type && read_tuple_type->getElements().empty())
                matchTupleElementsByName(nested_column, nested_type_hint);

            auto offsets_column = readOffsetsFromORCListColumn(orc_list_column);
            DataTypePtr array_type;
            ColumnPtr array_data_column = nested_column.column;
            /// If type hint is Nested and the element is a named Tuple, return the Nested type
            /// so that `Nested::flatten` can decompose it into separate arrays.
            /// When the element is Nullable(Tuple(...)), unwrap it and propagate the struct null
            /// map to each element via `unwrapNullableTuple`.
            const auto * tuple_type = type_hint && isNested(type_hint)
                ? typeid_cast<const DataTypeTuple *>(removeNullable(nested_column.type).get())
                : nullptr;
            if (tuple_type)
            {
                auto unwrapped = Nested::unwrapNullableTuple({array_data_column, nested_column.type, column_name});
                array_data_column = unwrapped.column;
                const auto & result_tuple = assert_cast<const DataTypeTuple &>(*unwrapped.type);
                array_type = createNested(result_tuple.getElements(), result_tuple.getElementNames());
            }
            else
            {
                array_type = make_intrusive<DataTypeArray>(nested_column.type);
            }
            auto array_column = ColumnArray::create(array_data_column, offsets_column);
            return {array_column, array_type, column_name};
        }
        case ORC::STRUCT:
        {
            Columns tuple_elements;
            DataTypes tuple_types;
            Strings tuple_names;

            const auto * tuple_type_hint = type_hint ? typeid_cast<const DataTypeTuple *>(type_hint.get()) : nullptr;
            const auto * orc_struct_column = dynamic_cast<const ORC::StructVectorBatch *>(orc_column);

            /// If all fields of the struct have an Iceberg field id, an element of the hint is read only from the field
            /// with its id, and an element that no field has gets its `initial-default` or its type's default here, not in
            /// the cast to the requested type, which would pair it by name with a field of another id.
            std::optional<VectorWithMemoryTracking<Int64>> file_field_ids;
            VectorWithMemoryTracking<bool> element_is_read(tuple_type_hint ? tuple_type_hint->getElements().size() : 0);
            VectorWithMemoryTracking<std::optional<Int64>> element_field_ids;
            if (column_mapper && !mapper_path.empty() && tuple_type_hint && tuple_type_hint->hasExplicitNames()
                && !structs_without_field_ids.contains(orc_type->getColumnId()))
            {
                file_field_ids = getORCFieldIcebergIds(*orc_type);
                if (file_field_ids)
                {
                    element_field_ids.resize(element_is_read.size());
                    const auto & encoding = column_mapper->getStorageColumnEncoding();
                    for (size_t pos = 0; pos < element_field_ids.size(); ++pos)
                    {
                        if (auto it = encoding.find(mapper_path + "." + tuple_type_hint->getNameByPosition(pos + 1)); it != encoding.end())
                            element_field_ids[pos] = it->second;
                    }
                }
            }

            /// An element with an Iceberg field id is read only from the field with its id, so only the others are paired by name.
            VectorWithMemoryTracking<std::optional<size_t>> hint_positions(orc_type->getSubtypeCount());
            if (tuple_type_hint && tuple_type_hint->hasExplicitNames())
            {
                VectorWithMemoryTracking<size_t> named_elements;
                Strings names;
                for (size_t pos = 0; pos < tuple_type_hint->getElements().size(); ++pos)
                {
                    if (file_field_ids && element_field_ids[pos])
                        continue;
                    named_elements.push_back(pos);
                    names.push_back(tuple_type_hint->getNameByPosition(pos + 1));
                }
                const auto field_positions = matchORCStructFieldsByName(orc_type, names, case_insensitive_matching);
                for (size_t j = 0; j < field_positions.size(); ++j)
                    if (field_positions[j])
                        hint_positions[*field_positions[j]] = named_elements[j];
            }
            else if (tuple_type_hint)
            {
                for (size_t i = 0; i < hint_positions.size() && i < tuple_type_hint->getElements().size(); ++i)
                    hint_positions[i] = i;
            }

            for (size_t i = 0; i < orc_type->getSubtypeCount(); ++i)
            {
                /// Read only for the size and the null map of the struct, so its values are not converted.
                if (count_only_fields.contains(orc_type->getSubtype(i)->getColumnId()))
                    continue;

                auto field_name = orc_type->getFieldName(i);

                DataTypePtr nested_type_hint;
                if (tuple_type_hint)
                {
                    /// Under the data lake schema the field is read as the element with its field id, whatever their names
                    /// (a renamed field). An element with another field id is not read from the field even if it has its name.
                    std::optional<size_t> pos;
                    if (file_field_ids)
                    {
                        auto it = std::find(element_field_ids.begin(), element_field_ids.end(), (*file_field_ids)[i]);
                        if (it != element_field_ids.end())
                            pos = static_cast<size_t>(it - element_field_ids.begin());
                    }
                    if (!pos)
                        pos = hint_positions[i];
                    /// A field that is not an element of the data lake schema (a dropped one, selected only for the rows),
                    /// or of the hint of a read of only the hinted fields.
                    if (!pos && (file_field_ids || only_hinted_fields))
                        continue;
                    if (pos)
                    {
                        nested_type_hint = tuple_type_hint->getElement(*pos);
                        if (tuple_type_hint->hasExplicitNames())
                            field_name = tuple_type_hint->getNameByPosition(*pos + 1);
                        element_is_read[*pos] = true;
                    }
                }

                const auto * nested_orc_column = orc_struct_column->fields[i];
                const auto * nested_orc_type = orc_type->getSubtype(i);
                auto element = readColumnFromORCColumn(
                    nested_orc_column,
                    nested_orc_type,
                    field_name,
                    false,
                    nested_type_hint,
                    mapper_path.empty() ? String{} : mapper_path + "." + field_name,
                    union_branch,
                    only_hinted_fields);

                tuple_elements.emplace_back(std::move(element.column));
                tuple_types.emplace_back(std::move(element.type));
                tuple_names.emplace_back(std::move(element.name));
            }

            for (size_t pos = 0; file_field_ids && pos < element_is_read.size(); ++pos)
            {
                if (element_is_read[pos])
                    continue;
                const String element_name = tuple_type_hint->getNameByPosition(pos + 1);
                const String element_path = mapper_path + "." + element_name;
                const auto & element_field_id = element_field_ids[pos];
                if (!element_field_id
                    || std::find(file_field_ids->begin(), file_field_ids->end(), *element_field_id) != file_field_ids->end())
                    continue;
                /// The hint can have only the requested elements of a struct: the default is projected to it.
                /// The element is a field of the struct: a column of the data lake schema with the dot-joined name of the
                /// element is not read as one (see `isColumnOfDataLakeSchema`).
                const auto & element_type = tuple_type_hint->getElement(pos);
                ColumnPtr element;
                if (auto value = column_mapper->getIcebergInitialDefault(
                        element_path, element_path, element_type, ColumnMapper::IcebergPathKind::StructField))
                    element = element_type->createColumnConst(orc_column->numElements, *value)->convertToFullColumnIfConst();
                else
                {
                    auto defaults = element_type->createColumn();
                    element_type->insertManyDefaultsInto(*defaults, orc_column->numElements);
                    element = std::move(defaults);
                }
                tuple_elements.emplace_back(std::move(element));
                tuple_types.emplace_back(element_type);
                tuple_names.emplace_back(element_name);
            }

            ColumnPtr tuple_column;
            if (tuple_elements.empty())
                tuple_column = ColumnTuple::create(orc_column->numElements);
            else
                tuple_column = ColumnTuple::create(std::move(tuple_elements));
            auto tuple_type = make_intrusive<DataTypeTuple>(std::move(tuple_types), std::move(tuple_names));
            return {tuple_column, tuple_type, column_name};
        }
        default:
            throw Exception(
                ErrorCodes::UNKNOWN_TYPE, "Unsupported ORC type {} while reading column {}.", orc_type->toString(), column_name);
    }
}

/// The field of the ORC struct `orc_type` that the element `name` of the struct `path` is read from, as `updateIncludeTypeIds`
/// selects it: by field id if the struct has them, else by name.
static const ORC::Type * findStructElementORCType(
    const String & path,
    const String & name,
    const ORC::Type * orc_type,
    const ColumnMapper * column_mapper,
    bool ignore_case,
    ORCFieldIdsCache & field_ids_cache)
{
    if (!orc_type || orc_type->getKind() != ORC::STRUCT)
        return nullptr;
    if (column_mapper)
    {
        const auto & encoding = column_mapper->getStorageColumnEncoding();
        if (auto it = encoding.find(path + "." + name); it != encoding.end())
            if (auto field_by_id = findORCFieldByIcebergId(*orc_type, it->second, field_ids_cache))
                return *field_by_id;
    }
    if (auto field = findORCStructFieldByName(orc_type, name, ignore_case))
        return orc_type->getSubtype(*field);
    return nullptr;
}

/// The element of the struct `path` that the subcolumn path `subpath` starts with, and the rest. Of a struct with the elements `s`
/// and `s.j`, `s.j` is the element `s.j`. Without the data lake schema, the element is the part before the first dot.
static std::pair<String, String> splitStructElementName(const String & path, const String & subpath, const ColumnMapper * column_mapper)
{
    for (size_t end = subpath.size(); column_mapper && end != String::npos && end != 0; end = subpath.rfind('.', end - 1))
    {
        const String * struct_path = column_mapper->getIcebergStructPath(path + "." + subpath.substr(0, end));
        if (struct_path && *struct_path == path)
            return {subpath.substr(0, end), end == subpath.size() ? String{} : subpath.substr(end + 1)};
    }
    return Nested::splitName(subpath);
}

/// The ORC type that the hint of the subcolumn `subpath` of the column `path` reaches, through struct fields and list
/// elements, and whether the subcolumn is the null map of that struct. nullptr for a size, a name that is not a field,
/// a path that a field with a dot in its name can take, or a path below a map, a union or a primitive.
/// `fields` gets each struct field on the way, with the name of its element in the hint.
static const ORC::Type * findHintedSubcolumnORCType(
    const String & path, const ORC::Type * orc_type, const String & subpath, bool ignore_case, ORCFieldIdsCache & cache,
    bool & null_map, VectorWithMemoryTracking<std::pair<const ORC::Type *, String>> & fields)
{
    if (subpath.empty())
        return orc_type;
    if (orc_type->getKind() == ORC::LIST)
        return findHintedSubcolumnORCType(path + ".element", orc_type->getSubtype(0), subpath, ignore_case, cache, null_map, fields);
    if (orc_type->getKind() != ORC::STRUCT)
        return nullptr;
    /// A field with a dot in its name can be the one that the subpath selects, which the hint can not name. As the selector
    /// does, the first field that matches exactly is taken, and a case-folded name is matched only if no name matches exactly.
    for (bool fold : {false, true})
    {
        bool matched = false;
        for (size_t i = 0; i < orc_type->getSubtypeCount(); ++i)
        {
            const auto & field_name = orc_type->getFieldName(i);
            if ((subpath.size() == field_name.size() || (subpath.size() > field_name.size() && subpath[field_name.size()] == '.'))
                && (fold ? boost::istarts_with(subpath, field_name) : subpath.starts_with(field_name)))
            {
                if (field_name.contains('.'))
                    return nullptr;
                matched = true;
                if (!fold)
                    break;
            }
        }
        if (matched || !ignore_case)
            break;
    }
    auto [name, rest] = splitStructElementName(path, subpath, nullptr);
    if (name == "null")
    {
        null_map = rest.empty();
        return null_map ? orc_type : nullptr;
    }
    const auto * field = findStructElementORCType(path, name, orc_type, nullptr, ignore_case, cache);
    if (!field)
        return nullptr;
    fields.emplace_back(field, name);
    return findHintedSubcolumnORCType(path + "." + name, field, rest, ignore_case, cache, null_map, fields);
}

/// The type of the column `path` (the file's `orc_type`, if it has one) whose requested subcolumns have the given paths below it
/// and types, to read it under the data lake schema: a list is an array of its element, a struct has the requested elements, a
/// whole one with its type. Without the data lake schema (`column_mapper` is nullptr), the elements are matched by name only.
static DataTypePtr makeTypeHintFromSubcolumns(
    const String & path,
    const ORC::Type * orc_type,
    VectorWithMemoryTracking<std::pair<String, DataTypePtr>> subcolumns,
    const ColumnMapper * column_mapper,
    bool ignore_case,
    ORCFieldIdsCache & field_ids_cache)
{
    /// A subcolumn below a list is an array of the subcolumn of its element.
    const String element_path = path + ".element";
    bool is_list = false;
    if (orc_type)
        is_list = orc_type->getKind() == ORC::LIST;
    else if (column_mapper)
        is_list = column_mapper->getStorageColumnEncoding().contains(element_path) && !column_mapper->getIcebergStructPath(element_path);
    if (is_list && std::ranges::all_of(subcolumns, [](const auto & subcolumn) { return isArray(subcolumn.second); }))
    {
        for (auto & [_, type] : subcolumns)
            type = typeid_cast<const DataTypeArray &>(*type).getNestedType();
        return make_intrusive<DataTypeArray>(makeTypeHintFromSubcolumns(
            element_path,
            orc_type ? orc_type->getSubtype(0) : nullptr,
            std::move(subcolumns),
            column_mapper,
            ignore_case,
            field_ids_cache));
    }

    Names names;
    UnorderedMapWithMemoryTracking<String, DataTypePtr> whole_types;
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::pair<String, DataTypePtr>>> nested_subcolumns;
    bool null_map_requested = false;
    for (const auto & [subpath, type] : subcolumns)
    {
        auto [name, rest] = splitStructElementName(path, subpath, column_mapper);
        /// Without the data lake schema, `null` is the null map of the struct, which a Nullable hint makes it always read with.
        if (!column_mapper && name == "null")
        {
            null_map_requested |= rest.empty();
            continue;
        }
        /// Without the data lake schema, a name that is not a field of the struct is left out of the hint.
        if (!column_mapper && !findStructElementORCType(path, name, orc_type, column_mapper, ignore_case, field_ids_cache))
            continue;
        if (!whole_types.contains(name) && !nested_subcolumns.contains(name))
            names.push_back(name);
        if (rest.empty())
            whole_types[name] = type;
        else
            nested_subcolumns[name].emplace_back(rest, type);
    }

    DataTypes types;
    types.reserve(names.size());
    for (const auto & name : names)
    {
        if (auto it = whole_types.find(name); it != whole_types.end())
        {
            types.push_back(it->second);
            continue;
        }
        const auto * element_orc_type = findStructElementORCType(path, name, orc_type, column_mapper, ignore_case, field_ids_cache);
        types.push_back(makeTypeHintFromSubcolumns(
            path + "." + name, element_orc_type, nested_subcolumns.at(name), column_mapper, ignore_case, field_ids_cache));
    }
    DataTypePtr tuple = make_intrusive<DataTypeTuple>(types, names);
    return null_map_requested ? makeNullable(tuple) : tuple;
}

void ORCColumnToCHColumn::orcColumnsToCHChunk(
    Chunk & res,
    NameToColumnPtr & name_to_column_ptr,
    const Names & orc_field_names,
    size_t num_rows,
    BlockMissingValues * block_missing_values)
{
    /// A file field spelled exactly like the request wins over one that only matches case-folded,
    /// so two fields whose names differ only by case are not both answered by the same one. Among
    /// fields that only match folded, the first in file order answers.
    auto find_orc_column = [&](const String & name)
    {
        auto it = name_to_column_ptr.find(name);
        if (it == name_to_column_ptr.end() && case_insensitive_matching)
        {
            for (const auto & field_name : orc_field_names)
                if (boost::iequals(field_name, name))
                    return name_to_column_ptr.find(field_name);
        }
        return it;
    };

    /// A column absent by field id is not read from a field that has its name, only as an element of its parent.
    auto find_requested_orc_column = [&](const String & name)
    { return absent_columns.contains(name) ? name_to_column_ptr.end() : find_orc_column(name); };

    Columns columns_list;
    columns_list.reserve(header.columns());
    using NestedRead = std::pair<BlockPtr, std::shared_ptr<NestedColumnExtractHelper>>;
    UnorderedMapWithMemoryTracking<String, NestedRead> nested_tables;
    /// The requested subcolumns that are read on their own, by requested name.
    UnorderedMapWithMemoryTracking<String, NestedRead> nested_column_reads;
    auto read_nested_table = [&](const ORCColumnWithType & orc_column_with_type,
                                 const String & nested_table_name,
                                 const DataTypePtr & type_hint,
                                 bool only_hinted_fields) -> NestedRead
    {
        ColumnsWithTypeAndName cols = {readColumnFromORCColumn(
            orc_column_with_type.first,
            orc_column_with_type.second,
            nested_table_name,
            false,
            type_hint,
            column_mapper ? nested_table_name : String{},
            /*union_branch=*/false,
            only_hinted_fields)};
        BlockPtr block_ptr = std::make_shared<Block>(cols);
        return {block_ptr, std::make_shared<NestedColumnExtractHelper>(*block_ptr, case_insensitive_matching)};
    };
    for (size_t column_i = 0, columns = header.columns(); column_i < columns; ++column_i)
    {
        const ColumnWithTypeAndName & header_column = header.getByPosition(column_i);

        ColumnWithTypeAndName column;
        auto orc_column_it = find_requested_orc_column(header_column.name);
        if (orc_column_it == name_to_column_ptr.end())
        {
            bool read_from_nested = false;

            /// Check if it's a column from nested table.
            String nested_table_name = Nested::extractTableName(header_column.name);
            auto orc_nested_column_it
                = nested_table_name == header_column.name || isColumnOfDataLakeSchema(header_column.name, column_mapper)
                ? name_to_column_ptr.end()
                : find_orc_column(nested_table_name);
            if (orc_nested_column_it != name_to_column_ptr.end())
            {
                /// Keyed by the file's spelling, so requests that differ only by case share one.
                const String & resolved_nested_table_name = orc_nested_column_it->first;
                if (!nested_tables.contains(resolved_nested_table_name))
                {
                    NamesAndTypesList nested_columns;
                    for (const auto & name_and_type : header.getNamesAndTypesList())
                    {
                        /// A request that is a column of the file itself is not read from the nested table.
                        if (name_and_type.name.starts_with(nested_table_name + ".")
                            && !isColumnOfDataLakeSchema(name_and_type.name, column_mapper)
                            && find_requested_orc_column(name_and_type.name) == name_to_column_ptr.end())
                            nested_columns.push_back(name_and_type);
                    }
                    auto nested_table_type = Nested::collect(nested_columns).front().type;

                    const auto & orc_column_with_type = orc_nested_column_it->second;
                    /// Under the data lake schema the fields of a struct are matched by field id and get their defaults, which
                    /// needs the type of the column itself, not of a requested element of it.
                    const auto orc_kind = orc_column_with_type.second->getKind();
                    VectorWithMemoryTracking<std::pair<String, DataTypePtr>> subcolumns;
                    for (const auto & name_and_type : nested_columns)
                        subcolumns.emplace_back(name_and_type.name.substr(nested_table_name.size() + 1), name_and_type.type);
                    ORCFieldIdsCache field_ids_cache;
                    /// The read type of the file lacks the unselected fields, so the hint is the one the fields were selected with.
                    if (auto it = nested_table_type_hints.find(nested_table_name); column_mapper && it != nested_table_type_hints.end())
                        nested_table_type = it->second;
                    /// Without it, an element of a struct is requested by name: the hint carries its requested type down to the
                    /// field, e.g. for an Iceberg `uuid` field, which is read as `UUID` or as raw bytes depending on the hint.
                    else if (orc_kind == ORC::STRUCT || (column_mapper && orc_kind == ORC::LIST))
                        nested_table_type = makeTypeHintFromSubcolumns(
                            nested_table_name,
                            orc_column_with_type.second,
                            subcolumns,
                            column_mapper,
                            case_insensitive_matching,
                            field_ids_cache);
                    /// One read decodes a field with one type, so a requested subcolumn whose field is also in another requested
                    /// one (or, for a null map, in a whole requested struct) is read on its own, with only its own fields.
                    VectorWithMemoryTracking<size_t> own_reads;
                    bool shared_only_hinted = false;
                    if (!column_mapper && (orc_kind == ORC::STRUCT || orc_kind == ORC::LIST))
                    {
                        VectorWithMemoryTracking<std::pair<const ORC::Type *, bool>> leaves;
                        VectorWithMemoryTracking<VectorWithMemoryTracking<std::pair<const ORC::Type *, String>>> fields(subcolumns.size());
                        for (size_t i = 0; i < subcolumns.size(); ++i)
                        {
                            bool null_map = false;
                            const auto * leaf = findHintedSubcolumnORCType(
                                nested_table_name, orc_column_with_type.second, subcolumns[i].first, case_insensitive_matching,
                                field_ids_cache, null_map, fields[i]);
                            leaves.emplace_back(leaf, null_map);
                        }
                        auto contains = [](const ORC::Type * outer, const ORC::Type * inner)
                        { return outer->getColumnId() <= inner->getColumnId() && inner->getColumnId() <= outer->getMaximumColumnId(); };
                        /// Two spellings of one field are two elements of the merged hint, and the read gives the field to one of them.
                        auto spelled_differently = [&](size_t i, size_t j)
                        {
                            for (const auto & [field, name] : fields[i])
                                for (const auto & [other_field, other_name] : fields[j])
                                    if (field == other_field && name != other_name)
                                        return true;
                            return false;
                        };
                        for (size_t i = 0; i < subcolumns.size(); ++i)
                        {
                            const auto [leaf, null_map] = leaves[i];
                            bool overlaps = false;
                            for (size_t j = 0; leaf && j < leaves.size() && !overlaps; ++j)
                            {
                                const auto [other_leaf, other_null_map] = leaves[j];
                                if (j == i)
                                    continue;
                                overlaps = spelled_differently(i, j)
                                    || (other_leaf && !other_null_map
                                        && (contains(other_leaf, leaf) || (!null_map && contains(leaf, other_leaf))));
                            }
                            if (overlaps)
                                own_reads.push_back(i);
                        }

                        /// The shared read can skip unhinted fields if every subcolumn is hinted and no other spelling reads it.
                        /// The hint of a list names only the fields of its element, not the paths below them.
                        bool other_spelling = false;
                        for (const auto & name_and_type : header.getNamesAndTypesList())
                        {
                            const String table_name = Nested::extractTableName(name_and_type.name);
                            other_spelling |= case_insensitive_matching && table_name != nested_table_name
                                && boost::iequals(table_name, nested_table_name);
                        }
                        shared_only_hinted = !other_spelling;
                        for (size_t i = 0; i < subcolumns.size(); ++i)
                        {
                            const auto [leaf, null_map] = leaves[i];
                            shared_only_hinted &= leaf && (orc_kind == ORC::STRUCT || (!null_map && fields[i].size() == 1));
                        }
                    }
                    nested_tables[resolved_nested_table_name]
                        = read_nested_table(orc_column_with_type, nested_table_name, nested_table_type, shared_only_hinted);
                    for (size_t i : own_reads)
                    {
                        auto type_hint = makeTypeHintFromSubcolumns(
                            nested_table_name,
                            orc_column_with_type.second,
                            {subcolumns[i]},
                            column_mapper,
                            case_insensitive_matching,
                            field_ids_cache);
                        nested_column_reads[nested_table_name + "." + subcolumns[i].first]
                            = read_nested_table(orc_column_with_type, nested_table_name, type_hint, true);
                    }
                }

                /// The requested spelling, not the file's one: the helper matches names
                /// case-insensitively itself, and an exact element name outranks a folded match.
                auto own_read = nested_column_reads.find(header_column.name);
                auto & column_extractor
                    = own_read != nested_column_reads.end() ? own_read->second.second : nested_tables[resolved_nested_table_name].second;
                auto nested_column = column_extractor->extractColumn(header_column.name);
                if (nested_column)
                {
                    column = *nested_column;
                    if (case_insensitive_matching)
                        column.name = header_column.name;
                    read_from_nested = true;
                }
            }

            if (!read_from_nested)
            {
                if (auto it = absent_column_defaults.find(header_column.name); it != absent_column_defaults.end())
                {
                    columns_list.push_back(header_column.type->createColumnConst(num_rows, it->second)->convertToFullColumnIfConst());
                    continue;
                }
                columns_list.push_back(createMissingColumn(
                    header_column, num_rows, allow_missing_columns || absent_columns.contains(header_column.name), column_i,
                    block_missing_values));
                continue;
            }
        }
        else
        {
            const auto & orc_column_with_type = orc_column_it->second;
            /// The other requests can select fields of the column that this one does not name.
            column = readColumnFromORCColumn(
                orc_column_with_type.first,
                orc_column_with_type.second,
                header_column.name,
                false,
                header_column.type,
                column_mapper ? header_column.name : String{},
                /*union_branch=*/false,
                /*only_hinted_fields=*/!column_mapper);
        }

        const RequestedTypeCastSettings cast_settings{
            .null_as_default = null_as_default,
            .case_insensitive = case_insensitive_matching,
            .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
            .format_settings = &format_settings};
        castColumnToRequestedType(column, header_column.type, cast_settings, column_i, block_missing_values);
        columns_list.push_back(std::move(column.column));
    }

    res.setColumns(columns_list, num_rows);
}

void registerInputFormatORC(FormatFactory & factory);
void registerInputFormatORC(FormatFactory & factory)
{
    factory.registerRandomAccessInputFormat(
        "ORC",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings & read_settings,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr,
           FormatFilterInfoPtr format_filter_info)
        {
            const bool has_file_size = isBufferWithFileSize(buf);
            auto * seekable_in = dynamic_cast<SeekableReadBuffer *>(&buf);
            const bool use_prefetch = is_remote_fs && read_settings.remote_fs_settings.prefetch && has_file_size && seekable_in
                && seekable_in->checkIfActuallySeekable() && seekable_in->supportsReadAt() && settings.seekable_read;
            const size_t min_bytes_for_seek = use_prefetch ? read_settings.remote_fs_settings.min_bytes_for_seek : 0;
            return std::make_shared<NativeORCBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), settings, use_prefetch, min_bytes_for_seek, format_filter_info);
        }, /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("ORC");

    factory.setDocumentation("ORC", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Apache ORC](https://orc.apache.org/) is a columnar storage format widely used in the [Hadoop](https://hadoop.apache.org/) ecosystem.

## Data types matching {#data-types-matching-orc}

The table below compares supported ORC data types and their corresponding ClickHouse [data types](/reference/data-types/index) in `INSERT` and `SELECT` queries.

| ORC data type (`INSERT`)              | ClickHouse data type                                                                                              | ORC data type (`SELECT`) |
|---------------------------------------|-------------------------------------------------------------------------------------------------------------------|--------------------------|
| `Boolean`                             | [Bool](/reference/data-types/boolean)                                                              | `Boolean`                |
| `Tinyint`                             | [Int8/UInt8](/reference/data-types/int-uint)/[Enum8](/reference/data-types/enum)    | `Tinyint`                |
| `Smallint`                            | [Int16/UInt16](/reference/data-types/int-uint)/[Enum16](/reference/data-types/enum) | `Smallint`               |
| `Int`                                 | [Int32/UInt32](/reference/data-types/int-uint)                                                     | `Int`                    |
| `Bigint`                              | [Int64/UInt64](/reference/data-types/int-uint)                                                     | `Bigint`                 |
| `Float`                               | [Float32](/reference/data-types/float)                                                             | `Float`                  |
| `Double`                              | [Float64](/reference/data-types/float)                                                             | `Double`                 |
| `Decimal`                             | [Decimal](/reference/data-types/decimal)                                                           | `Decimal`                |
| `Date`                                | [Date32](/reference/data-types/date32)                                                             | `Date`                   |
| `Timestamp`                           | [DateTime64](/reference/data-types/datetime64)                                                     | `Timestamp`              |
| `String`, `Varchar`, `Binary`         | [String](/reference/data-types/string)                                                             | `String`                 |
| `Char`                                | [String](/reference/data-types/string)                                                             | `String`                 |
| `List`                                | [Array](/reference/data-types/array)                                                               | `List`                   |
| `Struct`                              | [Tuple](/reference/data-types/tuple)                                                               | `Struct`                 |
| `Map`                                 | [Map](/reference/data-types/map)                                                                   | `Map`                    |
| `Int`                                 | [IPv4](/reference/data-types/int-uint)                                                             | `Int`                    |
| `Binary`                              | [IPv6](/reference/data-types/ipv6)                                                                 | `Binary`                 |
| `Binary`                              | [Int128/UInt128/Int256/UInt256/Int512/UInt512](/reference/data-types/int-uint)                     | `Binary`                 |
| `Binary`                              | [Decimal256/Decimal512](/reference/data-types/decimal)                                             | `Binary`                 |
| `Union`                               | [Variant](/reference/data-types/variant)                                                           | `Union`                  |

- Other types are not supported.
- ORC `Char(n)` counts characters, while ClickHouse [FixedString](/reference/data-types/fixedstring) counts bytes. For compatibility, schema inference keeps `FixedString(n)` anywhere inside a union branch, including nested fields, to distinguish `Char(n)` from `String`. Values longer than `n` bytes cannot be read into that type.
- An ORC `Union` column is read as a [Variant](/reference/data-types/variant) over the union's branch types, and a `Variant` column is written as an ORC `Union` over its branch types. Note that `Variant` sorts its branch types, so the branch order may differ from the ORC file. Unions with duplicate branch types (e.g. `uniontype<int,int>`) are not supported.
- An ORC `Struct` of two `Binary` fields named `metadata` and `value`, which is how Iceberg v3 stores a `variant`, is read into a [Dynamic](/reference/data-types/dynamic) or [JSON](/reference/data-types/newjson) column with the [variant binary encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md), the same way as a variant column of the `Parquet` format.
- An ORC `Binary` column with the attribute `iceberg.binary-type=UUID` (how Apache Iceberg writes `uuid`) is read as [UUID](/reference/data-types/uuid) from 16 big-endian bytes. `UUID` is not supported for output.
- Arrays can be nested and can have a value of the `Nullable` type as an argument. `Tuple` and `Map` types also can be nested.
- The data types of ClickHouse table columns do not have to match the corresponding ORC data fields. When inserting data, ClickHouse interprets data types according to the table above and then [casts](/reference/functions/regular-functions/type-conversion-functions#CAST) the data to the data type set for the ClickHouse table column.
- `DateTime64` values between `1969-12-31 23:59:59.001` and `1969-12-31 23:59:59.999999999` (UTC) are written as `1970-01-01 00:00:00`. This is a gap in the [ORC specification](https://orc.apache.org/specification/ORCv1/#timestamp-columns), which stores the seconds and the nanoseconds of a timestamp, with the nanoseconds not negative. The reference implementations add one second to a negative timestamp with more than 999999 nanoseconds, and the readers subtract it, but a timestamp between -1 and 0 seconds would then be stored as 0 seconds and read back after the epoch. The implementations write such a timestamp differently: the Java and C++ writers of Apache ORC write it so that it is read back one second later, and the Arrow ORC adapter (PyArrow) writes negative nanoseconds, which the specification does not allow and the Java reader rejects. ClickHouse writes the epoch instead, which all readers read back the same way.
- When the writer and the reader time zones of a timestamp differ, the Java reader of Apache ORC and ClickHouse subtract that second before converting between the time zones, as the writers add it, while the C++ reader of Apache ORC (also used by PyArrow) subtracts it after the conversion. The C++ reader can then read timestamps before 1970 that are within the time zone offset of the epoch one second off, for the files of any writer.

## Example usage {#example-usage}

### Inserting data {#inserting-data}

Using an ORC file with the following data, named as `football.orc`:

```text
    ┌───────date─┬─season─┬─home_team─────────────┬─away_team───────────┬─home_team_goals─┬─away_team_goals─┐
 1. │ 2022-04-30 │   2021 │ Sutton United         │ Bradford City       │               1 │               4 │
 2. │ 2022-04-30 │   2021 │ Swindon Town          │ Barrow              │               2 │               1 │
 3. │ 2022-04-30 │   2021 │ Tranmere Rovers       │ Oldham Athletic     │               2 │               0 │
 4. │ 2022-05-02 │   2021 │ Port Vale             │ Newport County      │               1 │               2 │
 5. │ 2022-05-02 │   2021 │ Salford City          │ Mansfield Town      │               2 │               2 │
 6. │ 2022-05-07 │   2021 │ Barrow                │ Northampton Town    │               1 │               3 │
 7. │ 2022-05-07 │   2021 │ Bradford City         │ Carlisle United     │               2 │               0 │
 8. │ 2022-05-07 │   2021 │ Bristol Rovers        │ Scunthorpe United   │               7 │               0 │
 9. │ 2022-05-07 │   2021 │ Exeter City           │ Port Vale           │               0 │               1 │
10. │ 2022-05-07 │   2021 │ Harrogate Town A.F.C. │ Sutton United       │               0 │               2 │
11. │ 2022-05-07 │   2021 │ Hartlepool United     │ Colchester United   │               0 │               2 │
12. │ 2022-05-07 │   2021 │ Leyton Orient         │ Tranmere Rovers     │               0 │               1 │
13. │ 2022-05-07 │   2021 │ Mansfield Town        │ Forest Green Rovers │               2 │               2 │
14. │ 2022-05-07 │   2021 │ Newport County        │ Rochdale            │               0 │               2 │
15. │ 2022-05-07 │   2021 │ Oldham Athletic       │ Crawley Town        │               3 │               3 │
16. │ 2022-05-07 │   2021 │ Stevenage Borough     │ Salford City        │               4 │               2 │
17. │ 2022-05-07 │   2021 │ Walsall               │ Swindon Town        │               0 │               3 │
    └────────────┴────────┴───────────────────────┴─────────────────────┴─────────────────┴─────────────────┘
```

Insert the data:

```sql
INSERT INTO football FROM INFILE 'football.orc' FORMAT ORC;
```

### Reading data {#reading-data}

Read data using the `ORC` format:

```sql
SELECT *
FROM football
INTO OUTFILE 'football.orc'
FORMAT ORC
```

<Tip>
ORC is a binary format that does not display in a human-readable form on the terminal. Use the `INTO OUTFILE` to output ORC files.
</Tip>

## Format settings {#format-settings}

| Setting                                                                                                                                                                                                      | Description                                                                            | Default |
|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------|---------|
| [`output_format_orc_string_as_string`](/reference/settings/formats/output-format#output_format_orc_string_as_string)                                                                                 | Use ORC String type instead of Binary for String columns.                              | `true`  |
| [`output_format_orc_compression_method`](/reference/settings/formats/output-format#output_format_orc_compression_method)                                                                             | Compression method used in output ORC format. Default value                            | `zstd`  |
| [`input_format_orc_case_insensitive_column_matching`](/reference/settings/formats/input-format#input_format_orc_case_insensitive_column_matching)                                                   | Ignore case when matching ORC columns with ClickHouse columns.                         | `false` |
| [`input_format_orc_allow_missing_columns`](/reference/settings/formats/input-format#input_format_orc_allow_missing_columns)                                                                         | Allow missing columns while reading ORC data.                                          | `true`  |
| [`input_format_orc_skip_columns_with_unsupported_types_in_schema_inference`](/reference/settings/formats/input-format#input_format_orc_skip_columns_with_unsupported_types_in_schema_inference)     | Allow skipping columns with unsupported types while schema inference for ORC format.   | `false` |

To exchange data with Hadoop, you can use [HDFS table engine](/reference/engines/table-engines/integrations/hdfs).
)DOCS_MD"});
}

void registerORCSchemaReader(FormatFactory & factory);
void registerORCSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "ORC",
        [](ReadBuffer & buf, const FormatSettings & settings)
        {
            return std::make_shared<NativeORCSchemaReader>(buf, settings);
        }
        );

    factory.registerAdditionalInfoForSchemaCacheGetter("ORC", [](const FormatSettings & settings)
    {
        return fmt::format(
            "schema_inference_make_columns_nullable={};schema_inference_allow_nullable_tuple_type={};"
            "dictionary_as_low_cardinality={};skip_columns_with_unsupported_types={};max_parser_depth={}",
            settings.schema_inference_make_columns_nullable,
            settings.schema_inference_allow_nullable_tuple_type,
            settings.orc.dictionary_as_low_cardinality,
            settings.orc.skip_columns_with_unsupported_types_in_schema_inference,
            settings.max_parser_depth);
    });
}

}

#else

namespace DB
{
    class FormatFactory;

    void registerInputFormatORC(FormatFactory &);
    void registerORCSchemaReader(FormatFactory &);

    void registerInputFormatORC(FormatFactory &)
    {
    }

    void registerORCSchemaReader(FormatFactory &)
    {
    }
}

#endif
