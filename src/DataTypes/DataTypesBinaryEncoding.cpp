#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesCache.h>
#include <Columns/ColumnDynamic.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Parsers/NullsAction.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Common/DateLUT.h>
#include <Common/FieldBinaryEncoding.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
extern const SettingsUInt64 input_format_binary_max_type_complexity;
}

static DataTypePtr decodeDataTypeImpl(ReadBuffer & buf, size_t & complexity, size_t max_complexity, bool stored_definition);

namespace
{
/// Max array size that is allowed for any nested elements during data type decoding.
/// It prevents from allocating too large arrays if the data is corrupted.
constexpr size_t MAX_ARRAY_SIZE = 1000000;

/// MAX_ARRAY_SIZE prevents wide types (single Tuple with 10M elements) before allocation. The max_complexity
/// argument threaded into decodeDataTypeImpl prevents large width × depth (e.g. Tuple(Tuple(...) x 999999) x 10000)
/// that does not trigger stack overflow or the MAX_ARRAY_SIZE check. max_complexity == 0 means unlimited.

/// In future we can introduce more arguments in the JSON data type definition.
/// To support such changes, use versioning in the serialization of JSON type.
/// Version 1 adds a flags byte after each typed path name. It is written only for types with SHARED paths.
const UInt8 TYPE_JSON_SERIALIZATION_VERSION = 0;
const UInt8 TYPE_JSON_SERIALIZATION_VERSION_WITH_TYPED_PATH_FLAGS = 1;
/// Flags of a typed path in version 1. Other bits are reserved.
const UInt8 TYPED_PATH_FLAG_SHARED = 0x1;

/// The reader has the same `session_timezone`, so it gives the default time zone of the writer to a type without a time zone.
bool needsImplicitTimeZone(const TimezoneMixin & type, UInt64 version)
{
    return version >= 1 && !type.hasExplicitTimeZone() && getDateLUTTimeZone(type.getTimeZone()) != getDateLUTTimeZone(DateLUT::instance());
}

/// The time zone of the server has an empty name, because the server of the reader can have another one, and so its tables.
void encodeImplicitTimeZone(const TimezoneMixin & type, WriteBuffer & buf)
{
    const String & time_zone = getDateLUTTimeZone(type.getTimeZone());
    const bool is_server_time_zone = time_zone == getDateLUTTimeZone(DateLUT::serverTimezoneInstance());
    writeStringBinary(is_server_time_zone ? String{} : time_zone, buf);
}

TimezoneMixin decodeImplicitTimeZone(ReadBuffer & buf)
{
    String time_zone;
    readStringBinaryGrowing(time_zone, buf);
    return TimezoneMixin(time_zone.empty() ? DateLUT::serverTimezoneInstance() : DateLUT::instance(time_zone));
}

BinaryTypeIndex getBinaryTypeIndex(const DataTypePtr & type, UInt64 version)
{
    /// By default custom types don't have their own BinaryTypeIndex.
    if (type->hasCustomName())
    {
        /// Some widely used custom types have separate BinaryTypeIndex for better serialization.
        /// Right now it's Bool, SimpleAggregateFunction and Nested types.
        /// TODO: Consider adding BinaryTypeIndex for more custom types.

        if (isBool(type))
            return BinaryTypeIndex::Bool;

        if (typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type->getCustomName()))
            return BinaryTypeIndex::SimpleAggregateFunction;

        if (isNested(type))
            return BinaryTypeIndex::Nested;

        return BinaryTypeIndex::Custom;
    }

    switch (type->getTypeId())
    {
        case TypeIndex::Nothing:
            return BinaryTypeIndex::Nothing;
        case TypeIndex::UInt8:
            return BinaryTypeIndex::UInt8;
        case TypeIndex::UInt16:
            return BinaryTypeIndex::UInt16;
        case TypeIndex::UInt32:
            return BinaryTypeIndex::UInt32;
        case TypeIndex::UInt64:
            return BinaryTypeIndex::UInt64;
        case TypeIndex::UInt128:
            return BinaryTypeIndex::UInt128;
        case TypeIndex::UInt256:
            return BinaryTypeIndex::UInt256;
        case TypeIndex::UInt512:
            return BinaryTypeIndex::UInt512;
        case TypeIndex::Int8:
            return BinaryTypeIndex::Int8;
        case TypeIndex::Int16:
            return BinaryTypeIndex::Int16;
        case TypeIndex::Int32:
            return BinaryTypeIndex::Int32;
        case TypeIndex::Int64:
            return BinaryTypeIndex::Int64;
        case TypeIndex::Int128:
            return BinaryTypeIndex::Int128;
        case TypeIndex::Int256:
            return BinaryTypeIndex::Int256;
        case TypeIndex::Int512:
            return BinaryTypeIndex::Int512;
        case TypeIndex::BFloat16:
            return BinaryTypeIndex::BFloat16;
        case TypeIndex::Float32:
            return BinaryTypeIndex::Float32;
        case TypeIndex::Float64:
            return BinaryTypeIndex::Float64;
        case TypeIndex::Date:
            return BinaryTypeIndex::Date;
        case TypeIndex::Date32:
            return BinaryTypeIndex::Date32;
        case TypeIndex::DateTime:
        {
            const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*type);
            if (datetime_type.hasExplicitTimeZone())
                return BinaryTypeIndex::DateTimeWithTimezone;
            if (needsImplicitTimeZone(datetime_type, version))
                return BinaryTypeIndex::DateTimeWithImplicitTimezone;
            return BinaryTypeIndex::DateTimeUTC;
        }
        case TypeIndex::DateTime64:
        {
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*type);
            if (datetime64_type.hasExplicitTimeZone())
                return BinaryTypeIndex::DateTime64WithTimezone;
            if (needsImplicitTimeZone(datetime64_type, version))
                return BinaryTypeIndex::DateTime64WithImplicitTimezone;
            return BinaryTypeIndex::DateTime64UTC;
        }
        case TypeIndex::Time:
            return BinaryTypeIndex::Time;
        case TypeIndex::Time64:
            return BinaryTypeIndex::Time64;
        case TypeIndex::String:
            return BinaryTypeIndex::String;
        case TypeIndex::FixedString:
            return BinaryTypeIndex::FixedString;
        case TypeIndex::Enum8:
            return BinaryTypeIndex::Enum8;
        case TypeIndex::Enum16:
            return BinaryTypeIndex::Enum16;
        case TypeIndex::Decimal32:
            return BinaryTypeIndex::Decimal32;
        case TypeIndex::Decimal64:
            return BinaryTypeIndex::Decimal64;
        case TypeIndex::Decimal128:
            return BinaryTypeIndex::Decimal128;
        case TypeIndex::Decimal256:
            return BinaryTypeIndex::Decimal256;
        case TypeIndex::Decimal512:
            return BinaryTypeIndex::Decimal512;
        case TypeIndex::UUID:
            return BinaryTypeIndex::UUID;
        case TypeIndex::Array:
            return BinaryTypeIndex::Array;
        case TypeIndex::Tuple:
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            if (tuple_type.hasExplicitNames())
                return BinaryTypeIndex::NamedTuple;
            return BinaryTypeIndex::UnnamedTuple;
        }
        case TypeIndex::QBit:
        {
            /// Keep non-strided QBit on the original index so its encoding stays byte-identical (backward/forward compatible).
            const auto & qbit_type = assert_cast<const DataTypeQBit &>(*type);
            return qbit_type.getStride() == qbit_type.getDimension() ? BinaryTypeIndex::QBit : BinaryTypeIndex::QBitWithStride;
        }
        case TypeIndex::Set:
            return BinaryTypeIndex::Set;
        case TypeIndex::Interval:
            return BinaryTypeIndex::Interval;
        case TypeIndex::Nullable:
            return BinaryTypeIndex::Nullable;
        case TypeIndex::Function:
            return BinaryTypeIndex::Function;
        case TypeIndex::AggregateFunction:
            return BinaryTypeIndex::AggregateFunction;
        case TypeIndex::LowCardinality:
            return BinaryTypeIndex::LowCardinality;
        case TypeIndex::Map:
            return BinaryTypeIndex::Map;
        case TypeIndex::IPv4:
            return BinaryTypeIndex::IPv4;
        case TypeIndex::IPv6:
            return BinaryTypeIndex::IPv6;
        case TypeIndex::Variant:
            return BinaryTypeIndex::Variant;
        case TypeIndex::Dynamic:
            return BinaryTypeIndex::Dynamic;
        /// JSONPaths is used only during schema inference and cannot be used anywhere else.
        case TypeIndex::JSONPaths:
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Binary encoding of type JSONPaths is not supported");
        case TypeIndex::Object:
        {
            const auto & object_type = assert_cast<const DataTypeObject &>(*type);
            switch (object_type.getSchemaFormat())
            {
                case DataTypeObject::SchemaFormat::JSON:
                    return BinaryTypeIndex::JSON;
            }
        }
    }

    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Type {} is not supported for binary encoding", type->getName());
}

template <typename T>
void encodeEnumValues(const DataTypePtr & type, WriteBuffer & buf)
{
    const auto & enum_type = assert_cast<const DataTypeEnum<T> &>(*type);
    const auto & values = enum_type.getValues();
    writeVarUInt(values.size(), buf);
    for (const auto & [name, value] : values)
    {
        writeStringBinary(name, buf);
        writeBinaryLittleEndian(value, buf);
    }
}

template <typename T>
DataTypePtr decodeEnum(ReadBuffer & buf)
{
    typename DataTypeEnum<T>::Values values;
    size_t size = 0;
    readVarUInt(size, buf);
    if (size > MAX_ARRAY_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many enum elements during Enum type decoding: {}. Maximum: {}", size, MAX_ARRAY_SIZE);

    for (size_t i = 0; i != size; ++i)
    {
        String name;
        readStringBinaryGrowing(name, buf);
        T value;
        readBinaryLittleEndian(value, buf);
        values.emplace_back(name, value);
    }

    return make_intrusive<DataTypeEnum<T>>(values);
}

template <typename T>
void encodeDecimal(const DataTypePtr & type, WriteBuffer & buf)
{
    const auto & decimal_type = assert_cast<const DataTypeDecimal<T> &>(*type);
    /// Both precision and scale should be less than 76, so we can decode it in 1 byte.
    writeBinary(UInt8(decimal_type.getPrecision()), buf);
    writeBinary(UInt8(decimal_type.getScale()), buf);
}

template <typename T>
DataTypePtr decodeDecimal(ReadBuffer & buf)
{
    UInt8 precision = 0;
    readBinary(precision, buf);
    UInt8 scale = 0;
    readBinary(scale, buf);
    return make_intrusive<DataTypeDecimal<T>>(precision, scale);
}


template <bool encode_for_hash_calculation>
void encodeDataTypeImpl(const DataTypePtr & type, WriteBuffer & buf, UInt64 version);

template <bool encode_for_hash_calculation>
void encodeAggregateFunction(
    const String & function_name, const Array & parameters, const DataTypes & arguments_types, WriteBuffer & buf, UInt64 version)
{
    writeStringBinary(function_name, buf);
    writeVarUInt(parameters.size(), buf);
    for (const auto & param : parameters)
        encodeField(param, buf);
    writeVarUInt(arguments_types.size(), buf);
    for (const auto & argument_type : arguments_types)
        encodeDataTypeImpl<encode_for_hash_calculation>(argument_type, buf, version);
}

std::tuple<AggregateFunctionPtr, Array, DataTypes> decodeAggregateFunction(ReadBuffer & buf, size_t & complexity, size_t max_complexity, bool stored_definition)
{
    String function_name;
    readStringBinaryGrowing(function_name, buf);
    size_t num_parameters = 0;
    readVarUInt(num_parameters, buf);
    if (num_parameters > MAX_ARRAY_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many parameters during AggregateFunction type decoding: {}. Maximum: {}", num_parameters, MAX_ARRAY_SIZE);

    Array parameters;
    parameters.reserve(num_parameters);
    for (size_t i = 0; i != num_parameters; ++i)
        parameters.push_back(decodeField(buf, complexity, max_complexity));
    size_t num_arguments = 0;
    readVarUInt(num_arguments, buf);
    if (num_arguments > MAX_ARRAY_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many function arguments during AggregateFunction type decoding: {}. Maximum: {}", num_arguments, MAX_ARRAY_SIZE);

    DataTypes arguments_types;
    arguments_types.reserve(num_arguments);
    for (size_t i = 0; i != num_arguments; ++i)
        arguments_types.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
    AggregateFunctionProperties properties;
    auto action = NullsAction::EMPTY;
    auto function = AggregateFunctionFactory::instance().get(function_name, action, arguments_types, parameters, properties);
    return {function, parameters, arguments_types};
}

template <bool encode_for_hash_calculation>
void encodeDataTypeImpl(const DataTypePtr & type, WriteBuffer & buf, UInt64 version)
{
    /// First, write the BinaryTypeIndex byte.
    auto binary_type_index = getBinaryTypeIndex(type, version);
    buf.write(UInt8(binary_type_index));
    /// Then, write additional information depending on the data type.
    switch (binary_type_index)
    {
        case BinaryTypeIndex::DateTimeWithTimezone:
        {
            const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*type);
            writeStringBinary(getDateLUTTimeZone(datetime_type.getTimeZone()), buf);
            break;
        }
        case BinaryTypeIndex::DateTime64UTC:
        {
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*type);
            /// Maximum scale for DateTime64 is 9, so we can write it as 1 byte.
            buf.write(UInt8(datetime64_type.getScale()));
            break;
        }
        case BinaryTypeIndex::DateTime64WithTimezone:
        {
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*type);
            buf.write(UInt8(datetime64_type.getScale()));
            writeStringBinary(getDateLUTTimeZone(datetime64_type.getTimeZone()), buf);
            break;
        }
        case BinaryTypeIndex::DateTimeWithImplicitTimezone:
        {
            encodeImplicitTimeZone(assert_cast<const DataTypeDateTime &>(*type), buf);
            break;
        }
        case BinaryTypeIndex::DateTime64WithImplicitTimezone:
        {
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*type);
            buf.write(UInt8(datetime64_type.getScale()));
            encodeImplicitTimeZone(datetime64_type, buf);
            break;
        }
        case BinaryTypeIndex::Time64:
        {
            const auto & time64_type = assert_cast<const DataTypeTime64 &>(*type);
            /// Maximum scale for Time64 is 9, so we can write it as 1 byte.
            buf.write(UInt8(time64_type.getScale()));
            break;
        }
        case BinaryTypeIndex::FixedString:
        {
            const auto & fixed_string_type = assert_cast<const DataTypeFixedString &>(*type);
            writeVarUInt(fixed_string_type.getN(), buf);
            break;
        }
        case BinaryTypeIndex::Enum8:
        {
            encodeEnumValues<Int8>(type, buf);
            break;
        }
        case BinaryTypeIndex::Enum16:
        {
            encodeEnumValues<Int16>(type, buf);
            break;
        }
        case BinaryTypeIndex::Decimal32:
        {
            encodeDecimal<Decimal32>(type, buf);
            break;
        }
        case BinaryTypeIndex::Decimal64:
        {
            encodeDecimal<Decimal64>(type, buf);
            break;
        }
        case BinaryTypeIndex::Decimal128:
        {
            encodeDecimal<Decimal128>(type, buf);
            break;
        }
        case BinaryTypeIndex::Decimal256:
        {
            encodeDecimal<Decimal256>(type, buf);
            break;
        }
        case BinaryTypeIndex::Decimal512:
        {
            encodeDecimal<Decimal512>(type, buf);
            break;
        }
        case BinaryTypeIndex::Array:
        {
            const auto & array_type = assert_cast<const DataTypeArray &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(array_type.getNestedType(), buf, version);
            break;
        }
        case BinaryTypeIndex::NamedTuple:
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            const auto & types = tuple_type.getElements();
            const auto & names = tuple_type.getElementNames();
            writeVarUInt(types.size(), buf);
            for (size_t i = 0; i != types.size(); ++i)
            {
                writeStringBinary(names[i], buf);
                encodeDataTypeImpl<encode_for_hash_calculation>(types[i], buf, version);
            }
            break;
        }
        case BinaryTypeIndex::UnnamedTuple:
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            const auto & element_types = tuple_type.getElements();
            writeVarUInt(element_types.size(), buf);
            for (const auto & element_type : element_types)
                encodeDataTypeImpl<encode_for_hash_calculation>(element_type, buf, version);
            break;
        }
        case BinaryTypeIndex::QBit:
        {
            const auto & qbit_type = assert_cast<const DataTypeQBit &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(qbit_type.getElementType(), buf, version);
            writeVarUInt(qbit_type.getDimension(), buf);
            break;
        }
        case BinaryTypeIndex::QBitWithStride:
        {
            const auto & qbit_type = assert_cast<const DataTypeQBit &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(qbit_type.getElementType(), buf, version);
            writeVarUInt(qbit_type.getDimension(), buf);
            writeVarUInt(qbit_type.getStride(), buf);
            break;
        }
        case BinaryTypeIndex::Interval:
        {
            const auto & interval_type = assert_cast<const DataTypeInterval &>(*type);
            writeBinary(interval_type.getKind().toBinary(), buf);
            break;
        }
        case BinaryTypeIndex::Nullable:
        {
            const auto & nullable_type = assert_cast<const DataTypeNullable &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(nullable_type.getNestedType(), buf, version);
            break;
        }
        case BinaryTypeIndex::Function:
        {
            const auto & function_type = assert_cast<const DataTypeFunction &>(*type);
            const auto & arguments_types = function_type.getArgumentTypes();
            const auto & return_type = function_type.getReturnType();
            writeVarUInt(arguments_types.size(), buf);
            for (const auto & argument_type : arguments_types)
                encodeDataTypeImpl<encode_for_hash_calculation>(argument_type, buf, version);
            encodeDataTypeImpl<encode_for_hash_calculation>(return_type, buf, version);
            break;
        }
        case BinaryTypeIndex::LowCardinality:
        {
            const auto & low_cardinality_type = assert_cast<const DataTypeLowCardinality &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(low_cardinality_type.getDictionaryType(), buf, version);
            break;
        }
        case BinaryTypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            encodeDataTypeImpl<encode_for_hash_calculation>(map_type.getKeyType(), buf, version);
            encodeDataTypeImpl<encode_for_hash_calculation>(map_type.getValueType(), buf, version);
            break;
        }
        case BinaryTypeIndex::Variant:
        {
            const auto & variant_type = assert_cast<const DataTypeVariant &>(*type);
            const auto & variants = variant_type.getVariants();
            writeVarUInt(variants.size(), buf);
            for (const auto & variant : variants)
                encodeDataTypeImpl<encode_for_hash_calculation>(variant, buf, version);
            break;
        }
        case BinaryTypeIndex::Dynamic:
        {
            /// Skip serialization of max_types parameter for hash calculation.
            if constexpr (encode_for_hash_calculation)
                break;

            const auto & dynamic_type = assert_cast<const DataTypeDynamic &>(*type);
            /// Maximum number of dynamic types is 254, we can write it as 1 byte.
            writeBinary(UInt8(dynamic_type.getMaxDynamicTypes()), buf);
            break;
        }
        case BinaryTypeIndex::AggregateFunction:
        {
            const auto & aggregate_function_type = assert_cast<const DataTypeAggregateFunction &>(*type);
            writeVarUInt(aggregate_function_type.getVersion(), buf);
            encodeAggregateFunction<encode_for_hash_calculation>(aggregate_function_type.getFunctionName(), aggregate_function_type.getParameters(), aggregate_function_type.getArgumentsDataTypes(), buf, version);
            break;
        }
        case BinaryTypeIndex::SimpleAggregateFunction:
        {
            const auto & simple_aggregate_function_type = assert_cast<const DataTypeCustomSimpleAggregateFunction &>(*type->getCustomName());
            encodeAggregateFunction<encode_for_hash_calculation>(simple_aggregate_function_type.getFunctionName(), simple_aggregate_function_type.getParameters(), simple_aggregate_function_type.getArgumentsDataTypes(), buf, version);
            break;
        }
        case BinaryTypeIndex::Nested:
        {
            const auto & nested_type = assert_cast<const DataTypeNestedCustomName &>(*type->getCustomName());
            const auto & elements = nested_type.getElements();
            const auto & names = nested_type.getNames();
            writeVarUInt(elements.size(), buf);
            for (size_t i = 0; i != elements.size(); ++i)
            {
                writeStringBinary(names[i], buf);
                encodeDataTypeImpl<encode_for_hash_calculation>(elements[i], buf, version);
            }
            break;
        }
        case BinaryTypeIndex::Custom:
        {
            const auto & type_name = type->getName();
            writeStringBinary(type_name, buf);
            break;
        }
        case BinaryTypeIndex::JSON:
        {
            /// Skip serialization of JSON parameters for hash calculation.
            /// We want JSON hashes of values with different parameters but same data to be the same.
            if constexpr (encode_for_hash_calculation)
                break;

            const auto & object_type = assert_cast<const DataTypeObject &>(*type);
            /// Write version of the serialization because we can add new arguments in the JSON type.
            UInt8 serialization_version = object_type.hasSharedTypedPaths() ? TYPE_JSON_SERIALIZATION_VERSION_WITH_TYPED_PATH_FLAGS : TYPE_JSON_SERIALIZATION_VERSION;
            writeBinary(serialization_version, buf);
            writeVarUInt(object_type.getMaxDynamicPaths(), buf);
            writeBinary(UInt8(object_type.getMaxDynamicTypes()), buf);
            const auto & typed_paths = object_type.getTypedPaths();
            writeVarUInt(typed_paths.size(), buf);
            for (const auto & [path, path_type] : typed_paths)
            {
                writeStringBinary(path, buf);
                if (serialization_version >= TYPE_JSON_SERIALIZATION_VERSION_WITH_TYPED_PATH_FLAGS)
                    writeBinary(UInt8(object_type.isSharedTypedPath(path) ? TYPED_PATH_FLAG_SHARED : 0), buf);
                encodeDataTypeImpl<encode_for_hash_calculation>(path_type, buf, version);
            }
            const auto & paths_to_skip = object_type.getPathsToSkip()->getPaths();
            writeVarUInt(paths_to_skip.size(), buf);
            for (const auto & path : paths_to_skip)
                writeStringBinary(path, buf);
            const auto & path_regexps_to_skip = object_type.getPathsToSkip()->getRegexps();
            writeVarUInt(path_regexps_to_skip.size(), buf);
            for (const auto & regexp : path_regexps_to_skip)
                writeStringBinary(regexp, buf);
            break;
        }
        default:
            break;
    }
}

}

void encodeDataType(const DataTypePtr & type, WriteBuffer & buf)
{
    encodeDataTypeImpl<false>(type, buf, /*version=*/ 0);
}

void encodeDataType(const DataTypePtr & type, WriteBuffer & buf, DataTypeBinaryEncodingVersion version)
{
    if (version.get() > DataTypeBinaryEncodingVersion::max)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Binary encoding version {} of data types is not supported. The last supported version is {}",
            version, DataTypeBinaryEncodingVersion::max);
    encodeDataTypeImpl<false>(type, buf, version.get());
}

void encodeDataTypeForHashCalculation(const DataTypePtr & type, WriteBuffer & buf)
{
    encodeDataTypeImpl<true>(type, buf, /*version=*/ 0);
}

String encodeDataType(const DataTypePtr & type)
{
    WriteBufferFromOwnString buf;
    encodeDataTypeImpl<false>(type, buf, /*version=*/ 0);
    return buf.str();
}

static DataTypePtr decodeDataTypeImpl(ReadBuffer & buf, size_t & complexity, size_t max_complexity, bool stored_definition)
{
    ++complexity;
    if (max_complexity > 0 && complexity > max_complexity)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Binary type decoding complexity limit exceeded: {} > {} (adjust input_format_binary_max_type_complexity)", complexity, max_complexity);
    if (complexity % 128 == 0)
        checkStackSize();

    UInt8 type = 0;
    readBinary(type, buf);
    auto binary_type_index = static_cast<BinaryTypeIndex>(type);

    switch (binary_type_index)
    {
        case BinaryTypeIndex::Nothing:
        case BinaryTypeIndex::UInt8:
        case BinaryTypeIndex::Bool:
        case BinaryTypeIndex::UInt16:
        case BinaryTypeIndex::UInt32:
        case BinaryTypeIndex::UInt64:
        case BinaryTypeIndex::UInt128:
        case BinaryTypeIndex::UInt256:
        case BinaryTypeIndex::UInt512:
        case BinaryTypeIndex::Int8:
        case BinaryTypeIndex::Int16:
        case BinaryTypeIndex::Int32:
        case BinaryTypeIndex::Int64:
        case BinaryTypeIndex::Int128:
        case BinaryTypeIndex::Int256:
        case BinaryTypeIndex::Int512:
        case BinaryTypeIndex::BFloat16:
        case BinaryTypeIndex::Float32:
        case BinaryTypeIndex::Float64:
        case BinaryTypeIndex::Date:
        case BinaryTypeIndex::Date32:
        case BinaryTypeIndex::String:
        case BinaryTypeIndex::UUID:
        case BinaryTypeIndex::IPv4:
        case BinaryTypeIndex::IPv6:
            return getSimpleDataTypesCache().getType(binary_type_index);
        case BinaryTypeIndex::DateTimeUTC:
            return make_intrusive<DataTypeDateTime>();
        case BinaryTypeIndex::DateTimeWithTimezone:
        {
            String time_zone;
            readStringBinaryGrowing(time_zone, buf);
            return make_intrusive<DataTypeDateTime>(time_zone);
        }
        case BinaryTypeIndex::DateTime64UTC:
        {
            UInt8 scale = 0;
            readBinary(scale, buf);
            return make_intrusive<DataTypeDateTime64>(scale);
        }
        case BinaryTypeIndex::DateTime64WithTimezone:
        {
            UInt8 scale = 0;
            readBinary(scale, buf);
            String time_zone;
            readStringBinaryGrowing(time_zone, buf);
            return make_intrusive<DataTypeDateTime64>(scale, time_zone);
        }
        case BinaryTypeIndex::DateTimeWithImplicitTimezone:
            return make_intrusive<DataTypeDateTime>(decodeImplicitTimeZone(buf));
        case BinaryTypeIndex::DateTime64WithImplicitTimezone:
        {
            UInt8 scale = 0;
            readBinary(scale, buf);
            return make_intrusive<DataTypeDateTime64>(scale, decodeImplicitTimeZone(buf));
        }
        case BinaryTypeIndex::Time:
            return make_intrusive<DataTypeTime>();
        case BinaryTypeIndex::Time64:
        {
            UInt8 scale = 0;
            readBinary(scale, buf);
            return make_intrusive<DataTypeTime64>(scale);
        }
        case BinaryTypeIndex::FixedString:
        {
            UInt64 size = 0;
            readVarUInt(size, buf);
            return make_intrusive<DataTypeFixedString>(size);
        }
        case BinaryTypeIndex::Enum8:
            return decodeEnum<Int8>(buf);
        case BinaryTypeIndex::Enum16:
            return decodeEnum<Int16>(buf);
        case BinaryTypeIndex::Decimal32:
            return decodeDecimal<Decimal32>(buf);
        case BinaryTypeIndex::Decimal64:
            return decodeDecimal<Decimal64>(buf);
        case BinaryTypeIndex::Decimal128:
            return decodeDecimal<Decimal128>(buf);
        case BinaryTypeIndex::Decimal256:
            return decodeDecimal<Decimal256>(buf);
        case BinaryTypeIndex::Decimal512:
            return decodeDecimal<Decimal512>(buf);
        case BinaryTypeIndex::Array:
            return make_intrusive<DataTypeArray>(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
        case BinaryTypeIndex::NamedTuple:
        {
            size_t size = 0;
            readVarUInt(size, buf);
            if (size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many tuple elements during Tuple type decoding: {}. Maximum: {}", size, MAX_ARRAY_SIZE);

            DataTypes elements;
            elements.reserve(size);
            Names names;
            names.reserve(size);
            for (size_t i = 0; i != size; ++i)
            {
                names.emplace_back();
                readStringBinaryGrowing(names.back(), buf);
                elements.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
            }

            return make_intrusive<DataTypeTuple>(elements, names);
        }
        case BinaryTypeIndex::UnnamedTuple:
        {
            size_t size = 0;
            readVarUInt(size, buf);
            if (size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many tuple elements during Tuple type decoding: {}. Maximum: {}", size, MAX_ARRAY_SIZE);

            DataTypes elements;
            elements.reserve(size);
            for (size_t i = 0; i != size; ++i)
                elements.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
            return make_intrusive<DataTypeTuple>(elements);
        }
        case BinaryTypeIndex::QBit:
        {
            auto element_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            size_t dimension = 0;
            readVarUInt(dimension, buf);
            /// Non-strided QBit: the stride defaults to the dimension.
            return make_intrusive<DataTypeQBit>(element_type, dimension, dimension);
        }
        case BinaryTypeIndex::QBitWithStride:
        {
            auto element_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            size_t dimension = 0;
            readVarUInt(dimension, buf);
            size_t stride = 0;
            readVarUInt(stride, buf);
            /// A strided QBit expands a tiny header into `element_size * (dimension / stride)` hidden FixedString
            /// streams, which the DataTypeQBit constructor materializes eagerly (it builds the nested Tuple via
            /// getDefaultSerialization). Charge those hidden streams to the complexity budget *before* constructing the
            /// type, so a small header cannot force the wide nested type to be materialized under the default budget.
            /// Only a well-formed strided header with a supported element type and at most MAX_STRIDE_GROUPS groups
            /// reaches that materialization (this also keeps `element_size * num_strides` well within size_t); every
            /// other header is rejected by the constructor before it allocates the wide type, so fall through to it for
            /// the precise validation error in those cases.
            if (DataTypeQBit::isSupportedElementType(element_type) && stride != 0 && dimension % stride == 0
                && dimension / stride <= DataTypeQBit::MAX_STRIDE_GROUPS)
            {
                complexity += 8 * element_type->getSizeOfValueInMemory() * (dimension / stride);
                if (max_complexity > 0 && complexity > max_complexity)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Binary type decoding complexity limit exceeded: {} > {} (adjust input_format_binary_max_type_complexity)", complexity, max_complexity);
            }
            return make_intrusive<DataTypeQBit>(element_type, dimension, stride);
        }
        case BinaryTypeIndex::Set:
            return make_intrusive<DataTypeSet>();
        case BinaryTypeIndex::Interval:
        {
            UInt8 kind = 0;
            readBinary(kind, buf);
            return make_intrusive<DataTypeInterval>(IntervalKind::fromBinary(kind));
        }
        case BinaryTypeIndex::Nullable:
        {
            auto nested_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            if (stored_definition && typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(nested_type->getCustomName()))
                return getStoredDataType("Nullable(" + nested_type->getName() + ")");
            return make_intrusive<DataTypeNullable>(nested_type);
        }
        case BinaryTypeIndex::Function:
        {
            size_t arguments_size = 0;
            readVarUInt(arguments_size, buf);
            if (arguments_size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many function arguments during Function type decoding: {}. Maximum: {}", arguments_size, MAX_ARRAY_SIZE);

            DataTypes arguments;
            arguments.reserve(arguments_size);
            for (size_t i = 0; i != arguments_size; ++i)
                arguments.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
            auto return_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            return make_intrusive<DataTypeFunction>(arguments, return_type);
        }
        case BinaryTypeIndex::LowCardinality:
        {
            auto dictionary_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            if (stored_definition && typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(dictionary_type->getCustomName()))
                return getStoredDataType("LowCardinality(" + dictionary_type->getName() + ")");
            return make_intrusive<DataTypeLowCardinality>(dictionary_type);
        }
        case BinaryTypeIndex::Map:
        {
            auto key_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            auto value_type = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            return make_intrusive<DataTypeMap>(key_type, value_type);
        }
        case BinaryTypeIndex::Variant:
        {
            size_t size = 0;
            readVarUInt(size, buf);
            if (size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many variants during Variant type decoding: {}. Maximum: {}", size, MAX_ARRAY_SIZE);

            DataTypes variants;
            variants.reserve(size);
            for (size_t i = 0; i != size; ++i)
                variants.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, /*stored_definition=*/false));
            return make_intrusive<DataTypeVariant>(variants);
        }
        case BinaryTypeIndex::Dynamic:
        {
            UInt8 max_dynamic_types = 0;
            readBinary(max_dynamic_types, buf);
            if (max_dynamic_types > ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT)
                throw Exception(ErrorCodes::INCORRECT_DATA, "'max_types' for Dynamic type is too large: {}. The maximum is {}", UInt32(max_dynamic_types), ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT);

            return make_intrusive<DataTypeDynamic>(max_dynamic_types);
        }
        case BinaryTypeIndex::AggregateFunction:
        {
            size_t version = 0;
            readVarUInt(version, buf);
            const auto & [function, parameters, arguments_types] = decodeAggregateFunction(buf, complexity, max_complexity, stored_definition);
            return make_intrusive<DataTypeAggregateFunction>(function, arguments_types, parameters, version);
        }
        case BinaryTypeIndex::SimpleAggregateFunction:
        {
            const auto & [function, parameters, arguments_types] = decodeAggregateFunction(buf, complexity, max_complexity, stored_definition);
            return createSimpleAggregateFunctionType(function, arguments_types, parameters);
        }
        case BinaryTypeIndex::Nested:
        {
            size_t size = 0;
            readVarUInt(size, buf);
            if (size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many elements during Nested type decoding: {}. Maximum: {}", size, MAX_ARRAY_SIZE);

            Names names;
            names.reserve(size);
            DataTypes elements;
            elements.reserve(size);
            for (size_t i = 0; i != size; ++i)
            {
                names.emplace_back();
                readStringBinaryGrowing(names.back(), buf);
                elements.push_back(decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition));
            }

            return createNested(elements, names);
        }
        case BinaryTypeIndex::Custom:
        {
            String type_name;
            readStringBinaryGrowing(type_name, buf);
            return DataTypeFactory::instance().get(type_name);
        }
        case BinaryTypeIndex::JSON:
        {
            UInt8 serialization_version = 0;
            readBinary(serialization_version, buf);
            if (serialization_version > TYPE_JSON_SERIALIZATION_VERSION_WITH_TYPED_PATH_FLAGS)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected version of JSON type binary encoding");
            size_t max_dynamic_paths = 0;
            readVarUInt(max_dynamic_paths, buf);
            if (max_dynamic_paths > DataTypeObject::MAX_DYNAMIC_PATHS_LIMIT)
                throw Exception(ErrorCodes::INCORRECT_DATA, "'max_dynamic_paths' for JSON type is too large: {}. The maximum is {}", max_dynamic_paths, DataTypeObject::MAX_DYNAMIC_PATHS_LIMIT);

            UInt8 max_dynamic_types = 0;
            readBinary(max_dynamic_types, buf);
            if (max_dynamic_types > ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT)
                throw Exception(ErrorCodes::INCORRECT_DATA, "'max_dynamic_types' for JSON type is too large: {}. The maximum is {}", UInt32(max_dynamic_types), ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT);

            size_t typed_paths_size = 0;
            readVarUInt(typed_paths_size, buf);
            if (typed_paths_size > DataTypeObject::MAX_TYPED_PATHS)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many typed paths during JSON type decoding: {}. Maximum: {}", typed_paths_size, DataTypeObject::MAX_TYPED_PATHS);

            DataTypeObject::TypedPathsMap typed_paths;
            std::unordered_set<String> shared_typed_paths;
            for (size_t i = 0; i != typed_paths_size; ++i)
            {
                String path;
                readStringBinaryGrowing(path, buf);
                if (serialization_version >= TYPE_JSON_SERIALIZATION_VERSION_WITH_TYPED_PATH_FLAGS)
                {
                    UInt8 flags = 0;
                    readBinary(flags, buf);
                    if (flags & ~TYPED_PATH_FLAG_SHARED)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown flags {} of typed path '{}' in JSON type binary encoding", UInt32(flags), path);
                    if (flags & TYPED_PATH_FLAG_SHARED)
                        shared_typed_paths.insert(path);
                }
                typed_paths[path] = decodeDataTypeImpl(buf, complexity, max_complexity, stored_definition);
            }
            size_t paths_to_skip_size = 0;
            readVarUInt(paths_to_skip_size, buf);
            if (paths_to_skip_size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many paths to skip during JSON type decoding: {}. Maximum: {}", paths_to_skip_size, MAX_ARRAY_SIZE);

            DataTypeObject::PathsToSkip::Paths paths_to_skip;
            paths_to_skip.reserve(paths_to_skip_size);
            for (size_t i = 0; i != paths_to_skip_size; ++i)
            {
                String path;
                readStringBinaryGrowing(path, buf);
                paths_to_skip.insert(path);
            }

            size_t path_regexps_to_skip_size = 0;
            readVarUInt(path_regexps_to_skip_size, buf);
            if (path_regexps_to_skip_size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many path regexps to skip during JSON type decoding: {}. Maximum: {}", path_regexps_to_skip_size, MAX_ARRAY_SIZE);

            std::vector<String> path_regexps_to_skip;
            path_regexps_to_skip.reserve(path_regexps_to_skip_size);
            for (size_t i = 0; i != path_regexps_to_skip_size; ++i)
            {
                String regexp;
                readStringBinaryGrowing(regexp, buf);
                path_regexps_to_skip.push_back(regexp);
            }
            return make_intrusive<DataTypeObject>(
                DataTypeObject::SchemaFormat::JSON,
                typed_paths,
                std::make_shared<const DataTypeObject::PathsToSkip>(std::move(paths_to_skip), std::move(path_regexps_to_skip)),
                max_dynamic_paths,
                max_dynamic_types,
                shared_typed_paths);
        }
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown type code: {0:#04x}", UInt64(type));
}

DataTypePtr decodeDataType(ReadBuffer & buf, size_t max_complexity)
{
    size_t complexity = 0;
    return decodeDataTypeImpl(buf, complexity, max_complexity, /*stored_definition=*/false);
}

DataTypePtr decodeStoredDataType(ReadBuffer & buf, size_t max_complexity)
{
    size_t complexity = 0;
    return decodeDataTypeImpl(buf, complexity, max_complexity, /*stored_definition=*/true);
}

size_t getBinaryTypeDecodingComplexityLimit(const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::input_format_binary_max_type_complexity];
}

}
