#include <DataTypes/DataTypeString.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/ColumnNameMaps.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Formats/Impl/Parquet/Write.h>
#include <Processors/Formats/Impl/Parquet/FileLogicalType.h>
#include <Interpreters/castColumn.h>

#include <Columns/MaskOperations.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnVariant.h>
#include <Core/Block.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFilterInfo.h>
#include <Common/Exception.h>
#include <Common/WKB.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeVariant.h>
#include <IO/ReadHelpers.h>
#include <Processors/Formats/Impl/Parquet/VariantUtils.h>
#include <Processors/Formats/Impl/Parquet/VariantEncoding.h>
#include <base/sanitizer_defs.h>

/// This file deals with schema conversion and with repetition and definition levels.

/// Schema conversion is pretty straightforward.

/// "Repetition and definition levels" are a somewhat tricky way of encoding information about
/// optional fields and lists.
///
/// If you don't want to learn how these work, feel free to skip the updateRepDefLevels* functions.
/// All you need to know is:
///  * values for nulls are not encoded, so we have to filter nullable columns,
///  * information about all array lengths and nulls is encoded in the arrays `def` and `rep`,
///    which need to be encoded next to the data,
///  * `def` and `rep` arrays can be longer than `primitive_column`, because they include nulls and
///    empty arrays; the values in primitive_column correspond to positions where def[i] == max_def.
///
/// If you do want to learn it, see dremel paper:
/// https://web.archive.org/web/20250126175539/https://static.googleusercontent.com/media/research.google.com/en//pubs/archive/36632.pdf
/// Instead of reading the whole paper, try staring at figures 2-3 for a while - it might be enough.
/// (Why does Parquet do all this instead of just storing array lengths and null masks? I'm not
/// really sure.)
///
/// We calculate the levels recursively, from inner to outer columns.
/// This means scanning the whole array for each Array/Nullable nesting level, which is probably not
/// the most efficient way to do it. But there's usually at most one nesting level, so it's fine.
///
/// Most of this is moot because ClickHouse doesn't support nullable arrays or tuples right now, so
/// almost none of the tricky cases can happen. We implement it in full generality anyway (mostly
/// because I only learned the previous sentence after writing most of the code).


namespace DB::ErrorCodes
{
    extern const int UNKNOWN_TYPE;
    extern const int TOO_DEEP_RECURSION; // I'm 14 and this is deep
    extern const int UNKNOWN_COMPRESSION_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace DB::Parquet
{

namespace
{

struct DeclaredVariantObjectNode
{
    MapWithMemoryTracking<String, DeclaredVariantObjectNode, std::less<>> children;
    DataTypePtr value_type;
};

String appendParquetPath(const String & path, std::string_view child)
{
    return appendVariantMetadataPath(path, child);
}

bool insertDeclaredVariantObjectPath(
    DeclaredVariantObjectNode & root, std::string_view path, const DataTypePtr & type, bool escape_dots_in_json_keys)
{
    /// Every dot of a `JSON` path separates two keys (with `json_type_escape_dots_in_keys` a dot inside a key is `%2E`), and an empty key is valid:
    /// `a.` is an empty key inside the key `a`. Unlike `Nested::splitName`, keep leading and trailing empty keys.
    const size_t dot_pos = path.find('.');
    const bool is_leaf = dot_pos == std::string_view::npos;
    String key = unescapeVariantJSONPathComponent(path.substr(0, dot_pos), escape_dots_in_json_keys);
    std::string_view tail = is_leaf ? std::string_view{} : path.substr(dot_pos + 1);
    DeclaredVariantObjectNode & child = root.children[key];
    if (is_leaf)
    {
        if (!child.children.empty())
            return false;

        child.value_type = type;
        return true;
    }

    if (child.value_type)
        return false;

    return insertDeclaredVariantObjectPath(child, tail, type, escape_dots_in_json_keys);
}

DataTypePtr getDeclaredVariantShreddedTypeForParquetWriteImpl(const DataTypePtr & type, const FormatSettings & format_settings);

DataTypePtr buildDeclaredVariantObjectType(const DeclaredVariantObjectNode & root, const FormatSettings & format_settings)
{
    checkStackSize();

    if (root.children.empty())
        return getDeclaredVariantShreddedTypeForParquetWriteImpl(root.value_type, format_settings);

    if (root.value_type)
        return nullptr;

    DataTypes field_types;
    Names field_names;
    for (const auto & [field_name, child_node] : root.children)
    {
        /// The shredded object is a named `Tuple`, which rejects an empty element name and the name `null`
        /// (see `DataTypeTuple`). Such a field is not shredded and stays in the residual `value` of the object,
        /// as for a field with no inferred shredded type.
        if (field_name.empty() || field_name == "null")
            continue;

        DataTypePtr child_type = buildDeclaredVariantObjectType(child_node, format_settings);
        if (!child_type)
            continue;

        field_names.push_back(field_name);
        field_types.push_back(makeVariantWrappedTypedValueType(child_type));
    }

    if (field_types.empty())
        return nullptr;

    return make_intrusive<DataTypeTuple>(field_types, field_names);
}

DataTypePtr getDeclaredVariantShreddedTypeForParquetWriteImpl(const DataTypePtr & type, const FormatSettings & format_settings)
{
    checkStackSize();

    DataTypePtr normalized_type = unwrapVariantTypeHint(type);
    if (!normalized_type)
        return nullptr;

    if (typeid_cast<const DataTypeDynamic *>(normalized_type.get()))
        return nullptr;

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(normalized_type.get()))
    {
        DataTypePtr child_type = getDeclaredVariantShreddedTypeForParquetWriteImpl(array_type->getNestedType(), format_settings);
        if (!child_type)
            return nullptr;

        return make_intrusive<DataTypeArray>(makeVariantWrappedTypedValueType(child_type));
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(normalized_type.get()))
    {
        if (!tuple_type->hasExplicitNames())
            return nullptr;

        DataTypes field_types;
        Names field_names;
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
        {
            DataTypePtr child_type = getDeclaredVariantShreddedTypeForParquetWriteImpl(tuple_type->getElement(i), format_settings);
            if (!child_type)
                continue;

            field_names.push_back(tuple_type->getNameByPosition(i + 1));
            field_types.push_back(makeVariantWrappedTypedValueType(child_type));
        }

        if (field_types.empty())
            return nullptr;

        return make_intrusive<DataTypeTuple>(field_types, field_names);
    }

    if (const auto * object_type = typeid_cast<const DataTypeObject *>(normalized_type.get()))
    {
        if (object_type->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON)
            return nullptr;

        DeclaredVariantObjectNode root;
        for (const auto & [path, path_type] : object_type->getTypedPaths())
        {
            /// Every key of a shredded path adds a definition level, and a column has at most 255 of them
            /// (see `assertNoDefOverflow`). A deeper declared path (a single typed path like `a.a.....a` is not
            /// bounded by the parser depth) cannot be shredded, and its tree must not be built: the object is written
            /// unshredded, where the depth of the value is checked against `max_parser_depth`.
            if (static_cast<size_t>(std::count(path.begin(), path.end(), '.')) >= UINT8_MAX)
                return nullptr;

            if (!insertDeclaredVariantObjectPath(root, path, path_type, format_settings.json.json_type_escape_dots_in_keys))
                return nullptr;
        }

        return buildDeclaredVariantObjectType(root, format_settings);
    }

    if (typeid_cast<const DataTypeMap *>(normalized_type.get()))
        return nullptr;

    /// Only scalar leaves the shredded `typed_value` writer can actually emit as a valid shredded type are accepted;
    /// anything else (e.g. `Time`/`Time64`, or `DateTime`) is written through the residual `value` encoding.
    if (!isVariantShreddedScalarLeafTypeWritable(*normalized_type, format_settings))
        return nullptr;

    return normalized_type;
}

void assertNoDefOverflow(ColumnChunkWriteState & s)
{
    if (s.max_def == UINT8_MAX)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "Column has more than 255 levels of nested Array/Nullable. "
            "This is not supported by this Parquet encoder (but is supported by Parquet, if you "
            "really need this for some reason).");
}

NO_SANITIZE_UNSIGNED_OVERFLOW
void updateRepDefLevelsAndFilterColumnForNullable(ColumnChunkWriteState & s, NullMapView null_map)
{
    /// Increment definition levels for non-nulls.
    /// Filter the column to contain only non-null values.

    assertNoDefOverflow(s);
    ++s.max_def;

    /// Normal case: no arrays or nullables inside this nullable.
    if (s.max_def == 1)
    {
        chassert(s.def.empty());
        s.def.resize(null_map.size());
        for (size_t i = 0; i < s.def.size(); ++i)
            s.def[i] = !null_map[i];

        /// We could be more efficient with this:
        ///  * Instead of doing the filter() here, we could defer it to writeColumnChunkBody(), at
        ///    least in the simple case of Nullable(Primitive). Then it'll parallelize if the table
        ///    consists of one big tuple.
        ///  * Instead of filtering explicitly, we could build filtering into the data encoder.
        ///  * Instead of filling out the `def` values above, we could point to null_map and build
        ///    the '!' into the encoder.
        /// None of these seem worth the complexity right now.
        s.primitive_column = s.primitive_column->filter(s.def, /*result_size_hint*/ -1);

        return;
    }

    /// Weird general case: Nullable(Array), Nullable(Nullable), or any arbitrary nesting like that.
    /// This is currently not allowed in ClickHouse, but let's support it anyway just in case.

    IColumn::Filter filter;
    size_t row_idx = static_cast<size_t>(-1);
    for (size_t i = 0; i < s.def.size(); ++i)
    {
        row_idx += s.max_rep == 0 || s.rep[i] == 0;
        if (s.def[i] == s.max_def - 1)
            filter.push_back(!null_map[row_idx]);
        s.def[i] += !null_map[row_idx];
    }
    s.primitive_column = s.primitive_column->filter(filter, /*result_size_hint*/ -1);
}

/// Adds the definition level of a container group that is OPTIONAL in the Parquet schema but whose
/// ClickHouse column cannot be null, so every value below it is present.
///
/// Must run AFTER updateRepDefLevelsForArray for array/map groups: that function encodes an empty
/// container as definition level 0, and level 0 under an OPTIONAL ancestor means "container is null"
/// to a reader. Incrementing afterwards shifts empty-but-present to 1 and leaves 0 free for null.
void updateDefLevelsForAlwaysPresentOptionalGroup(ColumnChunkWriteState & s)
{
    assertNoDefOverflow(s);
    ++s.max_def;

    /// def is empty iff max_def was 0, so the 0 -> 1 transition has to materialize it.
    if (s.max_def == 1)
    {
        chassert(s.def.empty());
        s.def.resize_fill(s.primitive_column->size(), 1);
        return;
    }

    for (auto & x : s.def)
        ++x;
}

void updateRepDefLevelsForArray(ColumnChunkWriteState & s, IColumn::OffsetsView offsets)
{
    /// Increment all definition levels.
    /// For non-first elements of arrays, increment repetition levels.
    /// For empty arrays, insert a zero into repetition and definition levels arrays.

    assertNoDefOverflow(s);
    ++s.max_def;
    ++s.max_rep;

    /// Common case: no arrays or nullables inside this array.
    if (s.max_rep == 1 && s.max_def == 1)
    {
        s.def.resize_fill(s.primitive_column->size(), 1);
        s.rep.resize_fill(s.primitive_column->size(), 1);
        size_t i = 0;
        for (ssize_t row = 0; row < static_cast<ssize_t>(offsets.size()); ++row)
        {
            size_t n = offsets[row] - offsets[row - 1];
            if (n)
            {
                s.rep[i] = 0;
                i += n;
            }
            else
            {
                s.def.push_back(static_cast<UInt8>(1));
                s.rep.push_back(static_cast<UInt8>(1));
                s.def[i] = 0;
                s.rep[i] = 0;
                i += 1;
            }
        }
        return;
    }

    /// General case: Array(Array), Array(Nullable), or any arbitrary nesting like that.

    for (auto & x : s.def)
        ++x;

    if (s.max_rep == 1)
        s.rep.resize_fill(s.def.size(), 1);
    else
        for (auto & x : s.rep)
            ++x;

    PaddedPODArray<UInt8> mask(s.def.size(), 1); // for inserting zeroes to rep and def
    size_t i = 0; // in the input (s.def/s.rep)
    size_t empty_arrays = 0;
    for (ssize_t row = 0; row < static_cast<ssize_t>(offsets.size()); ++row)
    {
        size_t n = offsets[row] - offsets[row - 1];
        if (n)
        {
            /// Un-increment the first rep of the array.
            /// Skip n "items" in the nested column; first element of each item has rep = 1
            /// (we incremented it above).
            chassert(s.rep[i] == 1);
            --s.rep[i];
            do
            {
                ++i;
                if (i == s.rep.size())
                {
                    --n;
                    chassert(n == 0);
                    break;
                }
                n -= s.rep[i] == 1;
            } while (n);
        }
        else
        {
            mask.push_back(static_cast<UInt8>(1));
            mask[i + empty_arrays] = 0;
            ++empty_arrays;
        }
    }

    if (empty_arrays != 0)
    {
        expandDataByMask(s.def, mask, false);
        expandDataByMask(s.rep, mask, false);
    }
}

parq::CompressionCodec::type compressionMethodToParquet(CompressionMethod c)
{
    switch (c)
    {
        case CompressionMethod::None: return parq::CompressionCodec::UNCOMPRESSED;
        case CompressionMethod::Snappy: return parq::CompressionCodec::SNAPPY;
        case CompressionMethod::Gzip: return parq::CompressionCodec::GZIP;
        case CompressionMethod::Brotli: return parq::CompressionCodec::BROTLI;
        case CompressionMethod::Lz4: return parq::CompressionCodec::LZ4_RAW;
        case CompressionMethod::Zstd: return parq::CompressionCodec::ZSTD;

        default:
            throw Exception(ErrorCodes::UNKNOWN_COMPRESSION_METHOD, "Compression method {} is not supported by Parquet", toContentEncodingName(c));
    }
}

std::optional<Int64> lookupLeafFieldId(
    const std::optional<ColumnNameToFieldId> & column_field_ids, const String & name);

/// Depth-first traversal of the schema tree for this column.
/// `column_path` is the dotted Iceberg field path of this node (t.x / arr.element / m.value), built
/// with the same convention as ColumnMapper's producer; only the ColumnMapper lookups use it.
void prepareColumnRecursive(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant = false, bool variant_binary_payload = false);

void analyzeVariantColumnTypesRecursive(
    ColumnPtr column,
    DataTypePtr type,
    const WriteOptions & options,
    const FormatSettings & format_settings,
    VariantWriteAnalysisMap & out_variant_analysis,
    const String & path);

void preparePrimitiveColumn(ColumnPtr column, DataTypePtr type, const std::string & name,
    const WriteOptions & options, ColumnChunkWriteStates & states, SchemaElements & schemas, std::optional<Int64> field_id,
    const String & column_path, const IcebergOptionality & iceberg_optionality, bool variant_binary_payload = false)
{
    const bool adjusted_to_utc = !iceberg_optionality.isLocalTimestamp(column_path);

    /// Add physical column info.
    auto & state = states.emplace_back();
    state.primitive_column = column;
    state.type = type;
    state.compression = options.compression;
    state.compression_level = options.compression_level;
    state.use_binary_string_annotation = variant_binary_payload;

    state.column_chunk.__isset.meta_data = true;
    state.column_chunk.meta_data.__set_path_in_schema({name});
    state.column_chunk.meta_data.__set_codec(compressionMethodToParquet(state.compression));

    /// Add logical schema leaf.
    auto & schema = schemas.emplace_back();
    schema.__set_repetition_type(parq::FieldRepetitionType::REQUIRED);
    schema.__set_name(name);
    if (field_id)
        schema.__set_field_id(static_cast<Int32>(*field_id));

    /// Convert the type enums.

    using T = parq::Type;
    using C = parq::ConvertedType;

    auto types = [&](T::type type_, std::optional<C::type> converted = std::nullopt, std::optional<parq::LogicalType> logical = std::nullopt)
    {
        state.column_chunk.meta_data.__set_type(type_);
        schema.__set_type(type_);
        if (converted)
            schema.__set_converted_type(*converted);
        if (logical)
            schema.__set_logicalType(*logical);
    };

    auto int_type = [](Int8 bits, bool signed_)
    {
        parq::LogicalType t;
        t.__isset.INTEGER = true;
        t.INTEGER.__set_bitWidth(bits);
        t.INTEGER.__set_isSigned(signed_);
        return t;
    };

    auto fixed_string = [&](size_t size, std::optional<C::type> converted = std::nullopt, std::optional<parq::LogicalType> logical = std::nullopt)
    {
        state.column_chunk.meta_data.__set_type(parq::Type::FIXED_LEN_BYTE_ARRAY);
        schema.__set_type(parq::Type::FIXED_LEN_BYTE_ARRAY);
        schema.__set_type_length(static_cast<Int32>(size));
        if (converted)
            schema.__set_converted_type(*converted);
        if (logical)
            schema.__set_logicalType(*logical);
    };

    auto decimal_annotation = [&](UInt32 precision, UInt32 scale)
    {
        schema.__set_scale(static_cast<Int32>(scale));
        schema.__set_precision(static_cast<Int32>(precision));
        schema.__set_converted_type(parq::ConvertedType::DECIMAL);
        parq::DecimalType d;
        d.__set_scale(static_cast<Int32>(scale));
        d.__set_precision(static_cast<Int32>(precision));
        parq::LogicalType t;
        t.__set_DECIMAL(d);
        schema.__set_logicalType(t);
    };

    auto decimal = [&](Int32 bytes, UInt32 precision, UInt32 scale)
    {
        state.column_chunk.meta_data.__set_type(parq::Type::FIXED_LEN_BYTE_ARRAY);
        schema.__set_type(parq::Type::FIXED_LEN_BYTE_ARRAY);
        schema.__set_type_length(bytes);
        decimal_annotation(precision, scale);
    };

    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
            if (isBool(type))
            {
                types(T::BOOLEAN);
                state.is_bool = true;
            }
            else
            {
                types(T::INT32, C::UINT_8, int_type(8, false));
            }
            break;
        case TypeIndex::UInt16: types(T::INT32, C::UINT_16, int_type(16, false)); break;
        case TypeIndex::UInt32: types(T::INT32, C::UINT_32, int_type(32, false)); break;
        case TypeIndex::UInt64: types(T::INT64, C::UINT_64, int_type(64, false)); break;
        case TypeIndex::Int8:   types(T::INT32, C::INT_8,   int_type(8,  true)); break;
        case TypeIndex::Int16:  types(T::INT32, C::INT_16,  int_type(16, true)); break;
        case TypeIndex::Int32:  types(T::INT32); break;
        case TypeIndex::Int64:  types(T::INT64); break;
        case TypeIndex::Float32: types(T::FLOAT); break;
        case TypeIndex::Float64: types(T::DOUBLE); break;
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        {
            if (options.output_enum_as_byte_array)
            {
                parq::LogicalType t;
                t.__set_ENUM({});
                types(T::BYTE_ARRAY, C::ENUM, t);
            }
            else if (type->getTypeId() == TypeIndex::Enum8)
                types(T::INT32, C::INT_8, int_type(8, true));
            else
                types(T::INT32, C::INT_16, int_type(16, true));
            break;
        }
        /// IPv4 does not have suitable parquet logical types, so we write them as plain numbers.
        case TypeIndex::IPv4:     types(T::INT32, C::UINT_32, int_type(32, false)); break; // UInt32

        /// Parquet doesn't have 16-bit date type, so we cast Date to 32 bits.
        case TypeIndex::Date:
            if (options.output_date_as_uint16)
                types(T::INT32, C::UINT_16, int_type(16, false));
            else
            {
                parq::LogicalType t;
                t.__set_DATE({});
                types(T::INT32, C::DATE, t);
                break;
            }
            break;

        case TypeIndex::Date32:
        {
            parq::LogicalType t;
            t.__set_DATE({});
            types(T::INT32, C::DATE, t);
            break;
        }

        /// Parquet only has timestamps in milli-/micro-/nanoseconds, not seconds.
        /// So we either write it as plain UInt32 or multiply by 1000 and write as milliseconds
        /// (equivalent to DateTime64(3)).
        case TypeIndex::DateTime:
            if (options.output_datetime_as_uint32)
                types(T::INT32, C::UINT_32, int_type(32, false)); // UInt32
            else
            {
                /// DateTime64(3).
                parq::TimeUnit unit;
                unit.__set_MILLIS({});
                parq::TimestampType tt;
                tt.__set_isAdjustedToUTC(adjusted_to_utc);
                tt.__set_unit(unit);
                parq::LogicalType t;
                t.__set_TIMESTAMP(tt);
                types(T::INT64, parq::ConvertedType::TIMESTAMP_MILLIS, t);
                state.datetime_multiplier = 1000;
            }
            break;

        case TypeIndex::DateTime64:
        {
            std::optional<parq::ConvertedType::type> converted;
            parq::TimeUnit unit;
            const auto & dt = assert_cast<const DataTypeDateTime64 &>(*type);
            UInt32 scale = dt.getScale();
            UInt32 converted_scale = 0;
            if (scale <= 3)
            {
                converted = parq::ConvertedType::TIMESTAMP_MILLIS;
                unit.__set_MILLIS({});
                converted_scale = 3;
            }
            else if (scale <= 6)
            {
                converted = parq::ConvertedType::TIMESTAMP_MICROS;
                unit.__set_MICROS({});
                converted_scale = 6;
            }
            else if (scale <= 9)
            {
                unit.__set_NANOS({});
                converted_scale = 9;
            }
            else
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected DateTime64 scale: {}", scale);
            }

            parq::TimestampType tt;
            /// (Shouldn't we check the DateTime64's timezone parameter here? No, the actual number
            /// in DateTime64 column is always in UTC, regardless of the timezone parameter.)
            tt.__set_isAdjustedToUTC(adjusted_to_utc);
            tt.__set_unit(unit);
            parq::LogicalType t;
            t.__set_TIMESTAMP(tt);
            types(T::INT64, converted, t);
            state.datetime_multiplier = DataTypeDateTime64::getScaleMultiplier(converted_scale - scale);
            break;
        }

        case TypeIndex::String:
        case TypeIndex::FixedString:
        {
            if (options.output_fixed_string_as_fixed_byte_array &&
                type->getTypeId() == TypeIndex::FixedString)
            {
                fixed_string(assert_cast<const DataTypeFixedString &>(*type).getN());
            }
            else if (options.output_string_as_string && !state.use_binary_string_annotation)
            {
                parq::LogicalType t;
                t.__set_STRING({});
                types(T::BYTE_ARRAY, C::UTF8, t);
            }
            else
            {
                types(T::BYTE_ARRAY);
            }
            break;
        }
        case TypeIndex::Object:
        {
            parq::LogicalType t;
            t.__set_JSON({});
            types(T::BYTE_ARRAY, C::JSON, t);
            break;
        }

        case TypeIndex::UUID:
        {
            parq::UUIDType uuid;
            parq::LogicalType t;
            t.__set_UUID(uuid);
            fixed_string(16, std::nullopt, t);
            break;
        }

        case TypeIndex::UInt128:
            if (options.output_wide_integer_as_decimal)
                decimal(17, 39, 0);
            else
                fixed_string(16);
            break;
        case TypeIndex::UInt256:
            if (options.output_wide_integer_as_decimal)
                decimal(33, 78, 0);
            else
                fixed_string(32);
            break;
        case TypeIndex::Int128:
            if (options.output_wide_integer_as_decimal)
                decimal(17, 39, 0);
            else
                fixed_string(16);
            break;
        case TypeIndex::Int256:
            if (options.output_wide_integer_as_decimal)
                decimal(33, 77, 0);
            else
                fixed_string(32);
            break;
        /// The 512-bit integers do not fit into a `DECIMAL` that ClickHouse reads back (it would need 154 or 155 digits),
        /// so they are always written as raw bytes, like the narrower wide integers are by default.
        case TypeIndex::UInt512: fixed_string(64); break;
        case TypeIndex::Int512:  fixed_string(64); break;
        /// Parquet doesn't have a logical type for `IPv6`.
        case TypeIndex::IPv6:    fixed_string(16); break;

        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
        {
            const UInt32 precision = getDecimalPrecision(*type);
            const UInt32 scale = getDecimalScale(*type);
            const TypeIndex type_id = type->getTypeId();
            if (!options.output_decimal_minimal_physical_type)
                decimal(static_cast<Int32>(type->getSizeOfValueInMemory()), precision, scale);
            else if (type_id == TypeIndex::Decimal32 || type_id == TypeIndex::Decimal64)
            {
                types(type_id == TypeIndex::Decimal32 ? T::INT32 : T::INT64);
                decimal_annotation(precision, scale);
            }
            else
                decimal(static_cast<Int32>(getDecimalMinimalByteSize(precision)), precision, scale);
            break;
        }

        default:
            throw Exception(ErrorCodes::UNKNOWN_TYPE, "Internal type '{}' of column '{}' is not supported for conversion into Parquet data format.", type->getFamilyName(), name);
    }
}

/// Whether the `VARIANT` group of a `Dynamic` or `Variant` column must be REQUIRED because the Iceberg schema
/// declares the field required. Otherwise the group is OPTIONAL, so a SQL `NULL` stays distinct from a `VARIANT` null.
bool isVariantRootRequiredByIceberg(const String & column_path, const IcebergOptionality & iceberg_optionality)
{
    return iceberg_optionality.mapper && iceberg_optionality.mapper->hasIcebergRequiredInfo()
        && !iceberg_optionality.owned_by_enclosing_nullable && !iceberg_optionality.isOptional(column_path);
}

void prepareColumnVariant(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, std::optional<Int64> field_id,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths, bool allow_shredding = true, bool nullable_root = false)
{
    /// A `VARIANT` that cannot be shredded (a map key, which must be required) has a required `value`.
    if (!allow_shredding)
    {
        variant_type_hints = nullptr;
        out_variant_type_hints = nullptr;
    }

    DataTypePtr shredded_type;
    if (variant_type_hints)
    {
        auto it = variant_type_hints->find(path);
        if (it != variant_type_hints->end())
            shredded_type = it->second;
    }

    if (!shredded_type && allow_shredding)
    {
        DataTypePtr declared_shredded_type = getDeclaredVariantShreddedTypeForParquetWrite(type, format_settings);
        if (declared_shredded_type
            && (column->empty() || !variantWriteRequiresFileLevelAnalysis(type, options.output_json_as_variant)))
        {
            shredded_type = declared_shredded_type;
        }
    }

    /// Inference and encoding are combined in a single call: when
    /// shredded_type is null and out_variant_type_hints is requested, the
    /// function infers the type from the data and uses it for encoding in
    /// one pass.
    DataTypePtr inferred_shredded_type;
    PreparedVariantColumns prepared = prepareVariantColumnsForWrite(
        column, type, format_settings, shredded_type,
        (!shredded_type && out_variant_type_hints) ? &inferred_shredded_type : nullptr);

    if (inferred_shredded_type)
    {
        shredded_type = inferred_shredded_type;
        (*out_variant_type_hints)[path] = shredded_type;
    }

    /// A SQL `NULL` of a `Dynamic` or `Variant` is an absent `VARIANT` group, not a present `VARIANT` null,
    /// which consumers such as Spark distinguish (`is_variant_null`).
    NullMap root_null_map;
    if (nullable_root)
    {
        root_null_map.resize(column->size());
        for (size_t row = 0; row < column->size(); ++row)
            root_null_map[row] = column->isNullAt(row);
    }

    auto & root_schema = schemas.emplace_back();
    root_schema.__set_repetition_type(nullable_root ? parq::FieldRepetitionType::OPTIONAL : parq::FieldRepetitionType::REQUIRED);
    root_schema.__set_name(name);
    root_schema.__set_num_children(shredded_type ? 3 : 2);
    if (field_id)
        root_schema.__set_field_id(static_cast<Int32>(*field_id));

    parq::VariantType variant_type;
    variant_type.__set_specification_version(1);
    parq::LogicalType logical_type;
    logical_type.__set_VARIANT(variant_type);
    root_schema.__set_logicalType(logical_type);

    size_t child_states_begin = states.size();

    prepareColumnRecursive(
        prepared.metadata_column,
        prepared.metadata_type,
        "metadata",
        options,
        format_settings,
        states,
        schemas,
        std::nullopt,
        nullptr,
        nullptr,
        appendParquetPath(path, "metadata"),
        appendParquetPath(schema_path, "metadata"),
        out_variant_wrapper_paths,
        /// Iceberg optionality never applies inside a VARIANT group: the mapper carries no paths here.
        appendParquetPath(path, "metadata"),
        IcebergOptionality{},
        true,
        true);

    prepareColumnRecursive(
        prepared.value_column,
        prepared.value_type,
        "value",
        options,
        format_settings,
        states,
        schemas,
        std::nullopt,
        nullptr,
        nullptr,
        appendParquetPath(path, "value"),
        appendParquetPath(schema_path, "value"),
        out_variant_wrapper_paths,
        /// Iceberg optionality never applies inside a VARIANT group: the mapper carries no paths here.
        appendParquetPath(path, "value"),
        IcebergOptionality{},
        true,
        true);

    if (shredded_type)
    {
        prepareColumnRecursive(
            prepared.typed_value_column,
            prepared.typed_value_type,
            "typed_value",
            options,
            format_settings,
            states,
            schemas,
            std::nullopt,
            nullptr,
            nullptr,
            appendParquetPath(path, "typed_value"),
            appendParquetPath(schema_path, "typed_value"),
            out_variant_wrapper_paths,
            /// Iceberg optionality never applies inside a VARIANT group: the mapper carries no paths here.
            appendParquetPath(path, "typed_value"),
            IcebergOptionality{},
            true,
            false);
    }

    for (size_t i = child_states_begin; i < states.size(); ++i)
    {
        states[i].column_chunk.meta_data.path_in_schema.insert(states[i].column_chunk.meta_data.path_in_schema.begin(), name);
        if (nullable_root)
            updateRepDefLevelsAndFilterColumnForNullable(states[i], root_null_map);
    }
}

void prepareColumnNullable(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant, bool variant_binary_payload)
{
    const ColumnNullable * column_nullable = assert_cast<const ColumnNullable *>(column.get());
    ColumnPtr nested_column = column_nullable->getNestedColumnPtr();
    DataTypePtr nested_type = assert_cast<const DataTypeNullable *>(type.get())->getNestedType();
    std::optional<NullMapView> null_map = column_nullable->tryGetNullMapData();

    size_t child_states_begin = states.size();
    size_t child_schema_idx = schemas.size();
    VariantWrapperPaths nested_variant_wrapper_paths;

    /// Nullable is transparent in Iceberg field naming, so the nested node keeps the same dotted
    /// path. Tell it that this Nullable already owns the OPTIONAL level for that path, so a container
    /// below does not add a second one (which would also push us into the "nullable" wrapper branch
    /// below and rewrite path_in_schema).
    IcebergOptionality nested_optionality = iceberg_optionality;
    nested_optionality.owned_by_enclosing_nullable = true;
    prepareColumnRecursive(
        nested_column,
        nested_type,
        name,
        options,
        format_settings,
        states,
        schemas,
        field_ids,
        variant_type_hints,
        out_variant_type_hints,
        path,
        schema_path,
        out_variant_wrapper_paths ? &nested_variant_wrapper_paths : nullptr,
        column_path,
        nested_optionality,
        inside_variant,
        variant_binary_payload);

    bool inserted_nullable_wrapper = false;
    if (schemas[child_schema_idx].repetition_type == parq::FieldRepetitionType::REQUIRED)
    {
        /// Normal case: the column inside Nullable is a primitive type (not Nullable/Array/Map).
        /// Just slap a FieldRepetitionType::OPTIONAL onto it.
        schemas[child_schema_idx].repetition_type = parq::FieldRepetitionType::OPTIONAL;
    }
    else
    {
        /// Weird case: Nullable(Nullable(...)). Or Nullable(Tuple(Nullable(...))), etc.
        /// This is probably not allowed in ClickHouse, but let's support it just in case.
        /// The nested column already has a nontrivial repetition type, so we have to wrap it in a
        /// group and assign repetition type OPTIONAL to the group.
        auto & schema = *schemas.insert(schemas.begin() + child_schema_idx, {});
        schema.__set_repetition_type(parq::FieldRepetitionType::OPTIONAL);
        schema.__set_name("nullable");
        schema.__set_num_children(1);
        inserted_nullable_wrapper = true;
        for (size_t i = child_states_begin; i < states.size(); ++i)
        {
            Strings & state_schema_path = states[i].column_chunk.meta_data.path_in_schema;
            state_schema_path.insert(state_schema_path.begin(), schema.name + ".");
        }
    }

    if (out_variant_wrapper_paths)
    {
        if (inserted_nullable_wrapper)
        {
            String nullable_schema_path = appendParquetPath(schema_path, "nullable");
            String child_prefix = schema_path + '\x1f';
            for (const auto & nested_path : nested_variant_wrapper_paths)
            {
                if (nested_path == schema_path)
                {
                    out_variant_wrapper_paths->insert(nullable_schema_path);
                    continue;
                }

                if (nested_path.starts_with(child_prefix))
                    out_variant_wrapper_paths->insert(nullable_schema_path + nested_path.substr(schema_path.size()));
            }
        }
        else
        {
            out_variant_wrapper_paths->insert(nested_variant_wrapper_paths.begin(), nested_variant_wrapper_paths.end());
        }
    }

    for (size_t i = child_states_begin; i < states.size(); ++i)
    {
        auto & s = states[i];
        if (null_map)
            updateRepDefLevelsAndFilterColumnForNullable(s, *null_map);
        else
            updateDefLevelsForAlwaysPresentOptionalGroup(s);
    }
}

/// With `output_format_parquet_write_file_logical_type`, a named `Tuple` whose element names are all
/// fields of the `FILE` logical type is written as a `FILE`-annotated group. Returns the types into
/// which the elements are converted for that: the specification requires every field to be
/// OPTIONAL, so the types are `Nullable`. Returns nullopt for a tuple of another kind.
std::optional<DataTypes> getFileLogicalTypeElementTypes(const DataTypeTuple & type, const std::string & name, const WriteOptions & options)
{
    if (!options.write_file_logical_type || !type.hasExplicitNames() || type.getElements().empty())
        return std::nullopt;
    for (const auto & element_name : type.getElementNames())
        if (!getFileLogicalTypeFieldKind(element_name).has_value())
            return std::nullopt;

    DataTypes result;
    for (size_t i = 0; i < type.getElements().size(); ++i)
    {
        const String & element_name = type.getNameByPosition(i + 1);
        const DataTypePtr & element_type = type.getElement(i);
        const DataTypePtr nested_type = removeLowCardinalityAndNullable(element_type);
        WhichDataType which(nested_type);
        if (getFileLogicalTypeFieldKind(element_name) == FileLogicalTypeFieldKind::Int64)
        {
            /// `UInt64` is allowed, because it is the natural type of a size (e.g. of the `_size`
            /// virtual column); a value that does not fit into `Int64` throws during the conversion.
            if (!which.isNativeInteger() || isBool(nested_type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot write column {} as Parquet `FILE` logical type: element `{}` must be an integer, got {}. "
                    "Disable the setting `output_format_parquet_write_file_logical_type` to write it as an ordinary group",
                    name, element_name, element_type->getName());
            result.push_back(makeNullable(make_intrusive<DataTypeInt64>()));
        }
        else
        {
            if (!which.isStringOrFixedString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot write column {} as Parquet `FILE` logical type: element `{}` must be a `String` or `FixedString`, got {}. "
                    "Disable the setting `output_format_parquet_write_file_logical_type` to write it as an ordinary group",
                    name, element_name, element_type->getName());
            result.push_back(makeNullable(make_intrusive<DataTypeString>()));
        }
    }
    return result;
}

std::optional<ColumnNameToFieldId> buildSubFieldIds(
    const std::optional<ColumnNameToFieldId> & column_field_ids,
    const String & prefix)
{
    if (!column_field_ids)
        return std::nullopt;

    ColumnNameToFieldId result;
    const String prefix_dot = prefix + ".";
    for (const auto & [key, value] : *column_field_ids)
    {
        if (key.starts_with(prefix_dot))
            result[key.substr(prefix_dot.size())] = value;
    }
    return result.empty() ? std::nullopt : std::make_optional(std::move(result));
}

void prepareColumnTuple(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant, bool variant_binary_payload)
{
    const auto * column_tuple = assert_cast<const ColumnTuple *>(column.get());
    const auto * type_tuple = assert_cast<const DataTypeTuple *>(type.get());
    size_t num_elements = type_tuple->getElements().size();

    Columns element_columns = column_tuple->getColumnsCopy();
    DataTypes element_types = type_tuple->getElements();
    /// For a `FILE` group, the string fields must be annotated with STRING and `inline` must not be
    /// annotated, regardless of `output_format_parquet_string_as_string`.
    std::optional<WriteOptions> file_string_field_options;
    std::optional<WriteOptions> file_binary_field_options;
    /// Inside `VARIANT`, tuple element names are arbitrary object keys, so they never form a `FILE` group.
    const std::optional<DataTypes> file_element_types
        = inside_variant ? std::nullopt : getFileLogicalTypeElementTypes(*type_tuple, name, options);
    if (file_element_types)
    {
        for (size_t i = 0; i < num_elements; ++i)
        {
            ColumnWithTypeAndName element{element_columns[i], element_types[i], type_tuple->getNameByPosition(i + 1)};
            const DataTypePtr & file_type = (*file_element_types)[i];
            element_columns[i] = isInteger(removeNullable(file_type)) ? castColumnAccurate(element, file_type) : castColumn(element, file_type);
            element_types[i] = file_type;
        }
        file_string_field_options.emplace(options);
        file_string_field_options->output_string_as_string = true;
        file_binary_field_options.emplace(options);
        file_binary_field_options->output_string_as_string = false;
    }

    /// We artificially disallow empty tuples because they're not widely supported.
    /// But they're supported in clickhouse; if we remove this check, nothing breaks, and clickhouse
    /// can write and read such columns.
    if (num_elements == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parquet doesn't support empty tuples");

    const bool optional = iceberg_optionality.isOptional(column_path);

    auto & tuple_schema = schemas.emplace_back();
    tuple_schema.__set_repetition_type(optional ? parq::FieldRepetitionType::OPTIONAL : parq::FieldRepetitionType::REQUIRED);
    tuple_schema.__set_name(name);
    tuple_schema.__set_num_children(static_cast<Int32>(num_elements));
    if (column_field_ids)
    {
        auto it = column_field_ids->find(name);
        if (it != column_field_ids->end())
            tuple_schema.__set_field_id(static_cast<Int32>(it->second));
    }
    if (file_element_types)
    {
        parq::LogicalType logical_type;
        logical_type.__set_FILE({});
        tuple_schema.__set_logicalType(logical_type);
    }

    size_t child_states_begin = states.size();

    std::optional<VariantWrapperLayout> wrapper_layout;
    if (inside_variant)
    {
        wrapper_layout = tryGetVariantWrapperLayout(type);
        if (wrapper_layout && wrapper_layout->typed_value_pos.has_value() && out_variant_wrapper_paths)
            out_variant_wrapper_paths->insert(schema_path);
    }

    auto sub_field_ids = buildSubFieldIds(column_field_ids, name);
    /// Children sit at their own dotted paths, which no enclosing Nullable owns.
    IcebergOptionality child_optionality = iceberg_optionality;
    child_optionality.owned_by_enclosing_nullable = false;
    for (size_t i = 0; i < num_elements; ++i)
    {
        bool child_inside_variant = inside_variant;
        bool child_variant_binary_payload = variant_binary_payload;
        if (wrapper_layout && wrapper_layout->typed_value_pos.has_value() && wrapper_layout->value_pos == i)
            child_variant_binary_payload = true;
        else if (wrapper_layout && wrapper_layout->typed_value_pos.has_value() && *wrapper_layout->typed_value_pos == i)
            child_inside_variant = true;

        const auto & element_name = type_tuple->getNameByPosition(i + 1);
        const WriteOptions * element_options = &options;
        if (file_element_types)
            element_options = getFileLogicalTypeFieldKind(element_name) == FileLogicalTypeFieldKind::Binary
                ? &*file_binary_field_options : &*file_string_field_options;
        prepareColumnRecursive(
            element_columns[i],
            element_types[i],
            element_name,
            *element_options,
            format_settings,
            states,
            schemas,
            sub_field_ids,
            variant_type_hints,
            out_variant_type_hints,
            appendParquetPath(path, element_name),
            appendParquetPath(schema_path, element_name),
            out_variant_wrapper_paths,
            Nested::concatenateName(column_path, element_name),
            child_optionality,
            child_inside_variant,
            child_variant_binary_payload);
    }

    for (size_t i = child_states_begin; i < states.size(); ++i)
    {
        Strings & state_schema_path = states[i].column_chunk.meta_data.path_in_schema;
        /// O(nesting_depth^2), but who cares.
        state_schema_path.insert(state_schema_path.begin(), name);

        if (optional)
            updateDefLevelsForAlwaysPresentOptionalGroup(states[i]);
    }
}

void prepareColumnArray(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant, bool variant_binary_payload)
{
    const auto * column_array = assert_cast<const ColumnArray *>(column.get());
    ColumnPtr nested_column = column_array->getDataPtr();
    DataTypePtr nested_type = assert_cast<const DataTypeArray *>(type.get())->getNestedType();
    const auto & offsets = column_array->getOffsets();

    /// Schema for lists https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists
    ///
    /// required group `name` (List):
    ///   repeated group "list":
    ///     <recurse into nested type> "element"

    /// Add the groups schema.

    schemas.emplace_back();
    schemas.emplace_back();
    auto & list_schema = schemas[schemas.size() - 2];
    auto & item_schema = schemas[schemas.size() - 1];

    const bool optional = iceberg_optionality.isOptional(column_path);

    list_schema.__set_repetition_type(optional ? parq::FieldRepetitionType::OPTIONAL : parq::FieldRepetitionType::REQUIRED);
    list_schema.__set_name(name);
    list_schema.__set_num_children(1);
    list_schema.__set_converted_type(parq::ConvertedType::LIST);
    list_schema.__isset.logicalType = true;
    list_schema.logicalType.__set_LIST({});
    if (column_field_ids)
    {
        auto it = column_field_ids->find(name);
        if (it != column_field_ids->end())
            list_schema.__set_field_id(static_cast<Int32>(it->second));
    }

    item_schema.__set_repetition_type(parq::FieldRepetitionType::REPEATED);
    item_schema.__set_name("list");
    item_schema.__set_num_children(1);

    std::array<std::string, 2> path_prefix = {list_schema.name, item_schema.name};
    size_t child_states_begin = states.size();

    /// Recurse. The element sits at its own dotted path, which no enclosing Nullable owns.
    IcebergOptionality child_optionality = iceberg_optionality;
    child_optionality.owned_by_enclosing_nullable = false;
    prepareColumnRecursive(
        nested_column,
        nested_type,
        "element",
        options,
        format_settings,
        states,
        schemas,
        buildSubFieldIds(column_field_ids, name),
        variant_type_hints,
        out_variant_type_hints,
        appendParquetPath(path, "element"),
        appendParquetPath(appendParquetPath(schema_path, "list"), "element"),
        out_variant_wrapper_paths,
        Nested::concatenateName(column_path, "element"),
        child_optionality,
        inside_variant,
        variant_binary_payload);

    /// Update repetition+definition levels and fully-qualified column names (x -> myarray.list.x).
    for (size_t i = child_states_begin; i < states.size(); ++i)
    {
        Strings & state_schema_path = states[i].column_chunk.meta_data.path_in_schema;
        state_schema_path.insert(state_schema_path.begin(), path_prefix.begin(), path_prefix.end());

        updateRepDefLevelsForArray(states[i], offsets);

        /// Strictly after updateRepDefLevelsForArray: it encodes an empty array as level 0, which
        /// under an OPTIONAL group would read back as a null array instead of an empty one.
        if (optional)
            updateDefLevelsForAlwaysPresentOptionalGroup(states[i]);
    }
}

void prepareColumnMap(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant, bool variant_binary_payload)
{
    const auto * column_map = assert_cast<const ColumnMap *>(column.get());
    const auto * column_array = &column_map->getNestedColumn();
    const auto & offsets = column_array->getOffsets();
    ColumnPtr column_tuple = column_array->getDataPtr();

    const auto * map_type = assert_cast<const DataTypeMap *>(type.get());

    /// Map is an array of tuples
    /// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps
    ///
    /// required group `name` (Map):
    ///   repeated group "key_value":
    ///     reqiured <...> "key"
    ///     <...> "value"

    const bool optional = iceberg_optionality.isOptional(column_path);

    auto & map_schema = schemas.emplace_back();
    map_schema.__set_repetition_type(optional ? parq::FieldRepetitionType::OPTIONAL : parq::FieldRepetitionType::REQUIRED);
    map_schema.__set_name(name);
    map_schema.__set_num_children(1);
    map_schema.__set_converted_type(parq::ConvertedType::MAP);
    map_schema.__set_logicalType({});
    map_schema.logicalType.__set_MAP({});
    if (column_field_ids)
    {
        auto it = column_field_ids->find(name);
        if (it != column_field_ids->end())
            map_schema.__set_field_id(static_cast<Int32>(it->second));
    }

    auto & kv_schema = schemas.emplace_back();
    kv_schema.__set_repetition_type(parq::FieldRepetitionType::REPEATED);
    kv_schema.__set_name("key_value");
    kv_schema.__set_num_children(2);
    kv_schema.__set_converted_type(parq::ConvertedType::MAP_KEY_VALUE);

    size_t child_states_begin = states.size();
    auto child_field_ids = buildSubFieldIds(column_field_ids, name);
    const auto * column_tuple_typed = assert_cast<const ColumnTuple *>(column_tuple.get());
    /// Key/value sit at their own dotted paths, which no enclosing Nullable owns. A map key is
    /// always required per the Iceberg spec, and the producer forces that, so the lookup declines it.
    IcebergOptionality child_optionality = iceberg_optionality;
    child_optionality.owned_by_enclosing_nullable = false;
    /// A map key must be required, so a `VARIANT` key is not shredded: a shredded `VARIANT` has an optional `value`.
    const auto & key_type = map_type->getKeyType();
    const auto * key_object_type = typeid_cast<const DataTypeObject *>(key_type.get());
    const bool key_is_variant = isDynamic(key_type) || (isVariant(key_type) && !key_type->getCustomName())
        || (options.output_json_as_variant && key_object_type && key_object_type->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON);
    if (key_is_variant)
    {
        if (isVariant(key_type))
            checkVariantMembersCanBeReadBack(assert_cast<const DataTypeVariant &>(*key_type), "key");
        prepareColumnVariant(
            column_tuple_typed->getColumnPtr(0),
            key_type,
            "key",
            options,
            format_settings,
            states,
            schemas,
            lookupLeafFieldId(child_field_ids, "key"),
            nullptr,
            nullptr,
            appendParquetPath(appendParquetPath(path, "key_value"), "key"),
            appendParquetPath(appendParquetPath(schema_path, "key_value"), "key"),
            out_variant_wrapper_paths,
            /*allow_shredding=*/ false);
    }
    else
    {
        prepareColumnRecursive(
            column_tuple_typed->getColumnPtr(0),
            map_type->getKeyType(),
            "key",
            options,
            format_settings,
            states,
            schemas,
            child_field_ids,
            variant_type_hints,
            out_variant_type_hints,
            appendParquetPath(appendParquetPath(path, "key_value"), "key"),
            appendParquetPath(appendParquetPath(schema_path, "key_value"), "key"),
            out_variant_wrapper_paths,
            Nested::concatenateName(column_path, "key"),
            child_optionality,
            inside_variant,
            variant_binary_payload);
    }
    prepareColumnRecursive(
        column_tuple_typed->getColumnPtr(1),
        map_type->getValueType(),
        "value",
        options,
        format_settings,
        states,
        schemas,
        child_field_ids,
        variant_type_hints,
        out_variant_type_hints,
        appendParquetPath(appendParquetPath(path, "key_value"), "value"),
        appendParquetPath(appendParquetPath(schema_path, "key_value"), "value"),
        out_variant_wrapper_paths,
        Nested::concatenateName(column_path, "value"),
        child_optionality,
        inside_variant,
        variant_binary_payload);

    for (size_t i = child_states_begin; i < states.size(); ++i)
    {
        Strings & state_schema_path = states[i].column_chunk.meta_data.path_in_schema;
        state_schema_path.insert(state_schema_path.begin(), "key_value");
        state_schema_path.insert(state_schema_path.begin(), name);

        updateRepDefLevelsForArray(states[i], offsets);

        /// Strictly after updateRepDefLevelsForArray, for the same reason as in prepareColumnArray.
        if (optional)
            updateDefLevelsForAlwaysPresentOptionalGroup(states[i]);
    }
}

/// Look up a leaf column's field id. Tolerates a missing name (returns nullopt) the same
/// way the composite tuple/array/map branches do: a nested sub-map built by buildSubFieldIds()
/// may legitimately omit some leaves. Must NOT use unordered_map::at(), which throws
/// std::out_of_range (not a DB::Exception) and escalates to a fatal abort.
std::optional<Int64> lookupLeafFieldId(
    const std::optional<ColumnNameToFieldId> & column_field_ids, const String & name)
{
    if (!column_field_ids)
        return std::nullopt;
    auto it = column_field_ids->find(name);
    if (it == column_field_ids->end())
        return std::nullopt;
    return it->second;
}

void prepareColumnRecursive(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates & states, SchemaElements & schemas, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, const String & path, const String & schema_path,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const String & column_path, const IcebergOptionality & iceberg_optionality,
    bool inside_variant, bool variant_binary_payload)
{
    checkStackSize();

    /// Remove const and sparse but leave LowCardinality as the encoder can directly use it for
    /// parquet dictionary-encoding.
    column = removeSpecialRepresentations(column)->convertToFullColumnIfConst();

    switch (type->getTypeId())
    {
        case TypeIndex::Nullable: prepareColumnNullable(column, type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths, column_path, iceberg_optionality, inside_variant, variant_binary_payload); break;
        case TypeIndex::Array: prepareColumnArray(column, type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths, column_path, iceberg_optionality, inside_variant, variant_binary_payload); break;
        case TypeIndex::Tuple: prepareColumnTuple(column, type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths, column_path, iceberg_optionality, inside_variant, variant_binary_payload); break;
        case TypeIndex::Map: prepareColumnMap(column, type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths, column_path, iceberg_optionality, inside_variant, variant_binary_payload); break;
        case TypeIndex::Object:
        {
            const auto * object_type = typeid_cast<const DataTypeObject *>(type.get());
            if (options.output_json_as_variant
                && object_type
                && object_type->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON)
            {
                prepareColumnVariant(column, type, name, options, format_settings, states, schemas, lookupLeafFieldId(column_field_ids, name), variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths);
            }
            else
            {
                preparePrimitiveColumn(column, type, name, options, states, schemas, lookupLeafFieldId(column_field_ids, name), column_path, iceberg_optionality, variant_binary_payload);
            }
            break;
        }
        case TypeIndex::Dynamic:
            prepareColumnVariant(column, type, name, options, format_settings, states, schemas, lookupLeafFieldId(column_field_ids, name), variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths,
                /*allow_shredding=*/ true, /*nullable_root=*/ !isVariantRootRequiredByIceberg(column_path, iceberg_optionality));
            break;
        case TypeIndex::Variant:
        {
            /// Custom-named `Variant` types (e.g. `Geometry`) keep their dedicated handling
            /// (`prepareGeoColumn`) or the previous unsupported-type error; only a plain
            /// `Variant(...)` is written as a `Parquet` `VARIANT`.
            if (type->getCustomName())
            {
                preparePrimitiveColumn(column, type, name, options, states, schemas, lookupLeafFieldId(column_field_ids, name), column_path, iceberg_optionality, variant_binary_payload);
            }
            else
            {
                checkVariantMembersCanBeReadBack(assert_cast<const DataTypeVariant &>(*type), name);
                prepareColumnVariant(column, type, name, options, format_settings, states, schemas, lookupLeafFieldId(column_field_ids, name), variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths,
                    /*allow_shredding=*/ true, /*nullable_root=*/ !isVariantRootRequiredByIceberg(column_path, iceberg_optionality));
            }
            break;
        }
        case TypeIndex::LowCardinality:
        {
            auto nested_type = assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType();
            if (nested_type->isNullable())
                prepareColumnNullable(
                    column->convertToFullColumnIfLowCardinality(), nested_type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, path, schema_path, out_variant_wrapper_paths, column_path, iceberg_optionality, inside_variant, variant_binary_payload);
            else
                /// Use nested data type, but keep ColumnLowCardinality. The encoder can deal with it.
                preparePrimitiveColumn(
                    column, nested_type, name, options, states, schemas, lookupLeafFieldId(column_field_ids, name), column_path,
                    iceberg_optionality, variant_binary_payload);
            break;
        }
        default:
            preparePrimitiveColumn(
                column, type, name, options, states, schemas, lookupLeafFieldId(column_field_ids, name), column_path,
                iceberg_optionality, variant_binary_payload);
            break;
    }
}

void analyzeVariantColumnTypesRecursive(
    ColumnPtr column,
    DataTypePtr type,
    const WriteOptions & options,
    const FormatSettings & format_settings,
    VariantWriteAnalysisMap & out_variant_analysis,
    const String & path)
{
    column = column->convertToFullColumnIfReplicated()->convertToFullColumnIfSparse()->convertToFullColumnIfConst();

    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
        {
            const auto * column_nullable = assert_cast<const ColumnNullable *>(column.get());
            auto nested_type = assert_cast<const DataTypeNullable &>(*type).getNestedType();
            analyzeVariantColumnTypesRecursive(column_nullable->getNestedColumnPtr(), nested_type, options, format_settings, out_variant_analysis, path);
            break;
        }
        case TypeIndex::Array:
        {
            const auto * column_array = assert_cast<const ColumnArray *>(column.get());
            auto nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            analyzeVariantColumnTypesRecursive(column_array->getDataPtr(), nested_type, options, format_settings, out_variant_analysis, appendParquetPath(path, "element"));
            break;
        }
        case TypeIndex::Tuple:
        {
            const auto * column_tuple = assert_cast<const ColumnTuple *>(column.get());
            const auto * type_tuple = assert_cast<const DataTypeTuple *>(type.get());
            for (size_t i = 0; i < type_tuple->getElements().size(); ++i)
            {
                analyzeVariantColumnTypesRecursive(
                    column_tuple->getColumnPtr(i),
                    type_tuple->getElement(i),
                    options,
                    format_settings,
                    out_variant_analysis,
                    appendParquetPath(path, type_tuple->getNameByPosition(i + 1)));
            }
            break;
        }
        case TypeIndex::Map:
        {
            const auto * column_map = assert_cast<const ColumnMap *>(column.get());
            const auto * map_type = assert_cast<const DataTypeMap *>(type.get());
            DataTypePtr tuple_type = make_intrusive<DataTypeTuple>(map_type->getKeyValueTypes(), Strings{"key", "value"});
            analyzeVariantColumnTypesRecursive(
                column_map->getNestedColumn().getDataPtr(),
                tuple_type,
                options,
                format_settings,
                out_variant_analysis,
                appendParquetPath(path, "key_value"));
            break;
        }
        case TypeIndex::Object:
        {
            const auto * object_type = typeid_cast<const DataTypeObject *>(type.get());
            if (options.output_json_as_variant && object_type && object_type->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON)
                analyzeVariantColumnForWrite(*column, type, format_settings, out_variant_analysis[path]);
            break;
        }
        case TypeIndex::Dynamic:
            analyzeVariantColumnForWrite(*column, type, format_settings, out_variant_analysis[path]);
            break;
        case TypeIndex::Variant:
            /// Only a plain `Variant(...)` is written as a `Parquet` `VARIANT`; custom-named
            /// `Variant` types (e.g. `Geometry`) never reach the `VARIANT` write path.
            if (!type->getCustomName())
                analyzeVariantColumnForWrite(*column, type, format_settings, out_variant_analysis[path]);
            break;
        case TypeIndex::LowCardinality:
        {
            auto nested_type = assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType();
            analyzeVariantColumnTypesRecursive(column->convertToFullColumnIfLowCardinality(), nested_type, options, format_settings, out_variant_analysis, path);
            break;
        }
        default:
            break;
    }
}

}

DataTypePtr getDeclaredVariantShreddedTypeForParquetWrite(const DataTypePtr & type, const FormatSettings & format_settings)
{
    return getDeclaredVariantShreddedTypeForParquetWriteImpl(type, format_settings);
}

bool variantWriteRequiresFileLevelAnalysis(const DataTypePtr & type, bool output_json_as_variant)
{
    DataTypePtr normalized_type = unwrapVariantTypeHint(type);
    if (!normalized_type)
        return false;

    if (typeid_cast<const DataTypeDynamic *>(normalized_type.get()))
        return true;

    /// A plain `Variant(...)` is written as a `Parquet` `VARIANT` with an inferred shredded type,
    /// which requires seeing all rows. Custom-named `Variant` types (e.g. `Geometry`) never take
    /// the `VARIANT` write path.
    if (normalized_type->getTypeId() == TypeIndex::Variant)
        return !normalized_type->getCustomName();

    if (const auto * object_type = typeid_cast<const DataTypeObject *>(normalized_type.get()))
    {
        if (!output_json_as_variant || object_type->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON)
            return false;

        if (object_type->getMaxDynamicPaths() > 0)
            return true;

        for (const auto & [_, path_type] : object_type->getTypedPaths())
        {
            if (variantWriteRequiresFileLevelAnalysis(path_type, output_json_as_variant))
                return true;
        }

        return false;
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(normalized_type.get()))
        return variantWriteRequiresFileLevelAnalysis(array_type->getNestedType(), output_json_as_variant);

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(normalized_type.get()))
    {
        for (const auto & element : tuple_type->getElements())
        {
            if (variantWriteRequiresFileLevelAnalysis(element, output_json_as_variant))
                return true;
        }

        return false;
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(normalized_type.get()))
    {
        return variantWriteRequiresFileLevelAnalysis(map_type->getKeyType(), output_json_as_variant)
            || variantWriteRequiresFileLevelAnalysis(map_type->getValueType(), output_json_as_variant);
    }

    return false;
}

bool IcebergOptionality::isLocalTimestamp(const String & path) const
{
    return mapper && mapper->isLocalTimestampPath(path);
}

bool IcebergOptionality::isOptional(const String & path) const
{
    /// No mapper, or a mapper that carries only field ids / string paths: keep today's behavior.
    /// This fallback is load-bearing, not defensive: Iceberg position-delete writes build such a
    /// mapper (Mutations.cpp) and must keep emitting required containers.
    if (!mapper || !mapper->hasIcebergRequiredInfo())
        return false;
    /// An enclosing Nullable already supplies the OPTIONAL level for this same path.
    if (owned_by_enclosing_nullable)
        return false;
    return mapper->isIcebergOptionalPath(path);
}

SchemaElements convertSchema(
    const Block & sample,
    const WriteOptions & options,
    const FormatSettings & format_settings,
    const std::optional<ColumnNameToFieldId> & column_field_ids,
    VariantWrapperPaths * out_variant_wrapper_paths,
    const IcebergOptionality & iceberg_optionality)
{
    SchemaElements schema;
    auto & root = schema.emplace_back();
    root.__set_name("schema");
    root.__set_num_children(static_cast<Int32>(sample.columns()));

    for (const auto & c : sample)
    {
        /// The field-id map is supplied only on the Iceberg write path. Validate the whole nested
        /// tree (not just top-level names): every logical field must have a field id, else the block
        /// and the sink's latest schema disagree and the footer would silently mismatch its manifest.
        if (column_field_ids)
            validateIcebergFieldIds(c.type, c.name, *column_field_ids);

        prepareColumnForWrite(c.column, c.type, c.name, options, format_settings, nullptr, &schema, column_field_ids, nullptr, nullptr, out_variant_wrapper_paths, iceberg_optionality);
    }

    return schema;
}

/// Returns true if the column is a geo column and was converted to WKB.
static bool prepareGeoColumn(ColumnPtr & column, DataTypePtr & type)
{
    if (!type->getCustomName())
        return false;

    /// The conversions below cast the column to its concrete type, which a constant column is not
    /// (e.g. `SELECT readWKT(...) FORMAT Parquet`). Materialize it.
    column = removeSpecialRepresentations(column)->convertToFullColumnIfConst();

    if (type->getCustomName()->getName() == "Geometry")
    {
        const auto & col_variant = assert_cast<const ColumnVariant &>(*column);
        const auto & variant_type = assert_cast<const DataTypeVariant &>(*type);
        const auto & variants = variant_type.getVariants();

        VectorWithMemoryTracking<std::shared_ptr<IWKBTransform>> transforms(variants.size());
        for (size_t i = 0; i < variants.size(); ++i)
        {
            const auto & variant_name = variants[i]->getCustomName() ? variants[i]->getCustomName()->getName() : variants[i]->getName();
            if (variant_name == WKBPointTransform::name)
                transforms[i] = std::make_shared<WKBPointTransform>();
            else if (variant_name == WKBMultiPointTransform::name)
                transforms[i] = std::make_shared<WKBMultiPointTransform>();
            else if (variant_name == WKBLineStringTransform::name || variant_name == "Ring")
                transforms[i] = std::make_shared<WKBLineStringTransform>();
            else if (variant_name == WKBPolygonTransform::name)
                transforms[i] = std::make_shared<WKBPolygonTransform>();
            else if (variant_name == WKBMultiLineStringTransform::name)
                transforms[i] = std::make_shared<WKBMultiLineStringTransform>();
            else if (variant_name == WKBMultiPolygonTransform::name)
                transforms[i] = std::make_shared<WKBMultiPolygonTransform>();
            else if (variant_name == WKBGeometryCollectionTransform::name)
                transforms[i] = std::make_shared<WKBGeometryCollectionTransform>();
        }

        auto result = ColumnString::create();
        auto null_map = ColumnUInt8::create();
        result->reserve(col_variant.size());
        null_map->reserve(col_variant.size());
        for (size_t i = 0; i < col_variant.size(); ++i)
        {
            const auto local_discriminator = col_variant.localDiscriminatorAt(i);
            if (local_discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            {
                result->insertDefault();
                null_map->insertValue(1);
                continue;
            }
            const auto global_discriminator = col_variant.globalDiscriminatorAt(i);
            if (!transforms[global_discriminator])
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot encode Geometry sub-type '{}' as WKB",
                    variants[global_discriminator]->getName());
            const auto & sub_column = col_variant.getVariantByLocalDiscriminator(local_discriminator);
            result->insert(transforms[global_discriminator]->dumpObject(sub_column, col_variant.offsetAt(i)));
            null_map->insertValue(0);
        }
        column = ColumnNullable::create(std::move(result), std::move(null_map));
        type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());
        return true;
    }

    std::shared_ptr<IWKBTransform> transform;
    if (type->getCustomName()->getName() == WKBPointTransform::name)
        transform = std::make_shared<WKBPointTransform>();
    if (type->getCustomName()->getName() == WKBMultiPointTransform::name)
        transform = std::make_shared<WKBMultiPointTransform>();
    if (type->getCustomName()->getName() == WKBLineStringTransform::name)
        transform = std::make_shared<WKBLineStringTransform>();
    if (type->getCustomName()->getName() == WKBPolygonTransform::name)
        transform = std::make_shared<WKBPolygonTransform>();
    if (type->getCustomName()->getName() == WKBMultiLineStringTransform::name)
        transform = std::make_shared<WKBMultiLineStringTransform>();
    if (type->getCustomName()->getName() == WKBMultiPolygonTransform::name)
        transform = std::make_shared<WKBMultiPolygonTransform>();
    if (type->getCustomName()->getName() == WKBGeometryCollectionTransform::name)
        transform = std::make_shared<WKBGeometryCollectionTransform>();

    if (!transform)
        return false;

    auto transformed_column = ColumnString::create();
    for (size_t i = 0; i < column->size(); ++i)
    {
        auto transformed_field = transform->dumpObject(*column, i);
        transformed_column->insert(transformed_field);
    }
    column = std::move(transformed_column);
    type = make_intrusive<DataTypeString>();
    return true;
}

void prepareColumnForWrite(
    ColumnPtr column, DataTypePtr type, const std::string & name, const WriteOptions & options, const FormatSettings & format_settings,
    ColumnChunkWriteStates * out_columns_to_write, SchemaElements * out_schema, const std::optional<ColumnNameToFieldId> & column_field_ids,
    const VariantWriteTypeHints * variant_type_hints, VariantWriteTypeHints * out_variant_type_hints, VariantWrapperPaths * out_variant_wrapper_paths,
    const IcebergOptionality & iceberg_optionality)
{
    if (column->empty() && out_columns_to_write != nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty column passed to Parquet encoder");

    ColumnChunkWriteStates states;
    SchemaElements schemas;
    bool is_wkb = false;
    if (options.write_geometadata)
        is_wkb = prepareGeoColumn(column, type);
    prepareColumnRecursive(column, type, name, options, format_settings, states, schemas, column_field_ids, variant_type_hints, out_variant_type_hints, name, name, out_variant_wrapper_paths, name, iceberg_optionality);

    if (is_wkb)
    {
        /// The WKB column is a single `BYTE_ARRAY` leaf (`String` or `Nullable(String)`). WKB is binary, so it must not
        /// keep the `STRING` annotation that `output_format_parquet_string_as_string` puts on a `String` column.
        if (schemas.size() != 1 || schemas[0].type != parq::Type::BYTE_ARRAY)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Parquet schema for geo column '{}'", name);
        schemas[0].__isset.logicalType = false;
        schemas[0].__isset.converted_type = false;
        if (options.write_geometry_logical_type)
        {
            /// `GEOMETRY` with the default CRS (`OGC:CRS84`, i.e. longitude/latitude) has no `ConvertedType` counterpart.
            parq::LogicalType logical_type;
            logical_type.__set_GEOMETRY({});
            schemas[0].__set_logicalType(logical_type);
            for (auto & s : states)
                s.is_geometry = true;
        }
    }

    if (out_columns_to_write)
        for (auto & s : states)
            out_columns_to_write->push_back(std::move(s));
    if (out_schema)
        out_schema->insert(out_schema->end(), schemas.begin(), schemas.end());

    if (column->empty())
        states.clear();
}

void analyzeVariantColumnTypesForWrite(
    ColumnPtr column,
    DataTypePtr type,
    const WriteOptions & options,
    const FormatSettings & format_settings,
    VariantWriteAnalysisMap & out_variant_analysis,
    const String & path)
{
    if (column->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty column passed to `Parquet` `VARIANT` analyzer");

    analyzeVariantColumnTypesRecursive(std::move(column), std::move(type), options, format_settings, out_variant_analysis, path);
}

}
