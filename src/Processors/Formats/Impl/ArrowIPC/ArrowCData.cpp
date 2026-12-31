#include <Processors/Formats/Impl/ArrowIPC/ArrowCData.h>

#if USE_ARROW

#include <Processors/Formats/Impl/ArrowIPC/RecordBatchEncoder.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Formats/FormatSettings.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Common/PODArray.h>
#include <IO/BufferWithOwnMemory.h>

#include <cctype>
#include <charconv>
#include <memory>
#include <string>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace DB::ArrowIPC
{

namespace
{

/// The settings the export encodes with: dictionaries live in separate IPC batches, which a C array does not have,
/// so `LowCardinality` columns are exported as their plain values; and the buffers of a C array are not compressed.
FormatSettings exportSettings(const FormatSettings & settings)
{
    FormatSettings result = settings;
    result.arrow.low_cardinality_as_dictionary = false;
    result.arrow.output_compression_method = FormatSettings::ArrowCompression::NONE;
    return result;
}

ArrowIPC::ArrowSchema buildSchema(const Names & names, const DataTypes & types, const FormatSettings & settings)
{
    flatbuffers::FlatBufferBuilder builder;
    buildSchemaMessage(builder, names, types, settings);
    const auto * message = flatbuf::GetMessage(builder.GetBufferPointer());
    return parseSchema(*message->header_as_Schema(), message->version());
}

/// Arrow C format string of a field: https://arrow.apache.org/docs/format/CDataInterface.html#data-type-description-format-strings
std::string formatString(const ArrowField & field)
{
    if (field.dictionary)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Dictionary-encoded field '{}' cannot be exported to the Arrow C data interface", field.name);

    const ArrowType & type = field.type;
    auto time_unit = [&](int unit) -> char
    {
        switch (unit)
        {
            case flatbuf::TimeUnit_SECOND: return 's';
            case flatbuf::TimeUnit_MILLISECOND: return 'm';
            case flatbuf::TimeUnit_MICROSECOND: return 'u';
            case flatbuf::TimeUnit_NANOSECOND: return 'n';
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Arrow time unit {}", unit);
        }
    };

    switch (type.kind)
    {
        case TypeKind::Null: return "n";
        case TypeKind::Bool: return "b";
        case TypeKind::Int:
            switch (type.bit_width)
            {
                case 8: return type.is_signed ? "c" : "C";
                case 16: return type.is_signed ? "s" : "S";
                case 32: return type.is_signed ? "i" : "I";
                case 64: return type.is_signed ? "l" : "L";
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Arrow integer bit width {}", type.bit_width);
            }
        case TypeKind::FloatingPoint:
            switch (type.float_precision)
            {
                case flatbuf::Precision_HALF: return "e";
                case flatbuf::Precision_SINGLE: return "f";
                case flatbuf::Precision_DOUBLE: return "g";
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Arrow floating point precision {}", type.float_precision);
            }
        case TypeKind::Decimal:
            if (type.decimal_bit_width == 128)
                return fmt::format("d:{},{}", type.precision, type.scale);
            return fmt::format("d:{},{},{}", type.precision, type.scale, type.decimal_bit_width);
        case TypeKind::Date:
            return type.unit == flatbuf::DateUnit_DAY ? "tdD" : "tdm";
        case TypeKind::Time:
            return std::string("tt") + time_unit(type.unit);
        case TypeKind::Timestamp:
            return std::string("ts") + time_unit(type.unit) + ":" + type.timezone;
        case TypeKind::Duration:
            return std::string("tD") + time_unit(type.unit);
        case TypeKind::Interval:
            switch (type.unit)
            {
                case flatbuf::IntervalUnit_YEAR_MONTH: return "tiM";
                case flatbuf::IntervalUnit_DAY_TIME: return "tiD";
                case flatbuf::IntervalUnit_MONTH_DAY_NANO: return "tin";
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Arrow interval unit {}", type.unit);
            }
        case TypeKind::Utf8: return "u";
        case TypeKind::LargeUtf8: return "U";
        case TypeKind::Binary: return "z";
        case TypeKind::LargeBinary: return "Z";
        case TypeKind::BinaryView: return "vz";
        case TypeKind::Utf8View: return "vu";
        case TypeKind::FixedSizeBinary: return fmt::format("w:{}", type.byte_width);
        case TypeKind::List: return "+l";
        case TypeKind::LargeList: return "+L";
        case TypeKind::FixedSizeList: return fmt::format("+w:{}", type.list_size);
        case TypeKind::ListView: return "+vl";
        case TypeKind::LargeListView: return "+vL";
        case TypeKind::Struct: return "+s";
        case TypeKind::Map: return "+m";
        case TypeKind::RunEndEncoded: return "+r";
        case TypeKind::Union:
        {
            std::string result = type.union_mode == flatbuf::UnionMode_Dense ? "+ud:" : "+us:";
            for (size_t i = 0; i < type.children.size(); ++i)
            {
                if (i)
                    result += ',';
                result += std::to_string(type.union_type_ids.empty() ? static_cast<int>(i) : type.union_type_ids[i]);
            }
            return result;
        }
        case TypeKind::Unsupported:
            break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Arrow type {} of field '{}' cannot be exported to the Arrow C data interface",
        type.unsupported_type_name, field.name);
}

/// Key-value metadata in the binary layout of the C data interface: the number of pairs, then the length and
/// the bytes of each key and value, all lengths being native-endian int32.
std::string encodeMetadata(const KeyValueMetadata & metadata)
{
    std::string result;
    if (metadata.empty())
        return result;
    auto append_int32 = [&](size_t value)
    {
        const auto v = static_cast<int32_t>(value);
        result.append(reinterpret_cast<const char *>(&v), sizeof(v));
    };
    append_int32(metadata.size());
    for (const auto & [key, value] : metadata)
    {
        append_int32(key.size());
        result += key;
        append_int32(value.size());
        result += value;
    }
    return result;
}

struct ExportedSchema
{
    std::string format;
    std::string name;
    std::string metadata;
    /// A consumer may move a child out, leaving it released here; the children still owned are released with the parent.
    VectorWithMemoryTracking<std::unique_ptr<::ArrowSchema>> children;
    VectorWithMemoryTracking<::ArrowSchema *> children_pointers;

    ~ExportedSchema()
    {
        for (auto & child : children)
        {
            if (child->release)
                child->release(child.get());
        }
    }
};

void releaseSchema(::ArrowSchema * schema)
{
    if (!schema || !schema->release)
        return;
    delete static_cast<ExportedSchema *>(schema->private_data);
    schema->release = nullptr;
}

void fillSchema(
    ::ArrowSchema & out, std::string format, const std::string & name, bool nullable, const KeyValueMetadata & metadata,
    const ArrowFields & children)
{
    auto exported = std::make_unique<ExportedSchema>();
    exported->format = std::move(format);
    exported->name = name;
    exported->metadata = encodeMetadata(metadata);
    exported->children.reserve(children.size());
    for (const auto & child : children)
    {
        /// The child is owned by `exported` before it is filled, so it is released if anything below throws.
        /// A throwing `fillSchema` leaves it unreleasable (`release` is set last), which the destructor skips.
        exported->children.push_back(std::make_unique<::ArrowSchema>());
        auto & child_schema = *exported->children.back();
        child_schema = {};
        fillSchema(child_schema, formatString(child), child.name, child.nullable, child.custom_metadata, child.type.children);
    }
    for (auto & child : exported->children)
        exported->children_pointers.push_back(child.get());

    out.format = exported->format.c_str();
    out.name = exported->name.c_str();
    out.metadata = exported->metadata.empty() ? nullptr : exported->metadata.data();
    out.flags = nullable ? ARROW_FLAG_NULLABLE : 0;
    out.n_children = static_cast<int64_t>(exported->children_pointers.size());
    out.children = exported->children_pointers.empty() ? nullptr : exported->children_pointers.data();
    out.dictionary = nullptr;
    out.release = releaseSchema;
    out.private_data = exported.release();
}

/// A buffer of zeros that zero-length buffers point to: consumers may read the first offset of an empty
/// offsets buffer, and some reject null pointers for buffers other than the validity bitmap.
alignas(64) const char zero_buffer[64] = {};

struct ExportedArray
{
    /// The body of the encoded record batch, shared by all arrays of the tree.
    std::shared_ptr<const PODArray<char>> body;
    VectorWithMemoryTracking<const void *> buffers;
    /// A consumer may move a child out, leaving it released here; the children still owned are released with the parent.
    VectorWithMemoryTracking<std::unique_ptr<::ArrowArray>> children;
    VectorWithMemoryTracking<::ArrowArray *> children_pointers;
    /// Copies of the buffers of the body that are not aligned enough, see `ArrayBuilder::nextBuffer`.
    VectorWithMemoryTracking<Memory<>> aligned_copies;

    ~ExportedArray()
    {
        for (auto & child : children)
        {
            if (child->release)
                child->release(child.get());
        }
    }
};

void releaseArray(::ArrowArray * array)
{
    if (!array || !array->release)
        return;
    delete static_cast<ExportedArray *>(array->private_data);
    array->release = nullptr;
}

/// Builds C arrays from the pre-ordered nodes and buffers of an encoded record batch, walking the fields in
/// the order `RecordBatchDecoder::advanceField` consumes them. The encoder writes no view types, which are
/// the only ones whose C layout differs from the IPC one (a trailing buffer of the variadic buffer sizes).
class ArrayBuilder
{
public:
    ArrayBuilder(const RecordBatchEncoder::EncodedBatch & batch_, std::shared_ptr<const PODArray<char>> body_)
        : batch(batch_), body(std::move(body_))
    {
    }

    void build(const ArrowField & field, ::ArrowArray & out)
    {
        if (field.dictionary)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Dictionary-encoded field '{}' cannot be exported to the Arrow C data interface", field.name);

        const auto & node = nextNode();
        auto exported = std::make_unique<ExportedArray>();
        exported->body = body;
        const ArrowType & type = field.type;

        auto add_children = [&](const ArrowFields & children)
        {
            for (const auto & child : children)
            {
                /// The child is owned by `exported` before it is built, so it is released if anything later throws.
                exported->children.push_back(std::make_unique<::ArrowArray>());
                auto & child_array = *exported->children.back();
                child_array = {};
                build(child, child_array);
            }
        };

        switch (type.kind)
        {
            case TypeKind::Null:
                break;
            case TypeKind::RunEndEncoded:
                add_children(type.children);
                break;
            case TypeKind::Union:
                exported->buffers.push_back(nextBuffer(*exported, false));
                if (type.union_mode == flatbuf::UnionMode_Dense)
                    exported->buffers.push_back(nextBuffer(*exported, false));
                add_children(type.children);
                break;
            default:
            {
                exported->buffers.push_back(nextBuffer(*exported, /* is_validity */ true));
                switch (type.kind)
                {
                    case TypeKind::Int:
                    case TypeKind::FloatingPoint:
                    case TypeKind::Bool:
                    case TypeKind::Decimal:
                    case TypeKind::Date:
                    case TypeKind::Time:
                    case TypeKind::Timestamp:
                    case TypeKind::Duration:
                    case TypeKind::Interval:
                    case TypeKind::FixedSizeBinary:
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        break;
                    case TypeKind::Utf8:
                    case TypeKind::LargeUtf8:
                    case TypeKind::Binary:
                    case TypeKind::LargeBinary:
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        break;
                    case TypeKind::List:
                    case TypeKind::LargeList:
                    case TypeKind::Map:
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        add_children(type.children);
                        break;
                    case TypeKind::ListView:
                    case TypeKind::LargeListView:
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        exported->buffers.push_back(nextBuffer(*exported, false));
                        add_children(type.children);
                        break;
                    case TypeKind::FixedSizeList:
                    case TypeKind::Struct:
                        add_children(type.children);
                        break;
                    default:
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Arrow field '{}' cannot be exported to the Arrow C data interface", field.name);
                }
                /// The validity bitmap may be null only when there are no nulls.
                if (node.null_count() == 0)
                    exported->buffers[0] = nullptr;
                break;
            }
        }

        for (auto & child : exported->children)
            exported->children_pointers.push_back(child.get());

        out.length = node.length();
        out.null_count = node.null_count();
        out.offset = 0;
        out.n_buffers = static_cast<int64_t>(exported->buffers.size());
        out.n_children = static_cast<int64_t>(exported->children_pointers.size());
        out.buffers = exported->buffers.empty() ? nullptr : exported->buffers.data();
        out.children = exported->children_pointers.empty() ? nullptr : exported->children_pointers.data();
        out.dictionary = nullptr;
        out.release = releaseArray;
        out.private_data = exported.release();
    }

    void finish() const
    {
        if (node_index != batch.nodes.size() || buffer_index != batch.buffers.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Exported {} of {} Arrow nodes and {} of {} buffers",
                node_index, batch.nodes.size(), buffer_index, batch.buffers.size());
    }

private:
    const flatbuf::FieldNode & nextNode()
    {
        if (node_index >= batch.nodes.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The encoded Arrow record batch has fewer nodes than its schema");
        const flatbuf::FieldNode & node = batch.nodes[node_index];
        ++node_index;
        return node;
    }

    /// The IPC format aligns the buffers of the body to 8 bytes, but a consumer may need the alignment of the values
    /// (arrow-rs checks it, and its 128-bit integers are aligned to 16 bytes): a buffer that is not aligned to 16
    /// bytes is copied.
    const void * nextBuffer(ExportedArray & exported, bool is_validity)
    {
        if (buffer_index >= batch.buffers.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The encoded Arrow record batch has fewer buffers than its schema");
        const auto & buffer = batch.buffers[buffer_index];
        ++buffer_index;
        if (buffer.length() == 0)
            return is_validity ? nullptr : zero_buffer;
        const char * data = body->data() + buffer.offset();
        if (reinterpret_cast<uintptr_t>(data) % 16 == 0)
            return data;
        /// A small allocation is aligned only to its size (8 bytes for an 8-byte buffer), so ask for the alignment.
        auto & copy = exported.aligned_copies.emplace_back(static_cast<size_t>(buffer.length()), /* alignment */ 16);
        memcpy(copy.data(), data, copy.size());
        chassert(reinterpret_cast<uintptr_t>(copy.data()) % 16 == 0);
        return copy.data();
    }

    const RecordBatchEncoder::EncodedBatch & batch;
    std::shared_ptr<const PODArray<char>> body;
    size_t node_index = 0;
    size_t buffer_index = 0;
};

Names columnNames(size_t count)
{
    /// The names are not part of the exported array; they only have to make a valid schema to encode with.
    Names names;
    names.reserve(count);
    for (size_t i = 0; i < count; ++i)
        names.push_back(fmt::format("c{}", i));
    return names;
}

}

void exportSchemaToC(const Names & names, const DataTypes & types, const FormatSettings & settings, ::ArrowSchema & out)
{
    const auto schema = buildSchema(names, types, exportSettings(settings));
    fillSchema(out, "+s", "", /* nullable */ false, schema.custom_metadata, schema.fields);
}

void exportRecordBatchToC(
    const Columns & columns,
    const DataTypes & types,
    const FormatSettings & settings,
    size_t begin,
    size_t end,
    ::ArrowArray & out)
{
    if (columns.size() != types.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Exporting {} columns with {} types", columns.size(), types.size());

    const auto export_settings = exportSettings(settings);
    const auto schema = buildSchema(columnNames(columns.size()), types, export_settings);

    /// The C data interface is in the byte order of the host.
    RecordBatchEncoder encoder(export_settings, std::endian::native);
    auto batch = encoder.encode(columns, types, begin, end);
    if (batch.codec)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The Arrow record batch to export to the C data interface is compressed");
    auto body = std::make_shared<const PODArray<char>>(std::move(batch.body));

    ArrayBuilder builder(batch, body);
    auto exported = std::make_unique<ExportedArray>();
    exported->body = body;
    exported->buffers.push_back(nullptr);
    for (const auto & field : schema.fields)
    {
        /// The child is owned by `exported` before it is built, so it is released if anything later throws.
        exported->children.push_back(std::make_unique<::ArrowArray>());
        auto & child = *exported->children.back();
        child = {};
        builder.build(field, child);
    }
    builder.finish();
    for (auto & child : exported->children)
        exported->children_pointers.push_back(child.get());

    out.length = batch.num_rows;
    out.null_count = 0;
    out.offset = 0;
    out.n_buffers = 1;
    out.n_children = static_cast<int64_t>(exported->children_pointers.size());
    out.buffers = exported->buffers.data();
    out.children = exported->children_pointers.empty() ? nullptr : exported->children_pointers.data();
    out.dictionary = nullptr;
    out.release = releaseArray;
    out.private_data = exported.release();
}

namespace
{

[[noreturn]] void throwBadSchema(const String & message)
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Arrow C data interface schema: {}", message);
}

int parseInt(std::string_view s, std::string_view format)
{
    int value = 0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
    if (ec != std::errc() || ptr != s.data() + s.size())
        throwBadSchema(fmt::format("cannot parse the number '{}' in the format string '{}'", s, format));
    return value;
}

std::optional<flatbuf::TimeUnit> parseTimeUnit(char c)
{
    switch (c)
    {
        case 's': return flatbuf::TimeUnit_SECOND;
        case 'm': return flatbuf::TimeUnit_MILLISECOND;
        case 'u': return flatbuf::TimeUnit_MICROSECOND;
        case 'n': return flatbuf::TimeUnit_NANOSECOND;
        default: return std::nullopt;
    }
}

/// Builds the IPC `Field` that the native schema parser understands from a C schema, recursively.
flatbuffers::Offset<flatbuf::Field> buildFieldFromC(flatbuffers::FlatBufferBuilder & b, const ::ArrowSchema & schema, size_t depth)
{
    if (depth > 256)
        throwBadSchema("the schema is nested too deeply");
    if (!schema.format)
        throwBadSchema("a field has no format");

    const ::ArrowSchema & value_schema = schema.dictionary ? *schema.dictionary : schema;
    if (!value_schema.format)
        throwBadSchema("a dictionary has no format");
    const std::string_view format = value_schema.format;

    std::vector<flatbuffers::Offset<flatbuf::Field>> children; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- FlatBuffers builds vectors from std::vector
    if (value_schema.n_children < 0 || (value_schema.n_children > 0 && !value_schema.children))
        throwBadSchema(fmt::format("the field of format '{}' has invalid children", format));
    for (int64_t i = 0; i < value_schema.n_children; ++i)
    {
        if (!value_schema.children[i])
            throwBadSchema(fmt::format("the field of format '{}' has a null child", format));
        children.push_back(buildFieldFromC(b, *value_schema.children[i], depth + 1));
    }

    flatbuf::Type type_type = flatbuf::Type_NONE;
    flatbuffers::Offset<void> type;
    auto set = [&](flatbuf::Type t, flatbuffers::Offset<void> value)
    {
        type_type = t;
        type = value;
    };
    auto unsupported = [&]() { throwBadSchema(fmt::format("unsupported format string '{}'", format)); };

    if (format.size() == 1)
    {
        switch (format[0])
        {
            case 'n': set(flatbuf::Type_Null, flatbuf::CreateNull(b).Union()); break;
            case 'b': set(flatbuf::Type_Bool, flatbuf::CreateBool(b).Union()); break;
            case 'c': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 8, true).Union()); break;
            case 'C': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 8, false).Union()); break;
            case 's': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 16, true).Union()); break;
            case 'S': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 16, false).Union()); break;
            case 'i': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 32, true).Union()); break;
            case 'I': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 32, false).Union()); break;
            case 'l': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 64, true).Union()); break;
            case 'L': set(flatbuf::Type_Int, flatbuf::CreateInt(b, 64, false).Union()); break;
            case 'e': set(flatbuf::Type_FloatingPoint, flatbuf::CreateFloatingPoint(b, flatbuf::Precision_HALF).Union()); break;
            case 'f': set(flatbuf::Type_FloatingPoint, flatbuf::CreateFloatingPoint(b, flatbuf::Precision_SINGLE).Union()); break;
            case 'g': set(flatbuf::Type_FloatingPoint, flatbuf::CreateFloatingPoint(b, flatbuf::Precision_DOUBLE).Union()); break;
            case 'z': set(flatbuf::Type_Binary, flatbuf::CreateBinary(b).Union()); break;
            case 'Z': set(flatbuf::Type_LargeBinary, flatbuf::CreateLargeBinary(b).Union()); break;
            case 'u': set(flatbuf::Type_Utf8, flatbuf::CreateUtf8(b).Union()); break;
            case 'U': set(flatbuf::Type_LargeUtf8, flatbuf::CreateLargeUtf8(b).Union()); break;
            default: unsupported();
        }
    }
    else if (format == "vz")
        set(flatbuf::Type_BinaryView, flatbuf::CreateBinaryView(b).Union());
    else if (format == "vu")
        set(flatbuf::Type_Utf8View, flatbuf::CreateUtf8View(b).Union());
    else if (format.starts_with("d:"))
    {
        /// "d:precision,scale[,bitWidth]"
        const auto args = format.substr(2);
        const size_t comma = args.find(',');
        if (comma == std::string_view::npos)
            unsupported();
        const int precision = parseInt(args.substr(0, comma), format);
        auto rest = args.substr(comma + 1);
        int bit_width = 128;
        const size_t second_comma = rest.find(',');
        if (second_comma != std::string_view::npos)
        {
            bit_width = parseInt(rest.substr(second_comma + 1), format);
            rest = rest.substr(0, second_comma);
        }
        const int scale = parseInt(rest, format);
        set(flatbuf::Type_Decimal, flatbuf::CreateDecimal(b, precision, scale, bit_width).Union());
    }
    else if (format.starts_with("w:"))
        set(flatbuf::Type_FixedSizeBinary, flatbuf::CreateFixedSizeBinary(b, parseInt(format.substr(2), format)).Union());
    else if (format == "tdD")
        set(flatbuf::Type_Date, flatbuf::CreateDate(b, flatbuf::DateUnit_DAY).Union());
    else if (format == "tdm")
        set(flatbuf::Type_Date, flatbuf::CreateDate(b, flatbuf::DateUnit_MILLISECOND).Union());
    else if (format.size() == 3 && format.starts_with("tt"))
    {
        const auto unit = parseTimeUnit(format[2]);
        if (!unit)
            unsupported();
        const int bit_width = (*unit == flatbuf::TimeUnit_SECOND || *unit == flatbuf::TimeUnit_MILLISECOND) ? 32 : 64;
        set(flatbuf::Type_Time, flatbuf::CreateTime(b, *unit, bit_width).Union());
    }
    else if (format.size() >= 4 && format.starts_with("ts") && format[3] == ':')
    {
        const auto unit = parseTimeUnit(format[2]);
        if (!unit)
            unsupported();
        const auto timezone = format.substr(4);
        const auto timezone_offset = timezone.empty() ? 0 : b.CreateString(timezone.data(), timezone.size());
        set(flatbuf::Type_Timestamp, flatbuf::CreateTimestamp(b, *unit, timezone_offset).Union());
    }
    else if (format.size() == 3 && format.starts_with("tD"))
    {
        const auto unit = parseTimeUnit(format[2]);
        if (!unit)
            unsupported();
        set(flatbuf::Type_Duration, flatbuf::CreateDuration(b, *unit).Union());
    }
    else if (format == "tiM")
        set(flatbuf::Type_Interval, flatbuf::CreateInterval(b, flatbuf::IntervalUnit_YEAR_MONTH).Union());
    else if (format == "tiD")
        set(flatbuf::Type_Interval, flatbuf::CreateInterval(b, flatbuf::IntervalUnit_DAY_TIME).Union());
    else if (format == "tin")
        set(flatbuf::Type_Interval, flatbuf::CreateInterval(b, flatbuf::IntervalUnit_MONTH_DAY_NANO).Union());
    else if (format == "+l")
        set(flatbuf::Type_List, flatbuf::CreateList(b).Union());
    else if (format == "+L")
        set(flatbuf::Type_LargeList, flatbuf::CreateLargeList(b).Union());
    else if (format == "+vl")
        set(flatbuf::Type_ListView, flatbuf::CreateListView(b).Union());
    else if (format == "+vL")
        set(flatbuf::Type_LargeListView, flatbuf::CreateLargeListView(b).Union());
    else if (format.starts_with("+w:"))
        set(flatbuf::Type_FixedSizeList, flatbuf::CreateFixedSizeList(b, parseInt(format.substr(3), format)).Union());
    else if (format == "+s")
        set(flatbuf::Type_Struct_, flatbuf::CreateStruct_(b).Union());
    else if (format == "+m")
        set(flatbuf::Type_Map, flatbuf::CreateMap(b, (value_schema.flags & ARROW_FLAG_MAP_KEYS_SORTED) != 0).Union());
    else if (format == "+r")
        set(flatbuf::Type_RunEndEncoded, flatbuf::CreateRunEndEncoded(b).Union());
    else if (format.starts_with("+ud:") || format.starts_with("+us:"))
    {
        std::vector<int32_t> type_ids; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- FlatBuffers builds vectors from std::vector
        auto ids = format.substr(4);
        while (!ids.empty())
        {
            const size_t comma = ids.find(',');
            type_ids.push_back(parseInt(ids.substr(0, comma), format));
            ids = comma == std::string_view::npos ? std::string_view{} : ids.substr(comma + 1);
        }
        const auto mode = format[2] == 'd' ? flatbuf::UnionMode_Dense : flatbuf::UnionMode_Sparse;
        set(flatbuf::Type_Union, flatbuf::CreateUnion(b, mode, b.CreateVector(type_ids)).Union());
    }
    else
        unsupported();

    flatbuffers::Offset<flatbuf::DictionaryEncoding> dictionary = 0;
    if (schema.dictionary)
    {
        const std::string_view index_format = schema.format;
        int bit_width = 0;
        bool is_signed = true;
        if (index_format == "c" || index_format == "C")
            bit_width = 8;
        else if (index_format == "s" || index_format == "S")
            bit_width = 16;
        else if (index_format == "i" || index_format == "I")
            bit_width = 32;
        else if (index_format == "l" || index_format == "L")
            bit_width = 64;
        else
            throwBadSchema(fmt::format("unsupported dictionary index format '{}'", index_format));
        is_signed = std::islower(static_cast<unsigned char>(index_format[0]));
        dictionary = flatbuf::CreateDictionaryEncoding(
            b, /* id */ static_cast<Int64>(depth), flatbuf::CreateInt(b, bit_width, is_signed), (schema.flags & ARROW_FLAG_DICTIONARY_ORDERED) != 0);
    }

    /// Key-value metadata: an int32 number of pairs, then the length and the bytes of each key and value.
    std::vector<flatbuffers::Offset<flatbuf::KeyValue>> metadata; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- FlatBuffers builds vectors from std::vector
    if (schema.metadata)
    {
        const char * pos = schema.metadata;
        auto read_int32 = [&]
        {
            int32_t value = 0;
            memcpy(&value, pos, sizeof(value));
            pos += sizeof(value);
            if (value < 0)
                throwBadSchema("negative length in metadata");
            return value;
        };
        const int32_t count = read_int32();
        for (int32_t i = 0; i < count; ++i)
        {
            const int32_t key_length = read_int32();
            const auto key = b.CreateString(pos, key_length);
            pos += key_length;
            const int32_t value_length = read_int32();
            const auto value = b.CreateString(pos, value_length);
            pos += value_length;
            metadata.push_back(flatbuf::CreateKeyValue(b, key, value));
        }
    }

    const auto name = b.CreateString(schema.name ? schema.name : "");
    return flatbuf::CreateField(
        b,
        name,
        (schema.flags & ARROW_FLAG_NULLABLE) != 0,
        type_type,
        type,
        dictionary,
        b.CreateVector(children),
        metadata.empty() ? 0 : b.CreateVector(metadata));
}

}

ArrowIPC::ArrowSchema importSchemaFromC(const ::ArrowSchema & schema)
{
    if (!schema.format || std::string_view(schema.format) != "+s")
        throwBadSchema(fmt::format("a record batch must be a struct, got format '{}'", schema.format ? schema.format : ""));

    flatbuffers::FlatBufferBuilder builder;
    std::vector<flatbuffers::Offset<flatbuf::Field>> fields; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- FlatBuffers builds vectors from std::vector
    if (schema.n_children < 0 || (schema.n_children > 0 && !schema.children))
        throwBadSchema("the record batch has invalid children");
    for (int64_t i = 0; i < schema.n_children; ++i)
    {
        if (!schema.children[i])
            throwBadSchema("the record batch has a null child");
        fields.push_back(buildFieldFromC(builder, *schema.children[i], 1));
    }
    const auto fields_offset = builder.CreateVector(fields);
    const auto schema_offset = flatbuf::CreateSchema(builder, flatbuf::Endianness_Little, fields_offset);
    builder.Finish(schema_offset);
    return parseSchema(*flatbuffers::GetRoot<flatbuf::Schema>(builder.GetBufferPointer()), flatbuf::MetadataVersion_V5);
}

}

#endif
