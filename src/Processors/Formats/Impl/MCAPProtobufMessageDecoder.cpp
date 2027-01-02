#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include "config.h"

#if USE_PROTOBUF

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/ProtobufReader.h>
#include <Formats/ProtobufSchemas.h>
#include <Formats/ProtobufSerializer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <expected>
#include <limits>
#include <optional>
#include <utility>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

using ProtobufField = google::protobuf::FieldDescriptor;

/// The message types of a schema, which is a binary `FileDescriptorSet`.
class ProtobufSchema
{
public:
    /// Returns an error.
    std::optional<String> read(const MCAPSchema & schema)
    {
        google::protobuf::FileDescriptorSet files;
        if (!std::in_range<int>(schema.data.size()) || !files.ParseFromArray(schema.data.data(), static_cast<int>(schema.data.size())))
            return fmt::format("the schema '{}' is not a `FileDescriptorSet` of Protobuf", schema.name);
        if (auto error = buildFiles(files))
            return error;

        message_type = pool.FindMessageTypeByName(std::string(schema.name));
        if (!message_type)
            return fmt::format("the schema has no message type '{}'", schema.name);
        return {};
    }

    /// Of the messages of the channel.
    [[nodiscard]] const google::protobuf::Descriptor & getMessageType() const { return *message_type; }

private:
    google::protobuf::DescriptorPool pool;
    const google::protobuf::Descriptor * message_type = nullptr;

    /// A file is built after the files that it imports, so that the library does not look for them with recursive calls.
    std::optional<String> buildFiles(const google::protobuf::FileDescriptorSet & files)
    {
        UnorderedMapWithMemoryTracking<std::string_view, int> index_by_name;
        for (int i = 0; i < files.file_size(); ++i)
            if (!index_by_name.emplace(files.file(i).name(), i).second)
                return fmt::format("the schema has the file '{}' more than once", files.file(i).name());

        VectorWithMemoryTracking<int> num_imports_to_build(files.file_size());
        VectorWithMemoryTracking<VectorWithMemoryTracking<int>> importers(files.file_size());
        VectorWithMemoryTracking<int> ready;
        for (int i = 0; i < files.file_size(); ++i)
        {
            for (const auto & import : files.file(i).dependency())
            {
                const auto imported = index_by_name.find(import);
                if (imported == index_by_name.end())
                    return fmt::format("the schema has no file '{}', which the file '{}' imports", import, files.file(i).name());
                importers[imported->second].push_back(i);
                ++num_imports_to_build[i];
            }
            if (num_imports_to_build[i] == 0)
                ready.push_back(i);
        }

        int num_built = 0;
        while (!ready.empty())
        {
            const int file = ready.back();
            ready.pop_back();
            if (!pool.BuildFile(files.file(file)))
                return fmt::format("the file '{}' of the schema is not valid", files.file(file).name());

            ++num_built;
            for (const int importer : importers[file])
            {
                --num_imports_to_build[importer];
                if (num_imports_to_build[importer] == 0)
                    ready.push_back(importer);
            }
        }

        if (num_built != files.file_size())
            return "the schema has files that import each other";
        return {};
    }
};

/// A field of a message type for the decoder into columns, or a part of its type.
struct ProtobufTypedField
{
    enum class Kind : UInt8
    {
        Value,
        /// The numbers become the names.
        Enum,
        /// The tuples of seconds and nanoseconds become times.
        Timestamp,
        Message,
        /// The arrays and the maps have one child for their values.
        Array,
        Map,
    };

    /// Empty if it is a part of a type.
    String name;
    Kind kind = Kind::Value;
    const google::protobuf::EnumDescriptor * enum_type = nullptr;
    /// The type of the column that `ProtobufSerializer` fills.
    DataTypePtr read_type;
    DataTypePtr type;
    VectorWithMemoryTracking<ProtobufTypedField> children;
};

using ProtobufTypedFieldOrError = std::expected<ProtobufTypedField, String>;

/// Returns the fields of the message that `field` has.
MCAPFields getMessageFields(const ProtobufTypedField & field)
{
    if (field.kind == ProtobufTypedField::Kind::Array || field.kind == ProtobufTypedField::Kind::Map)
        return getMessageFields(field.children.front());

    MCAPFields fields;
    for (const auto & child : field.children)
        fields.push_back({child.name, getMessageFields(child)});
    return fields;
}

/// Makes the types of messages. A field that a message can leave out is Nullable, also if it is a message.
class ProtobufTypeBuilder
{
public:
    /// Makes a tuple of the needed fields of the message type. The types of the result are null if there are none.
    ProtobufTypedFieldOrError buildMessage(const google::protobuf::Descriptor & message_type, const MCAPFieldPaths & paths)
    {
        ProtobufTypedField res;
        res.kind = ProtobufTypedField::Kind::Message;

        /// A type cannot have itself inside, so such a field is left out unless the query names it.
        if (paths.isWhole() && std::ranges::contains(open_types, &message_type))
            return res;
        if (open_types.size() == mcap_max_message_depth)
            return std::unexpected(fmt::format("the schema has more than {} message types inside of each other", mcap_max_message_depth));
        open_types.push_back(&message_type);

        Names names;
        DataTypes read_types;
        DataTypes types;
        for (int i = 0; i < message_type.field_count(); ++i)
        {
            const ProtobufField & field = *message_type.field(i);
            const MCAPFieldPaths field_paths = paths.get(field.name());
            /// `ProtobufSerializer` does not read the groups of proto2, so they are left out unless the query names them.
            if (field_paths.empty() || (isGroup(field) && paths.isWhole()))
                continue;

            auto child = buildField(field, field_paths);
            if (!child)
                return child;
            if (!child->type)
                continue;

            child->name = field.name();
            names.push_back(child->name);
            read_types.push_back(child->read_type);
            types.push_back(child->type);
            res.children.push_back(std::move(*child));
        }
        open_types.pop_back();

        if (types.empty())
            return res;

        res.read_type = paths.makeTuple(read_types, names);
        res.type = paths.makeTuple(types, names);

        /// `ProtobufSerializer` takes the names of the columns apart from their types, but it can match a nested tuple without names only
        /// with all the fields of its message.
        const bool is_nested = !open_types.empty();
        const bool has_names = assert_cast<const DataTypeTuple &>(*res.read_type).hasExplicitNames();
        if (is_nested && !has_names && std::cmp_not_equal(names.size(), message_type.field_count()))
            return std::unexpected(fmt::format("the message type '{}' has a field `null` and a field that cannot be read", message_type.full_name()));
        return res;
    }

private:
    VectorWithMemoryTracking<const google::protobuf::Descriptor *> open_types;
    size_t num_fields = 0;

    static bool isGroup(const ProtobufField & field) { return field.type() == ProtobufField::TYPE_GROUP; }

    ProtobufTypedFieldOrError buildField(const ProtobufField & field, const MCAPFieldPaths & paths)
    {
        if (isGroup(field))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The field '{}' is a group of Protobuf, which cannot be read into columns", field.full_name());

        if (field.is_map())
        {
            const auto key = buildValue(*field.message_type()->map_key(), MCAPFieldPaths::all());
            auto value = buildValue(*field.message_type()->map_value(), paths.getMapValues());
            if (!key || !value || !value->type)
                return key ? value : key;

            ProtobufTypedField res;
            res.kind = ProtobufTypedField::Kind::Map;
            res.read_type = make_intrusive<DataTypeMap>(key->type, value->read_type);
            res.type = make_intrusive<DataTypeMap>(key->type, value->type);
            res.children.push_back(std::move(*value));
            return res;
        }

        auto value = buildValue(field, paths);
        if (!value || !value->type)
            return value;

        if (field.is_repeated())
        {
            ProtobufTypedField res;
            res.kind = ProtobufTypedField::Kind::Array;
            res.read_type = make_intrusive<DataTypeArray>(value->read_type);
            res.type = make_intrusive<DataTypeArray>(value->type);
            res.children.push_back(std::move(*value));
            return res;
        }
        if (field.has_presence())
        {
            value->read_type = makeNullableOrLowCardinalityNullable(value->read_type);
            value->type = makeNullableOrLowCardinalityNullable(value->type);
        }
        return value;
    }

    /// Of a field that is not repeated, or of one value of another field.
    ProtobufTypedFieldOrError buildValue(const ProtobufField & field, const MCAPFieldPaths & paths)
    {
        ++num_fields;
        if (num_fields > mcap_max_message_fields)
            return std::unexpected(fmt::format("the schema has more than {} fields in all its nested messages", mcap_max_message_fields));

        ProtobufTypedField res;
        switch (field.cpp_type())
        {
            case ProtobufField::CPPTYPE_INT32:
                res.type = make_intrusive<DataTypeInt32>();
                break;
            case ProtobufField::CPPTYPE_INT64:
                res.type = make_intrusive<DataTypeInt64>();
                break;
            case ProtobufField::CPPTYPE_UINT32:
                res.type = make_intrusive<DataTypeUInt32>();
                break;
            case ProtobufField::CPPTYPE_UINT64:
                res.type = make_intrusive<DataTypeUInt64>();
                break;
            case ProtobufField::CPPTYPE_DOUBLE:
                res.type = make_intrusive<DataTypeFloat64>();
                break;
            case ProtobufField::CPPTYPE_FLOAT:
                res.type = make_intrusive<DataTypeFloat32>();
                break;
            case ProtobufField::CPPTYPE_BOOL:
                res.type = DataTypeFactory::instance().get("Bool");
                break;
            case ProtobufField::CPPTYPE_STRING:
                res.type = make_intrusive<DataTypeString>();
                break;
            case ProtobufField::CPPTYPE_ENUM:
                res.kind = ProtobufTypedField::Kind::Enum;
                res.enum_type = field.enum_type();
                res.read_type = make_intrusive<DataTypeInt32>();
                res.type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
                return res;
            case ProtobufField::CPPTYPE_MESSAGE:
                if (field.message_type()->full_name() != "google.protobuf.Timestamp" || !paths.isWhole())
                    return buildMessage(*field.message_type(), paths);
                res.kind = ProtobufTypedField::Kind::Timestamp;
                res.read_type = make_intrusive<DataTypeTuple>(
                    DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeInt32>()}, Names{"seconds", "nanos"});
                res.type = make_intrusive<DataTypeDateTime64>(9);
                return res;
        }
        res.read_type = res.type;
        return res;
    }
};

/// Appends messages to columns with `ProtobufSerializer`, and then converts the types that it does not have.
class MCAPProtobufMessageReader final : public IMCAPMessageReader
{
public:
    static MCAPMessageReaderOrError create(const MCAPSchema & schema, const MCAPFieldPaths & paths)
    {
        auto reader = std::make_unique<MCAPProtobufMessageReader>();
        if (auto error = reader->schema.read(schema))
            return std::unexpected(std::move(*error));

        auto root = ProtobufTypeBuilder().buildMessage(reader->schema.getMessageType(), paths);
        if (!root)
            return std::unexpected(root.error());
        reader->root = std::move(*root);
        reader->type = reader->root.type;
        reader->fields = getMessageFields(reader->root);
        return reader;
    }

    MutableColumnPtr createColumn() override
    {
        if (!serializer)
            createSerializer();
        MutableColumnPtr res = root.read_type->createColumn();
        const auto & tuple = assert_cast<const ColumnTuple &>(*res);
        Columns elements;
        for (size_t i = 0; i < tuple.tupleSize(); ++i)
            elements.push_back(tuple.getColumnPtr(i));
        serializer->setColumns(elements.data(), elements.size());
        return res;
    }

    bool read(std::string_view message, IColumn & to) override
    {
        ReadBufferFromMemory in(message.data(), message.size());
        reader.setReadBuffer(in);
        serializer->readRow(to.size());
        reader.setReadBuffer(no_message);
        return true;
    }

    ColumnPtr finish(MutableColumnPtr column) const override { return convert(root, std::move(column)); }

private:
    ProtobufSchema schema;
    ProtobufTypedField root;
    ReadBufferFromMemory no_message{std::string_view()};
    ProtobufReader reader{no_message};
    std::unique_ptr<ProtobufSerializer> serializer;

    /// The inference of the type does not need it.
    void createSerializer()
    {
        Names names;
        for (const auto & field : fields)
            names.push_back(field.name);
        VectorWithMemoryTracking<size_t> missing_columns;
        serializer = ProtobufSerializer::create(
            names,
            assert_cast<const DataTypeTuple &>(*root.read_type).getElements(),
            missing_columns,
            ProtobufSchemas::DescriptorHolder(nullptr, &schema.getMessageType()),
            /*with_length_delimiter=*/ false,
            /*with_envelope=*/ false,
            /*flatten_google_wrappers=*/ false,
            /*oneof_presence=*/ false,
            reader);
    }

    static ColumnPtr convert(const ProtobufTypedField & field, const ColumnPtr & column)
    {
        const auto * nullable = checkAndGetColumn<ColumnNullable>(column.get());
        const IColumn & values = nullable ? nullable->getNestedColumn() : *column;
        const ColumnPtr nulls = nullable ? nullable->tryGetNullMapColumnPtr() : nullptr;

        ColumnPtr res;
        switch (field.kind)
        {
            case ProtobufTypedField::Kind::Value:
                return column;
            case ProtobufTypedField::Kind::Enum:
                return convertEnum(field, assert_cast<const ColumnInt32 &>(values), nulls);
            case ProtobufTypedField::Kind::Timestamp:
                res = convertTimestamp(assert_cast<const ColumnTuple &>(values));
                break;
            case ProtobufTypedField::Kind::Message:
            {
                const auto & tuple = assert_cast<const ColumnTuple &>(values);
                Columns elements;
                elements.reserve(field.children.size());
                for (size_t i = 0; i < field.children.size(); ++i)
                    elements.push_back(convert(field.children[i], tuple.getColumnPtr(i)));
                res = ColumnTuple::create(elements);
                break;
            }
            case ProtobufTypedField::Kind::Array:
            {
                const auto & array = assert_cast<const ColumnArray &>(values);
                return ColumnArray::create(convert(field.children.front(), array.getDataPtr()), array.getOffsetsPtr());
            }
            case ProtobufTypedField::Kind::Map:
            {
                const ColumnPtr map = removeRepeatedKeys(assert_cast<const ColumnMap &>(values).getNestedColumn());
                const auto & array = assert_cast<const ColumnArray &>(*map);
                const auto & entries = assert_cast<const ColumnTuple &>(array.getData());
                const ColumnPtr entry_values = convert(field.children.front(), entries.getColumnPtr(1));
                return ColumnMap::create(ColumnArray::create(ColumnTuple::create(Columns{entries.getColumnPtr(0), entry_values}), array.getOffsetsPtr()));
            }
        }
        if (!nullable)
            return res;
        return ColumnNullable::create(res, nulls);
    }

    /// A message can have several entries with one key, and the value of the key is in the last of them.
    static ColumnPtr removeRepeatedKeys(const ColumnArray & map)
    {
        const IColumn & keys = assert_cast<const ColumnTuple &>(map.getData()).getColumn(0);
        const auto & offsets = map.getOffsets();
        IColumn::Filter is_last(keys.size(), 1);
        auto new_offsets = ColumnArray::ColumnOffsets::create();
        new_offsets->reserve(offsets.size());
        size_t num_entries = 0;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            UnorderedSetWithMemoryTracking<std::string_view> found_keys;
            for (size_t i = offsets[row]; i > offsets[row - 1]; --i)
                is_last[i - 1] = found_keys.insert(keys.getDataAt(i - 1)).second;
            num_entries += found_keys.size();
            new_offsets->insertValue(num_entries);
        }
        if (num_entries == keys.size())
            return map.getPtr();
        return ColumnArray::create(map.getData().filter(is_last, num_entries), std::move(new_offsets));
    }

    static ColumnPtr convertEnum(const ProtobufTypedField & field, const ColumnInt32 & column, const ColumnPtr & nulls)
    {
        const auto * null_map = nulls ? assert_cast<const ColumnUInt8 &>(*nulls).getData().data() : nullptr;
        MutableColumnPtr res = field.type->createColumn();
        res->reserve(column.size());
        for (size_t i = 0; i < column.size(); ++i)
        {
            if (null_map && null_map[i])
            {
                res->insertDefault();
                continue;
            }

            /// A number that the schema does not name stays a number.
            const Int32 number = column.getData()[i];
            if (const auto * value = field.enum_type->FindValueByNumber(number))
                res->insertData(value->name().data(), value->name().size());
            else
            {
                const String text = toString(number);
                res->insertData(text.data(), text.size());
            }
        }
        return res;
    }

    static ColumnPtr convertTimestamp(const ColumnTuple & column)
    {
        const auto & seconds = assert_cast<const ColumnInt64 &>(column.getColumn(0)).getData();
        const auto & nanoseconds = assert_cast<const ColumnInt32 &>(column.getColumn(1)).getData();
        auto res = ColumnDateTime64::create(seconds.size(), 9);
        for (size_t i = 0; i < seconds.size(); ++i)
        {
            /// A time that does not fit is saturated.
            Int64 time = 0;
            if (common::mulOverflow(seconds[i], Int64(1'000'000'000), time) || common::addOverflow(time, Int64(nanoseconds[i]), time))
                time = seconds[i] < 0 ? std::numeric_limits<Int64>::min() : std::numeric_limits<Int64>::max();
            res->getData()[i] = time;
        }
        return res;
    }
};

}

MCAPMessageReaderOrError createMCAPProtobufMessageReader(const MCAPSchema & schema, const MCAPFieldPaths & paths)
{
    return MCAPProtobufMessageReader::create(schema, paths);
}

}

#else

namespace DB
{

MCAPMessageReaderOrError createMCAPProtobufMessageReader(const MCAPSchema &, const MCAPFieldPaths &)
{
    return std::unexpected("ClickHouse is built without Protobuf");
}

}

#endif
