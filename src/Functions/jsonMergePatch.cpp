#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Formats/FormatFactory.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsConversion.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SipHash.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include "config.h"

#include <algorithm>
#include <memory>
#include <optional>
#include <span>

#if USE_RAPIDJSON

/// Prevent stack overflow:
#define RAPIDJSON_PARSE_DEFAULT_FLAGS (kParseIterativeFlag)

#include <rapidjson/document.h>
#include <rapidjson/writer.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/error/en.h>

#include <Common/JSONParsers/RapidJSONMemoryTrackerAllocator.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int TOO_DEEP_RECURSION;
}

namespace
{
    /// rapidjson types whose DOM, parser stack and output buffer are all accounted against the
    /// memory tracker, so a pathological input cannot allocate without bound (see
    /// RapidJSONMemoryTrackerAllocator).
    using TrackedPoolAllocator = rapidjson::MemoryPoolAllocator<RapidJSONMemoryTrackerAllocator>;
    using TrackedValue = rapidjson::GenericValue<rapidjson::UTF8<char>, TrackedPoolAllocator>;
    using TrackedDocument = rapidjson::GenericDocument<rapidjson::UTF8<char>, TrackedPoolAllocator, RapidJSONMemoryTrackerAllocator>;
    using TrackedStringBuffer = rapidjson::GenericStringBuffer<rapidjson::UTF8<char>, RapidJSONMemoryTrackerAllocator>;
    using TrackedWriter
        = rapidjson::Writer<TrackedStringBuffer, rapidjson::UTF8<char>, rapidjson::UTF8<char>, RapidJSONMemoryTrackerAllocator>;

    /// Parsing is iterative (see RAPIDJSON_PARSE_DEFAULT_FLAGS above), but copying, merging and
    /// serializing a document all recurse over its tree, so a valid but deeply nested document
    /// would exhaust the thread stack. Reject such documents right after parsing; the check itself
    /// is iterative.
    constexpr size_t max_json_merge_patch_depth = 1000;

    void checkJSONDepth(const TrackedValue & root)
    {
        VectorWithMemoryTracking<std::pair<const TrackedValue *, size_t>> to_visit;
        to_visit.emplace_back(&root, 1);

        while (!to_visit.empty())
        {
            const auto [value, depth] = to_visit.back();
            to_visit.pop_back();

            if (depth > max_json_merge_patch_depth)
                throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
                    "Too deep nesting in a JSON document passed to function JSONMergePatch: the limit is {}",
                    max_json_merge_patch_depth);

            if (value->IsObject())
            {
                for (auto it = value->MemberBegin(); it != value->MemberEnd(); ++it)
                    to_visit.emplace_back(&it->value, depth + 1);
            }
            else if (value->IsArray())
            {
                for (const auto * it = value->Begin(); it != value->End(); ++it)
                    to_visit.emplace_back(&*it, depth + 1);
            }
        }
    }

    void parseJSONDocument(std::string_view str, TrackedDocument & document)
    {
        document.Parse(std::string{str}.c_str());

        if (document.HasParseError())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong JSON string to merge: {}", rapidjson::GetParseError_En(document.GetParseError()));

        if (!document.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong JSON string to merge. Expected JSON object");

        checkJSONDepth(document);
    }

    void mergeObjects(TrackedValue & dest, const TrackedValue & src, TrackedPoolAllocator & allocator)
    {
        if (!src.IsObject())
            return;

        for (auto it = src.MemberBegin(); it != src.MemberEnd(); ++it)
        {
            TrackedValue key(it->name, allocator);
            TrackedValue value(it->value, allocator);
            if (dest.HasMember(key))
            {
                if (dest[key].IsObject() && value.IsObject())
                    mergeObjects(dest[key], value, allocator);
                else
                    dest[key] = value;
            }
            else
            {
                dest.AddMember(key, value, allocator);
            }
        }
    }

    void writeJSONDocument(const TrackedValue & value, ColumnString & column)
    {
        TrackedStringBuffer buffer;
        TrackedWriter writer(buffer);

        value.Accept(writer);
        column.insertData(buffer.GetString(), buffer.GetSize());
    }

    const ColumnString & getStringColumn(const IColumn & column)
    {
        const auto * column_string = checkAndGetColumn<ColumnString>(&column);
        if (!column_string)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Arguments of function JSONMergePatch must be strings");
        return *column_string;
    }

    std::string_view memberName(const TrackedValue::Member & member)
    {
        return {member.name.GetString(), member.name.GetStringLength()};
    }

    /// The same conversion as `createInternalCast` with the query context.
    ColumnPtr castColumnTo(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to, const FunctionConvertSettingsPtr & convert_settings)
    {
        ColumnsWithTypeAndName arguments{
            {column, from, ""},
            {DataTypeString().createColumnConst(column->size(), to->getName()), std::make_shared<DataTypeString>(), ""}};
        auto cast = createFunctionBaseCast(
            convert_settings, "_CAST", arguments, to, {}, CastType::nonAccurate, /*nulls_from_source_only=*/ false);
        return cast->execute(arguments, to, column->size(), /* dry_run = */ false);
    }

    bool isAtOrBelow(std::string_view path, std::string_view prefix)
    {
        return path.starts_with(prefix) && (path.size() == prefix.size() || path[prefix.size()] == '.');
    }

    /// Whether the values of the type are JSON objects in the text form.
    bool isObjectType(const IDataType & value_type)
    {
        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&value_type))
            return tuple_type->hasExplicitNames();
        return isMap(value_type) || isObject(value_type);
    }

    bool isObjectValue(const IDataType & value_type, const IColumn & column, size_t row)
    {
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&value_type))
        {
            const auto & nullable = assert_cast<const ColumnNullable &>(column);
            return !nullable.isNullAt(row) && isObjectValue(*nullable_type->getNestedType(), nullable.getNestedColumn(), row);
        }
        if (isDynamic(value_type))
        {
            const auto stored_type = assert_cast<const ColumnDynamic &>(column).getTypeAt(row);
            return stored_type && isObjectType(*stored_type);
        }
        if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&value_type))
        {
            const auto discriminator = assert_cast<const ColumnVariant &>(column).globalDiscriminatorAt(row);
            return discriminator != ColumnVariant::NULL_DISCRIMINATOR && isObjectType(*variant_type->getVariant(discriminator));
        }
        return isObjectType(value_type);
    }

    class JSONPatchPaths;

    /// Which members of an object a patch sets.
    struct PatchShape
    {
        /// The object of a `String` patch.
        const TrackedValue * node = nullptr;
        /// The paths of a `JSON` patch below `path` in row `row`.
        const JSONPatchPaths * paths = nullptr;
        StringWithMemoryTracking path;
        size_t row = 0;
        /// The value in row `row` of a typed path of a `JSON` patch, of type `value_type`, before it is converted to the
        /// type of the target: its members are those of its text form.
        const IColumn * value = nullptr;
        DataTypePtr value_type;
        /// Holds `value` if it is decoded from the shared variant of a `Dynamic`.
        ColumnPtr owned_value;
        bool escape_dots_in_keys = false;
        /// The paths of a `JSON` value that `paths` points to, and their type.
        std::shared_ptr<const JSONPatchPaths> object_paths;
        DataTypePtr object_type;
        /// With none of them, the patch sets every member.

        static PatchShape ofNode(const TrackedValue * node)
        {
            PatchShape shape;
            shape.node = node;
            return shape;
        }

        static PatchShape ofPaths(const JSONPatchPaths * paths, std::string_view path, size_t row)
        {
            PatchShape shape;
            shape.paths = paths;
            shape.path.assign(path.data(), path.size());
            shape.row = row;
            return shape;
        }

        static PatchShape ofValue(const IColumn & value, const DataTypePtr & value_type, size_t row, bool escape_dots_in_keys, ColumnPtr owned_value)
        {
            PatchShape shape;
            shape.value = &value;
            shape.value_type = value_type;
            shape.row = row;
            shape.escape_dots_in_keys = escape_dots_in_keys;
            shape.owned_value = std::move(owned_value);
            return shape;
        }

        /// The value itself: without `Nullable`, and the value inside a `Dynamic` or a `Variant`.
        struct Carrier
        {
            const IColumn * column = nullptr;
            size_t row = 0;
            DataTypePtr type;
            /// Holds `column`, as `owned_value` does.
            ColumnPtr owned;
        };

        [[nodiscard]] bool isSet(std::string_view name) const;
        /// Whether the value the patch sets is an object in its own text form, before it is converted to the type of the target.
        [[nodiscard]] bool setsObject() const;
        /// Whether the patch sets the value to null, which replaces it as a value that is not an object does.
        [[nodiscard]] bool isNull() const;
        [[nodiscard]] PatchShape member(std::string_view name) const;
        /// The member `name`, or the member at `index` if the name is not known.
        [[nodiscard]] PatchShape memberAt(size_t index, std::optional<std::string_view> name) const;
        /// The member at the dotted path `names` of member names if the patch sets it. A name may contain dots unless they are escaped.
        [[nodiscard]] std::optional<PatchShape> atPath(std::string_view names, bool escaped_dots) const;
        /// The shape with `value` if a `JSON` patch sets the value itself, else a shape without it.
        [[nodiscard]] PatchShape typedValue() const;
        /// The carrier of `value`; none for NULL.
        [[nodiscard]] std::optional<Carrier> carrier() const;

    private:
        [[nodiscard]] static std::optional<size_t> findMapEntry(const Carrier & carrier, std::string_view name);
        [[nodiscard]] std::shared_ptr<const JSONPatchPaths> objectPaths(const Carrier & carrier) const;
        [[nodiscard]] String objectMemberPath(std::string_view name) const;
    };

    /// The paths a patch of the `JSON` type sets in a row: its typed paths, its dynamic paths that are not NULL and the
    /// paths in its shared data. A patch that is a value inside another patch sets only the typed paths that one sets.
    class JSONPatchPaths
    {
    public:
        JSONPatchPaths(const ColumnObject & patch_, const DataTypeObject & patch_type_, const PatchShape * parent_, bool escape_dots_in_keys_)
            : patch(patch_), patch_type(patch_type_), parent(parent_), escape_dots_in_keys(escape_dots_in_keys_)
        {
        }

        /// The path of the member `name` of the object at `path`.
        [[nodiscard]] StringWithMemoryTracking memberPath(std::string_view path, std::string_view name) const
        {
            StringWithMemoryTracking result(path.data(), path.size());
            result += '.';
            if (escape_dots_in_keys)
            {
                const String escaped = escapeDotInJSONKey(String(name));
                result.append(escaped.data(), escaped.size());
            }
            else
            {
                result.append(name.data(), name.size());
            }
            return result;
        }

        template <typename F>
        void forEach(size_t row, F && f) const
        {
            for (const auto & [path, _] : patch.getTypedPaths())
            {
                if (isTypedPathSet(path))
                    f(std::string_view(path));
            }
            for (const auto & [path, column] : patch.getDynamicPaths())
            {
                if (!column->isNullAt(row))
                    f(std::string_view(path));
            }
            const auto [shared_paths, _] = patch.getSharedDataPathsAndValues();
            const auto & shared_offsets = patch.getSharedDataOffsets();
            for (size_t j = shared_offsets[static_cast<ssize_t>(row) - 1]; j < shared_offsets[row]; ++j)
                f(shared_paths->getDataAt(j));
        }

        /// Whether the patch sets `prefix` or a path below it, or `prefix` exactly.
        [[nodiscard]] bool sets(size_t row, std::string_view prefix, bool exactly) const
        {
            auto matches = [&](std::string_view path) { return exactly ? path == prefix : isAtOrBelow(path, prefix); };
            for (const auto & [path, _] : patch.getTypedPaths())
            {
                if (matches(path) && isTypedPathSet(path))
                    return true;
            }
            for (const auto & [path, column] : patch.getDynamicPaths())
            {
                if (matches(path) && !column->isNullAt(row))
                    return true;
            }
            const auto [shared_paths, _] = patch.getSharedDataPathsAndValues();
            const auto & shared_offsets = patch.getSharedDataOffsets();
            const size_t end = shared_offsets[row];
            for (size_t j = ColumnObject::findPathLowerBoundInSharedData(prefix, *shared_paths, shared_offsets[static_cast<ssize_t>(row) - 1], end);
                 j < end && shared_paths->getDataAt(j).starts_with(prefix); ++j)
            {
                if (matches(shared_paths->getDataAt(j)))
                    return true;
            }
            return false;
        }

        /// Whether the patch sets `path` to null. Only a typed path can: a dynamic path is NULL where the patch does not set it.
        [[nodiscard]] bool isNullAt(size_t row, std::string_view path) const
        {
            if (parent)
            {
                const auto shape = parent->atPath(path, escape_dots_in_keys);
                return shape && shape->isNull();
            }
            auto it = patch.getTypedPaths().find(path);
            return it != patch.getTypedPaths().end() && it->second->isNullAt(row);
        }

        /// The value at `path` if the patch sets `path` itself: of a typed path, or a `Dynamic` value of a dynamic path
        /// or of the shared data, or for a patch inside another one, the value that one sets. Else the shape of a whole value.
        [[nodiscard]] PatchShape typedValue(size_t row, std::string_view path) const
        {
            if (parent)
                return parent->atPath(path, escape_dots_in_keys).value_or(PatchShape{});

            if (auto it = patch.getTypedPaths().find(path); it != patch.getTypedPaths().end())
                return PatchShape::ofValue(*it->second, patch_type.getTypedPaths().find(path)->second, row, escape_dots_in_keys, nullptr);

            if (auto it = patch.getDynamicPaths().find(path); it != patch.getDynamicPaths().end())
                return it->second->isNullAt(row) ? PatchShape{} : PatchShape::ofValue(*it->second, dynamic_type, row, escape_dots_in_keys, nullptr);

            const auto [shared_paths, shared_values] = patch.getSharedDataPathsAndValues();
            const auto & shared_offsets = patch.getSharedDataOffsets();
            const size_t end = shared_offsets[row];
            const size_t pos = ColumnObject::findPathLowerBoundInSharedData(path, *shared_paths, shared_offsets[static_cast<ssize_t>(row) - 1], end);
            if (pos == end || shared_paths->getDataAt(pos) != path)
                return {};
            auto value = ColumnDynamic::create();
            ColumnObject::deserializeValueFromSharedData(shared_values, pos, *value);
            const ColumnPtr owned_value = std::move(value);
            return PatchShape::ofValue(*owned_value, dynamic_type, 0, escape_dots_in_keys, owned_value);
        }

    private:
        [[nodiscard]] bool isTypedPathSet(std::string_view path) const { return !parent || parent->atPath(path, escape_dots_in_keys); }

        const ColumnObject & patch;
        const DataTypeObject & patch_type;
        const PatchShape * parent;
        const bool escape_dots_in_keys;
        const DataTypePtr dynamic_type = std::make_shared<DataTypeDynamic>();
    };

    std::optional<PatchShape::Carrier> PatchShape::carrier() const
    {
        Carrier result{value, row, value_type, owned_value};
        while (true)
        {
            if (result.column->isNullAt(result.row))
                return std::nullopt;
            const ColumnVariant * variant_column = nullptr;
            const DataTypeVariant * variant_type = nullptr;
            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(result.type.get()))
            {
                result.column = &assert_cast<const ColumnNullable &>(*result.column).getNestedColumn();
                result.type = nullable_type->getNestedType();
                continue;
            }
            if (isDynamic(result.type))
            {
                const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*result.column);
                variant_column = &dynamic_column.getVariantColumn();
                variant_type = &assert_cast<const DataTypeVariant &>(*dynamic_column.getVariantInfo().variant_type);
                if (variant_column->globalDiscriminatorAt(result.row) == dynamic_column.getSharedVariantDiscriminator())
                {
                    ReadBufferFromMemory buf(dynamic_column.getSharedVariant().getDataAt(variant_column->offsetAt(result.row)));
                    result.type = decodeDataType(buf);
                    auto decoded = result.type->createColumn();
                    result.type->getDefaultSerialization()->deserializeBinary(*decoded, buf, FormatSettings{});
                    result.owned = std::move(decoded);
                    result.column = result.owned.get();
                    result.row = 0;
                    continue;
                }
            }
            else if (const auto * type = typeid_cast<const DataTypeVariant *>(result.type.get()))
            {
                variant_column = &assert_cast<const ColumnVariant &>(*result.column);
                variant_type = type;
            }
            else
            {
                return result;
            }

            const auto discriminator = variant_column->globalDiscriminatorAt(result.row);
            result.column = &variant_column->getVariantByGlobalDiscriminator(discriminator);
            result.row = variant_column->offsetAt(result.row);
            result.type = variant_type->getVariant(discriminator);
        }
    }

    std::optional<size_t> PatchShape::findMapEntry(const Carrier & carrier, std::string_view name)
    {
        const auto & map = assert_cast<const ColumnMap &>(*carrier.column);
        const auto & keys = map.getNestedData().getColumn(0);
        const auto & offsets = map.getNestedColumn().getOffsets();
        for (size_t j = offsets[static_cast<ssize_t>(carrier.row) - 1]; j < offsets[carrier.row]; ++j)
        {
            if (keys.getDataAt(j) == name)
                return j;
        }
        return std::nullopt;
    }

    std::shared_ptr<const JSONPatchPaths> PatchShape::objectPaths(const Carrier & carrier) const
    {
        return std::make_shared<const JSONPatchPaths>(
            assert_cast<const ColumnObject &>(*carrier.column), assert_cast<const DataTypeObject &>(*carrier.type), nullptr, escape_dots_in_keys);
    }

    String PatchShape::objectMemberPath(std::string_view name) const
    {
        return escape_dots_in_keys ? escapeDotInJSONKey(String(name)) : String(name);
    }

    PatchShape PatchShape::typedValue() const
    {
        if (value)
            return *this;
        if (paths && paths->sets(row, path, /* exactly = */ true))
            return paths->typedValue(row, path);
        return {};
    }

    bool PatchShape::isSet(std::string_view name) const
    {
        if (node)
            return std::any_of(node->MemberBegin(), node->MemberEnd(), [&](const auto & member) { return memberName(member) == name; });
        if (value)
        {
            const auto value_carrier = carrier();
            if (!value_carrier)
                return true;
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(value_carrier->type.get()); tuple_type && tuple_type->hasExplicitNames())
                return tuple_type->tryGetPositionByName(name).has_value();
            if (isMap(value_carrier->type))
                return findMapEntry(*value_carrier, name).has_value();
            if (isObject(value_carrier->type))
                return objectPaths(*value_carrier)->sets(value_carrier->row, objectMemberPath(name), /* exactly = */ false);
            return true;
        }
        if (!paths)
            return true;
        if (paths->sets(row, path, /* exactly = */ true))
            return paths->typedValue(row, path).isSet(name);
        return paths->sets(row, paths->memberPath(path, name), /* exactly = */ false);
    }

    bool PatchShape::setsObject() const
    {
        if (node)
            return node->IsObject();
        if (value)
            return isObjectValue(*value_type, *value, row);
        const auto typed_value = typedValue();
        return !typed_value.value || typed_value.setsObject();
    }

    bool PatchShape::isNull() const
    {
        if (node)
            return node->IsNull();
        if (value)
            return value->isNullAt(row);
        return paths && paths->isNullAt(row, path);
    }

    PatchShape PatchShape::member(std::string_view name) const
    {
        if (node)
        {
            for (auto it = node->MemberBegin(); it != node->MemberEnd(); ++it)
            {
                if (memberName(*it) == name)
                    return ofNode(&it->value);
            }
            return {};
        }
        if (value)
        {
            const auto value_carrier = carrier();
            if (!value_carrier)
                return {};
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(value_carrier->type.get()); tuple_type && tuple_type->hasExplicitNames())
            {
                if (const auto position = tuple_type->tryGetPositionByName(name))
                    return ofValue(
                        assert_cast<const ColumnTuple &>(*value_carrier->column).getColumn(*position), tuple_type->getElement(*position),
                        value_carrier->row, escape_dots_in_keys, value_carrier->owned);
            }
            else if (const auto * map_type = typeid_cast<const DataTypeMap *>(value_carrier->type.get()))
            {
                if (const auto entry = findMapEntry(*value_carrier, name))
                    return ofValue(
                        assert_cast<const ColumnMap &>(*value_carrier->column).getNestedData().getColumn(1), map_type->getValueType(), *entry,
                        escape_dots_in_keys, value_carrier->owned);
            }
            else if (isObject(value_carrier->type))
            {
                auto nested_paths = objectPaths(*value_carrier);
                auto shape = ofPaths(nested_paths.get(), objectMemberPath(name), value_carrier->row);
                shape.object_paths = std::move(nested_paths);
                shape.object_type = value_carrier->type;
                shape.owned_value = value_carrier->owned;
                return shape;
            }
            return {};
        }
        if (!paths)
            return {};
        if (paths->sets(row, path, /* exactly = */ true))
            return paths->typedValue(row, path).member(name);
        return ofPaths(paths, paths->memberPath(path, name), row);
    }

    PatchShape PatchShape::memberAt(size_t index, std::optional<std::string_view> name) const
    {
        if (paths && paths->sets(row, path, /* exactly = */ true))
            return paths->typedValue(row, path).memberAt(index, name);
        if (value)
        {
            /// An entry of a `Map` is taken by its position, which a CAST of the map keeps.
            const auto value_carrier = carrier();
            if (const auto * map_type = value_carrier ? typeid_cast<const DataTypeMap *>(value_carrier->type.get()) : nullptr)
            {
                const auto & map = assert_cast<const ColumnMap &>(*value_carrier->column);
                const size_t start = map.getNestedColumn().getOffsets()[static_cast<ssize_t>(value_carrier->row) - 1];
                return ofValue(map.getNestedData().getColumn(1), map_type->getValueType(), start + index, escape_dots_in_keys, value_carrier->owned);
            }
        }
        if (name)
            return member(*name);
        if (node && index < node->MemberCount())
            return ofNode(&(node->MemberBegin() + index)->value);
        return {};
    }

    std::optional<PatchShape> PatchShape::atPath(std::string_view names, bool escaped_dots) const
    {
        for (size_t end = names.find('.');; end = names.find('.', end + 1))
        {
            const String name(names.substr(0, end));
            const String key = escaped_dots ? unescapeDotInJSONKey(name) : name;
            if (isSet(key))
            {
                auto shape = member(key);
                if (end == std::string_view::npos)
                    return shape;
                if (auto below = shape.atPath(names.substr(end + 1), escaped_dots))
                    return below;
            }
            if (end == std::string_view::npos || escaped_dots)
                return std::nullopt;
        }
    }

    /// The paths of a `JSON` value that one patch object changes.
    struct PatchOps
    {
        /// Paths the patch sets to a value which is not an object: the values at and below them are replaced.
        VectorWithMemoryTracking<StringWithMemoryTracking> replaced;
        /// Paths the patch sets to an object: a value at exactly such a path is replaced by the object.
        VectorWithMemoryTracking<StringWithMemoryTracking> dropped;
        /// Typed paths holding an object that the object of the patch is merged into.
        VectorWithMemoryTracking<std::pair<StringWithMemoryTracking, PatchShape>> merged;
        /// The parsed patch, while `merged` points into it or it is split into its members.
        std::unique_ptr<TrackedDocument> document;
        /// The patch sets a path twice or a path below a value it replaces, so its members are applied one by one.
        bool member_by_member = false;
        /// Objects that change no element of a `Tuple` typed path were removed from the patch.
        bool pruned = false;

        [[nodiscard]] bool changesNothing() const { return replaced.empty() && dropped.empty() && merged.empty(); }

        [[nodiscard]] bool isReplaced(std::string_view path) const { return std::binary_search(replaced.begin(), replaced.end(), path); }

        [[nodiscard]] bool removes(std::string_view path) const
        {
            if (std::binary_search(dropped.begin(), dropped.end(), path))
                return true;

            for (size_t dot = path.find('.');; dot = path.find('.', dot + 1))
            {
                if (isReplaced(path.substr(0, dot)))
                    return true;
                if (dot == std::string_view::npos)
                    return false;
            }
        }

        [[nodiscard]] const PatchShape * findMerged(std::string_view path) const
        {
            auto it = std::lower_bound(merged.begin(), merged.end(), path, [](const auto & lhs, std::string_view rhs) { return lhs.first < rhs; });
            return it != merged.end() && it->first == path ? &it->second : nullptr;
        }
    };

    /// Merges patches into a column of the `JSON` type path by path, by RFC 7396 on the stored paths. The values of a
    /// patch are converted to the type by CAST, as `::JSON` parses a `String` patch.
    class ObjectMergePatcher
    {
    public:
        ObjectMergePatcher(const DataTypePtr & type_, const FunctionConvertSettingsPtr & convert_settings_, bool escape_dots_in_keys_, bool descend_into_typed_paths_)
            : type(type_)
            , typed_paths(assert_cast<const DataTypeObject &>(*type_).getTypedPaths())
            , convert_settings(convert_settings_)
            , escape_dots_in_keys(escape_dots_in_keys_)
            , descend_into_typed_paths(descend_into_typed_paths_)
        {
        }

        /// Applies a column of `String` patches.
        [[nodiscard]] ColumnPtr apply(const ColumnPtr & column, const ColumnPtr & patches_column, size_t rows) const
        {
            const auto * patches_const = typeid_cast<const ColumnConst *>(patches_column.get());
            const ColumnPtr patches_data = patches_const ? patches_const->getDataColumnPtr() : patches_column;
            const auto & patches = getStringColumn(*patches_data);
            const bool patch_is_const = patches_const != nullptr;

            VectorWithMemoryTracking<PatchOps> ops(patch_is_const ? 1 : rows);
            bool changes_anything = false;
            bool has_member_by_member = false;
            /// The patches without the removed objects, if some are removed.
            ColumnString::MutablePtr pruned_patches;
            String path;
            for (size_t i = 0; i < ops.size(); ++i)
            {
                TrackedDocument document;
                parseJSONDocument(patches.getDataAt(i), document);
                auto & row_ops = ops[i];
                row_ops.member_by_member = !collectPatchOps(document, path, true, row_ops) || !sortAndCheck(row_ops);
                path.clear();
                if (row_ops.pruned && !pruned_patches)
                {
                    pruned_patches = ColumnString::create();
                    pruned_patches->insertRangeFrom(patches, 0, i);
                }
                if (pruned_patches)
                {
                    if (row_ops.pruned)
                        writeJSONDocument(document, *pruned_patches);
                    else
                        pruned_patches->insertFrom(patches, i);
                }
                /// The members of the document stay where they are when it is moved, so `merged` still points into it.
                if (row_ops.member_by_member || !row_ops.merged.empty())
                    row_ops.document = std::make_unique<TrackedDocument>(std::move(document));
                changes_anything |= !row_ops.changesNothing();
                has_member_by_member |= row_ops.member_by_member;
            }

            if (has_member_by_member)
                return applyMemberByMember(column, patches, ops, patch_is_const, rows);

            if (!changes_anything)
                return column;

            const ColumnPtr texts = pruned_patches ? ColumnPtr(std::move(pruned_patches)) : patches_data;
            const auto values = castColumnTo(texts, std::make_shared<DataTypeString>(), type, convert_settings);
            return compose(column, ops, *values, patch_is_const, rows);
        }

        /// Applies a column of patches of the `JSON` type `patch_type`: their paths overlay the stored paths.
        [[nodiscard]] ColumnPtr applyObjectPatch(
            const ColumnPtr & column, const ColumnPtr & patches_column, const DataTypePtr & patch_type, size_t rows, const PatchShape * parent) const
        {
            const auto * patches_const = typeid_cast<const ColumnConst *>(patches_column.get());
            const auto [patches_data, patches_type] = dropNoOpTuplePaths(patches_const ? patches_const->getDataColumnPtr() : patches_column, patch_type);
            const bool patch_is_const = patches_const != nullptr;
            const JSONPatchPaths paths(
                assert_cast<const ColumnObject &>(*patches_data), assert_cast<const DataTypeObject &>(*patches_type), parent, escape_dots_in_keys);

            VectorWithMemoryTracking<PatchOps> ops(patch_is_const ? 1 : rows);
            bool changes_anything = false;
            for (size_t i = 0; i < ops.size(); ++i)
            {
                auto & row_ops = ops[i];
                paths.forEach(i, [&](std::string_view path) { addObjectPatchPath(path, i, paths, row_ops); });
                sortUnique(row_ops);

                /// A typed path below a path the patch replaces takes its value from the patch.
                VectorWithMemoryTracking<StringWithMemoryTracking> replaced_below;
                for (const auto & [typed_path, _] : typed_paths)
                {
                    if (row_ops.isReplaced(typed_path) || row_ops.findMerged(typed_path))
                        continue;
                    for (size_t dot = typed_path.find('.'); dot != String::npos; dot = typed_path.find('.', dot + 1))
                    {
                        if (row_ops.isReplaced(std::string_view(typed_path).substr(0, dot)))
                        {
                            replaced_below.emplace_back(typed_path);
                            break;
                        }
                    }
                }
                if (!replaced_below.empty())
                {
                    row_ops.replaced.insert(row_ops.replaced.end(), replaced_below.begin(), replaced_below.end());
                    std::sort(row_ops.replaced.begin(), row_ops.replaced.end());
                }

                changes_anything |= !row_ops.changesNothing();
            }

            if (!changes_anything)
                return column;

            const auto values = castColumnTo(patches_data, patches_type, type, convert_settings);
            return compose(column, ops, *values, patch_is_const, rows);
        }

    private:
        [[nodiscard]] ColumnPtr compose(
            const ColumnPtr & column, const VectorWithMemoryTracking<PatchOps> & ops, const IColumn & values_column, bool values_are_const, size_t rows) const
        {
            const auto & object = assert_cast<const ColumnObject &>(*column);
            const auto & values = assert_cast<const ColumnObject &>(values_column);
            auto get_ops = [&](size_t row) -> const PatchOps & { return ops[values_are_const ? 0 : row]; };
            auto get_value_row = [&](size_t row) { return values_are_const ? 0 : row; };

            /// A typed path takes the value of the patch, merged into its value if it holds an object, or the default value
            /// of its type if the patch removes it.
            UnorderedMapWithMemoryTracking<String, MutableColumnPtr> new_typed_columns;
            for (const auto & [typed_path, typed_column] : object.getTypedPaths())
            {
                const auto & path_type = typed_paths.at(typed_path);
                const auto & value_column = *values.getTypedPaths().find(typed_path)->second;
                MutableColumnPtr result;
                if (values_are_const && !ops[0].findMerged(typed_path))
                {
                    if (ops[0].isReplaced(typed_path))
                    {
                        result = typed_column->cloneEmpty();
                        result->insertManyFrom(value_column, 0, rows);
                    }
                    else if (ops[0].removes(typed_path))
                    {
                        result = typed_column->cloneEmpty();
                        path_type->insertManyDefaultsInto(*result, rows);
                    }
                }
                else
                {
                    for (size_t i = 0; i < rows; ++i)
                    {
                        const auto & row_ops = get_ops(i);
                        const auto * merged = row_ops.findMerged(typed_path);
                        const bool from_patch = row_ops.isReplaced(typed_path);
                        if (!merged && !from_patch && !row_ops.removes(typed_path))
                        {
                            if (result)
                                result->insertFrom(*typed_column, i);
                            continue;
                        }

                        if (!result)
                        {
                            result = typed_column->cloneEmpty();
                            result->reserve(rows);
                            result->insertRangeFrom(*typed_column, 0, i);
                        }

                        if (merged)
                            mergeValue(path_type, *typed_column, i, value_column, get_value_row(i), *merged, *result);
                        else if (from_patch)
                            result->insertFrom(value_column, get_value_row(i));
                        else
                            path_type->insertDefaultInto(*result);
                    }
                }

                if (result)
                    new_typed_columns.emplace(typed_path, std::move(result));
            }

            const auto & value_dynamic_paths = values.getDynamicPaths();
            const auto [value_shared_paths, value_shared_values] = values.getSharedDataPathsAndValues();
            const auto & value_shared_offsets = values.getSharedDataOffsets();
            auto find_in_value_shared_data = [&](std::string_view value_path, size_t value_row) -> std::optional<size_t>
            {
                const size_t start = value_shared_offsets[static_cast<ssize_t>(value_row) - 1];
                const size_t end = value_shared_offsets[value_row];
                const size_t pos = ColumnObject::findPathLowerBoundInSharedData(value_path, *value_shared_paths, start, end);
                if (pos < end && value_shared_paths->getDataAt(pos) == value_path)
                    return pos;
                return std::nullopt;
            };

            /// A dynamic path takes the value of the patch, or NULL if the patch removes it. It stays a dynamic path
            /// even if all its values are NULL.
            UnorderedMapWithMemoryTracking<String, MutableColumnPtr> new_dynamic_columns;
            for (const auto & [dynamic_path, dynamic_column] : object.getDynamicPaths())
            {
                const IColumn * value_column = nullptr;
                if (auto it = value_dynamic_paths.find(dynamic_path); it != value_dynamic_paths.end())
                    value_column = it->second.get();

                /// Inserts the value of the patch, if the patch sets this path.
                auto insert_value = [&](IColumn & dest, size_t value_row)
                {
                    if (value_column)
                    {
                        if (value_column->isNullAt(value_row))
                            return false;
                        dest.insertFrom(*value_column, value_row);
                        return true;
                    }

                    auto pos = find_in_value_shared_data(dynamic_path, value_row);
                    if (!pos)
                        return false;
                    ColumnObject::deserializeValueFromSharedData(value_shared_values, *pos, dest);
                    return true;
                };

                MutableColumnPtr result;
                if (values_are_const)
                {
                    auto value = dynamic_column->cloneEmpty();
                    if (insert_value(*value, 0))
                    {
                        result = dynamic_column->cloneEmpty();
                        result->insertManyFrom(*value, 0, rows);
                    }
                    else if (ops[0].removes(dynamic_path) && dynamic_column->getNumberOfDefaultRows() != rows)
                    {
                        result = dynamic_column->cloneEmpty();
                        result->insertManyDefaults(rows);
                    }
                }
                else
                {
                    for (size_t i = 0; i < rows; ++i)
                    {
                        const auto & row_ops = get_ops(i);
                        auto ensure_result = [&]
                        {
                            if (result)
                                return;
                            result = dynamic_column->cloneEmpty();
                            result->reserve(rows);
                            result->insertRangeFrom(*dynamic_column, 0, i);
                        };

                        if (!row_ops.changesNothing())
                        {
                            const size_t value_row = get_value_row(i);
                            const bool has_value = value_column ? !value_column->isNullAt(value_row)
                                                                : find_in_value_shared_data(dynamic_path, value_row).has_value();
                            if (has_value)
                            {
                                ensure_result();
                                insert_value(*result, value_row);
                                continue;
                            }

                            if (row_ops.removes(dynamic_path) && !dynamic_column->isNullAt(i))
                            {
                                ensure_result();
                                result->insertDefault();
                                continue;
                            }
                        }

                        if (result)
                            result->insertFrom(*dynamic_column, i);
                    }
                }

                if (result)
                    new_dynamic_columns.emplace(dynamic_path, std::move(result));
            }

            /// New paths of the patch become dynamic paths while there are free ones, unless some row has shared data:
            /// a path cannot be both a dynamic path and in the shared data.
            VectorWithMemoryTracking<std::string_view> new_paths;
            for (const auto & [value_path, _] : value_dynamic_paths)
            {
                if (!object.getDynamicPaths().contains(value_path))
                    new_paths.push_back(value_path);
            }
            std::sort(new_paths.begin(), new_paths.end());

            const auto [shared_paths, shared_values] = object.getSharedDataPathsAndValues();
            const auto & shared_offsets = object.getSharedDataOffsets();
            const size_t max_dynamic_paths_upper_bound = std::max(
                std::min(object.getMaxDynamicPathsUpperBound(), values.getMaxDynamicPathsUpperBound()), object.getDynamicPaths().size());
            const size_t max_dynamic_paths = std::min(object.getMaxDynamicPaths(), max_dynamic_paths_upper_bound);
            size_t num_new_dynamic_paths = 0;
            if (shared_paths->empty() && max_dynamic_paths > object.getDynamicPaths().size())
                num_new_dynamic_paths = std::min(new_paths.size(), max_dynamic_paths - object.getDynamicPaths().size());

            for (size_t k = 0; k < num_new_dynamic_paths; ++k)
            {
                const auto & value_column = *value_dynamic_paths.find(new_paths[k])->second;
                auto result = ColumnDynamic::create(object.getMaxDynamicTypes());
                if (values_are_const)
                    result->insertManyFrom(value_column, 0, rows);
                else
                    result->insertRangeFrom(value_column, 0, rows);
                new_dynamic_columns.emplace(new_paths[k], std::move(result));
            }

            /// The other new paths go to the shared data.
            const std::span<const std::string_view> overflow_paths(new_paths.begin() + num_new_dynamic_paths, new_paths.end());
            auto overflow_paths_column = ColumnString::create();
            auto overflow_values_column = ColumnString::create();
            ColumnArray::Offsets overflow_offsets;
            if (!overflow_paths.empty())
            {
                VectorWithMemoryTracking<const ColumnDynamic *> overflow_columns;
                overflow_columns.reserve(overflow_paths.size());
                for (const auto overflow_path : overflow_paths)
                    overflow_columns.push_back(&assert_cast<const ColumnDynamic &>(*value_dynamic_paths.find(overflow_path)->second));

                const size_t num_value_rows = values_are_const ? 1 : rows;
                overflow_offsets.reserve(num_value_rows);
                for (size_t value_row = 0; value_row < num_value_rows; ++value_row)
                {
                    for (size_t k = 0; k < overflow_paths.size(); ++k)
                        ColumnObject::serializePathAndValueIntoSharedData(
                            overflow_paths_column.get(), overflow_values_column.get(), overflow_paths[k], *overflow_columns[k], value_row);
                    overflow_offsets.push_back(overflow_paths_column->size());
                }
            }

            /// The shared data entries the patch adds to a row, sorted by path.
            VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>> added;
            auto collect_added = [&](size_t value_row)
            {
                added.clear();
                for (size_t j = value_shared_offsets[static_cast<ssize_t>(value_row) - 1]; j < value_shared_offsets[value_row]; ++j)
                {
                    auto value_path = value_shared_paths->getDataAt(j);
                    if (!object.getDynamicPaths().contains(value_path))
                        added.emplace_back(value_path, value_shared_values->getDataAt(j));
                }

                if (overflow_paths.empty())
                    return;

                const size_t middle = added.size();
                for (size_t j = overflow_offsets[static_cast<ssize_t>(value_row) - 1]; j < overflow_offsets[value_row]; ++j)
                    added.emplace_back(overflow_paths_column->getDataAt(j), overflow_values_column->getDataAt(j));
                std::inplace_merge(
                    added.begin(), added.begin() + middle, added.end(), [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });
            };

            if (values_are_const)
                collect_added(0);

            const auto & shared_data = object.getSharedDataPtr();
            MutableColumnPtr new_shared_data;
            ColumnString * new_shared_paths = nullptr;
            ColumnString * new_shared_values = nullptr;
            ColumnArray::Offsets * new_shared_offsets = nullptr;
            VectorWithMemoryTracking<size_t> kept;
            for (size_t i = 0; i < rows; ++i)
            {
                const auto & row_ops = get_ops(i);
                const size_t start = shared_offsets[static_cast<ssize_t>(i) - 1];
                const size_t end = shared_offsets[i];
                bool row_changed = false;
                if (!row_ops.changesNothing())
                {
                    if (!values_are_const)
                        collect_added(i);

                    kept.clear();
                    for (size_t j = start; j < end; ++j)
                    {
                        if (!row_ops.removes(shared_paths->getDataAt(j)))
                            kept.push_back(j);
                    }
                    row_changed = !added.empty() || kept.size() != end - start;
                }

                if (!row_changed)
                {
                    if (new_shared_data)
                        new_shared_data->insertFrom(*shared_data, i);
                    continue;
                }

                if (!new_shared_data)
                {
                    new_shared_data = shared_data->cloneEmpty();
                    new_shared_data->reserve(rows);
                    new_shared_data->insertRangeFrom(*shared_data, 0, i);
                    std::tie(new_shared_paths, new_shared_values, new_shared_offsets)
                        = ColumnObject::getSharedDataPathsValuesAndOffsets(*new_shared_data);
                }

                auto insert_kept = [&](size_t j)
                {
                    new_shared_paths->insertFrom(*shared_paths, j);
                    new_shared_values->insertFrom(*shared_values, j);
                };

                /// On an equal path the value from the patch wins.
                size_t k = 0;
                for (const auto & [added_path, added_value] : added)
                {
                    for (; k < kept.size() && shared_paths->getDataAt(kept[k]) < added_path; ++k)
                        insert_kept(kept[k]);
                    if (k < kept.size() && shared_paths->getDataAt(kept[k]) == added_path)
                        ++k;
                    new_shared_paths->insertData(added_path.data(), added_path.size());
                    new_shared_values->insertData(added_value.data(), added_value.size());
                }
                for (; k < kept.size(); ++k)
                    insert_kept(kept[k]);
                new_shared_offsets->push_back(new_shared_paths->size());
            }

            if (new_typed_columns.empty() && new_dynamic_columns.empty() && !new_shared_data)
                return column;

            /// The columns that did not change are copied, as `ColumnObject::create` does for shared columns.
            auto take_column = [](UnorderedMapWithMemoryTracking<String, MutableColumnPtr> & new_columns, const String & name, ColumnPtr old_column)
            {
                if (auto it = new_columns.find(name); it != new_columns.end())
                    return std::move(it->second);
                return IColumn::mutate(std::move(old_column));
            };

            UnorderedMapWithMemoryTracking<String, MutableColumnPtr> result_typed_paths;
            result_typed_paths.reserve(object.getTypedPaths().size());
            for (const auto & [typed_path, typed_column] : object.getTypedPaths())
                result_typed_paths.emplace(typed_path, take_column(new_typed_columns, typed_path, typed_column));

            UnorderedMapWithMemoryTracking<String, MutableColumnPtr> result_dynamic_paths;
            result_dynamic_paths.reserve(object.getDynamicPaths().size() + num_new_dynamic_paths);
            for (const auto & [dynamic_path, dynamic_column] : object.getDynamicPaths())
                result_dynamic_paths.emplace(dynamic_path, take_column(new_dynamic_columns, dynamic_path, dynamic_column));
            for (size_t k = 0; k < num_new_dynamic_paths; ++k)
            {
                String new_path(new_paths[k]);
                auto it = new_dynamic_columns.find(new_path);
                result_dynamic_paths.emplace(std::move(new_path), std::move(it->second));
            }

            auto result_shared_data = new_shared_data ? std::move(new_shared_data) : IColumn::mutate(shared_data);
            /// Non-empty shared data locks the dynamic paths: a path added later could already be in the shared data.
            const size_t result_max_dynamic_paths
                = assert_cast<const ColumnArray &>(*result_shared_data).getData().empty() ? max_dynamic_paths : result_dynamic_paths.size();

            return ColumnObject::create(
                std::move(result_typed_paths),
                std::move(result_dynamic_paths),
                std::move(result_shared_data),
                result_max_dynamic_paths,
                max_dynamic_paths_upper_bound,
                object.getGlobalMaxDynamicPaths(),
                object.getMaxDynamicTypes());
        }

        /// Applies each patch that sets a path twice or a path below a value it replaces as a series of patches of one
        /// member each, in order. Each patch of the series sets each path once.
        [[nodiscard]] ColumnPtr applyMemberByMember(
            ColumnPtr column, const ColumnString & patches, const VectorWithMemoryTracking<PatchOps> & ops, bool patch_is_const, size_t rows) const
        {
            auto pieces = ColumnString::create();
            VectorWithMemoryTracking<size_t> pieces_offsets;
            pieces_offsets.reserve(ops.size());
            VectorWithMemoryTracking<const TrackedValue::Member *> chain;
            size_t num_passes = 1;
            for (size_t i = 0; i < ops.size(); ++i)
            {
                const size_t start = pieces->size();
                if (ops[i].member_by_member)
                {
                    nullReplacedMembers(*ops[i].document);
                    splitMembers(*ops[i].document, chain, *pieces);
                }
                else
                    pieces->insertFrom(patches, i);
                pieces_offsets.push_back(pieces->size());
                num_passes = std::max(num_passes, pieces->size() - start);
            }

            for (size_t pass = 0; pass < num_passes; ++pass)
            {
                auto pass_patches = ColumnString::create();
                for (size_t i = 0; i < ops.size(); ++i)
                {
                    const size_t start = i == 0 ? 0 : pieces_offsets[i - 1];
                    if (start + pass < pieces_offsets[i])
                        pass_patches->insertFrom(*pieces, start + pass);
                    else
                        pass_patches->insertData("{}", 2);
                }

                ColumnPtr pass_column = patch_is_const ? ColumnPtr(ColumnConst::create(std::move(pass_patches), rows)) : ColumnPtr(std::move(pass_patches));
                column = apply(column, pass_column, rows);
            }
            return column;
        }

        /// Sets to null each member that a later member with the same name replaces, so that the series of patches
        /// never reads a value as the type that the patch itself replaces. A null keeps the position of the member.
        static void nullReplacedMembers(TrackedValue & object)
        {
            /// The last member with each name, and the last one with a value which is not an object.
            UnorderedMapWithMemoryTracking<std::string_view, std::pair<size_t, std::optional<size_t>>> last;
            size_t index = 0;
            for (auto it = object.MemberBegin(); it != object.MemberEnd(); ++it, ++index)
            {
                auto & [last_member, last_value] = last[memberName(*it)];
                last_member = index;
                if (!it->value.IsObject())
                    last_value = index;
            }

            index = 0;
            for (auto it = object.MemberBegin(); it != object.MemberEnd(); ++it, ++index)
            {
                const auto & [last_member, last_value] = last.at(memberName(*it));
                if (last_member > index && (!it->value.IsObject() || (last_value && *last_value > index)))
                    it->value.SetNull();
                else if (it->value.IsObject())
                    nullReplacedMembers(it->value);
            }
        }

        /// Appends to `pieces` the members of `object`, reached through the members `chain`, as patches of one member
        /// each. A member whose object sets a path twice or a path below a value it replaces is split further.
        void splitMembers(const TrackedValue & object, VectorWithMemoryTracking<const TrackedValue::Member *> & chain, ColumnString & pieces) const
        {
            for (auto it = object.MemberBegin(); it != object.MemberEnd(); ++it)
            {
                chain.push_back(&*it);

                TrackedDocument piece(rapidjson::kObjectType);
                auto & allocator = piece.GetAllocator();
                TrackedValue * level = &piece;
                for (size_t k = 0; k < chain.size(); ++k)
                {
                    TrackedValue key(chain[k]->name, allocator);
                    TrackedValue value = k + 1 < chain.size() ? TrackedValue(rapidjson::kObjectType) : TrackedValue(chain[k]->value, allocator);
                    level->AddMember(key, value, allocator);
                    level = &(level->MemberEnd() - 1)->value;
                }

                PatchOps piece_ops;
                String path;
                if (it->value.IsObject() && (!collectPatchOps(piece, path, true, piece_ops) || !sortAndCheck(piece_ops)))
                    splitMembers(it->value, chain, pieces);
                else
                    writeJSONDocument(piece, pieces);

                chain.pop_back();
            }
        }

        /// Collects the paths the members of `object` change, assigning them to paths as the parser of the type does.
        /// Returns false if the patch has to be applied member by member.
        bool collectPatchOps(TrackedValue & object, String & path, bool is_root, PatchOps & ops) const
        {
            for (auto it = object.MemberBegin(); it != object.MemberEnd();)
            {
                const size_t parent_size = path.size();
                if (!is_root)
                    path += '.';
                String key(it->name.GetString(), it->name.GetStringLength());
                path += escape_dots_in_keys ? escapeDotInJSONKey(key) : key;

                auto & value = it->value;
                if (!value.IsObject())
                {
                    ops.replaced.emplace_back(std::string_view(path));
                }
                else if (const auto * path_type = findTypedValuePath(path))
                {
                    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(*path_type).get());
                    if (tuple_type && tuple_type->hasExplicitNames() && pruneTupleObject(value, *tuple_type, ops.pruned))
                    {
                        ops.pruned = true;
                        it = object.EraseMember(it);
                        path.resize(parent_size);
                        continue;
                    }

                    if (canHoldObject(*path_type))
                    {
                        ops.merged.emplace_back(std::string_view(path), PatchShape::ofNode(&value));
                        if (hasDuplicateMembers(value))
                            return false;
                    }
                    else
                    {
                        ops.replaced.emplace_back(std::string_view(path));
                    }
                }
                else
                {
                    ops.dropped.emplace_back(std::string_view(path));
                    if (!collectPatchOps(value, path, false, ops))
                        return false;
                }

                path.resize(parent_size);
                ++it;
            }
            return true;
        }

        /// Removes the objects that change no element of a named `Tuple` from an object set on it, and returns whether
        /// the object itself changes no element. The parser of the type cannot read such an object.
        static bool pruneTupleObject(TrackedValue & object, const DataTypeTuple & tuple_type, bool & pruned)
        {
            bool sets_element = false;
            for (auto it = object.MemberBegin(); it != object.MemberEnd();)
            {
                if (const auto position = tuple_type.tryGetPositionByName(memberName(*it)))
                {
                    const auto * element_type = typeid_cast<const DataTypeTuple *>(removeNullable(tuple_type.getElement(*position)).get());
                    if (element_type && element_type->hasExplicitNames() && it->value.IsObject() && pruneTupleObject(it->value, *element_type, pruned))
                    {
                        pruned = true;
                        it = object.EraseMember(it);
                        continue;
                    }
                    sets_element = true;
                }
                ++it;
            }
            return !sets_element;
        }

        /// Whether `path` is below a named `Tuple` typed path and names no element at some level. Such a path changes
        /// nothing, and the parser of the type cannot read an object without elements of the tuple.
        [[nodiscard]] bool namesNoTupleElement(std::string_view path) const
        {
            for (size_t dot = path.find('.'); dot != std::string_view::npos; dot = path.find('.', dot + 1))
            {
                const auto * typed = findTypedValuePath(String(path.substr(0, dot)));
                if (!typed)
                    continue;
                const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(*typed).get());
                if (tuple_type && tuple_type->hasExplicitNames() && namesNoElement(*tuple_type, path.substr(dot + 1)))
                    return true;
            }
            return false;
        }

        /// Whether the path `rest` below a value of the named `Tuple` names no element at some level. An element name
        /// may contain dots unless they are escaped.
        [[nodiscard]] bool namesNoElement(const DataTypeTuple & tuple_type, std::string_view rest) const
        {
            for (size_t end = rest.find('.');; end = rest.find('.', end + 1))
            {
                const auto name = rest.substr(0, end);
                const auto position = tuple_type.tryGetPositionByName(escape_dots_in_keys ? unescapeDotInJSONKey(String(name)) : String(name));
                if (position)
                {
                    const auto * element_type = typeid_cast<const DataTypeTuple *>(removeNullable(tuple_type.getElement(*position)).get());
                    if (end == std::string_view::npos || !element_type || !element_type->hasExplicitNames()
                        || !namesNoElement(*element_type, rest.substr(end + 1)))
                        return false;
                }
                if (end == std::string_view::npos || escape_dots_in_keys)
                    return true;
            }
        }

        /// Whether a typed value of the type `value_type` at `path` changes no element of a named `Tuple` typed path at `path`.
        [[nodiscard]] bool typedValueNamesNoElement(const String & path, const IDataType & value_type) const
        {
            const auto * typed = findTypedValuePath(path);
            if (!typed)
                return false;
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(*typed).get());
            const auto * value_tuple_type = typeid_cast<const DataTypeTuple *>(&value_type);
            return tuple_type && tuple_type->hasExplicitNames() && value_tuple_type && value_tuple_type->hasExplicitNames()
                && tupleNamesNoElement(*tuple_type, *value_tuple_type);
        }

        /// Whether an object of the type of the named `Tuple` `value` changes no element of the named `Tuple` `tuple`.
        static bool tupleNamesNoElement(const DataTypeTuple & tuple, const DataTypeTuple & value)
        {
            for (size_t i = 0; i < value.getElements().size(); ++i)
            {
                const auto position = tuple.tryGetPositionByName(value.getElementNames()[i]);
                if (!position)
                    continue;
                const auto * element_type = typeid_cast<const DataTypeTuple *>(removeNullable(tuple.getElement(*position)).get());
                const auto * value_element_type = typeid_cast<const DataTypeTuple *>(value.getElement(i).get());
                if (!element_type || !element_type->hasExplicitNames() || !value_element_type || !value_element_type->hasExplicitNames()
                    || !tupleNamesNoElement(*element_type, *value_element_type))
                    return false;
            }
            return true;
        }

        /// Removes from a patch of the `JSON` type the paths that name no element of a `Tuple` typed path, and returns the
        /// patch with its type.
        [[nodiscard]] std::pair<ColumnPtr, DataTypePtr> dropNoOpTuplePaths(const ColumnPtr & patches, const DataTypePtr & patch_type) const
        {
            const auto & patch = assert_cast<const ColumnObject &>(*patches);
            const auto [shared_paths, shared_values] = patch.getSharedDataPathsAndValues();
            const auto & object_type = assert_cast<const DataTypeObject &>(*patch_type);
            auto drops_typed_path = [&](const String & path)
            {
                return namesNoTupleElement(path) || typedValueNamesNoElement(path, *object_type.getTypedPaths().at(path));
            };
            bool drops_anything = std::ranges::any_of(patch.getTypedPaths(), [&](const auto & entry) { return drops_typed_path(entry.first); })
                || std::ranges::any_of(patch.getDynamicPaths(), [&](const auto & entry) { return namesNoTupleElement(entry.first); });
            for (size_t j = 0; !drops_anything && j < shared_paths->size(); ++j)
                drops_anything = namesNoTupleElement(shared_paths->getDataAt(j));
            if (!drops_anything)
                return {patches, patch_type};

            UnorderedMapWithMemoryTracking<String, ColumnPtr> dynamic_paths;
            for (const auto & [path, column] : patch.getDynamicPaths())
            {
                if (!namesNoTupleElement(path))
                    dynamic_paths.emplace(path, column);
            }

            auto shared_data = patch.getSharedDataPtr()->cloneEmpty();
            auto [new_shared_paths, new_shared_values, new_shared_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets(*shared_data);
            const auto & shared_offsets = patch.getSharedDataOffsets();
            for (size_t i = 0; i < patch.size(); ++i)
            {
                for (size_t j = shared_offsets[static_cast<ssize_t>(i) - 1]; j < shared_offsets[i]; ++j)
                {
                    if (!namesNoTupleElement(shared_paths->getDataAt(j)))
                    {
                        new_shared_paths->insertFrom(*shared_paths, j);
                        new_shared_values->insertFrom(*shared_values, j);
                    }
                }
                new_shared_offsets->push_back(new_shared_paths->size());
            }

            DataTypeObject::TypedPathsMap typed_path_types;
            auto shared_typed_paths = object_type.getSharedTypedPaths();
            UnorderedMapWithMemoryTracking<String, ColumnPtr> typed_paths_of_patch;
            for (const auto & [path, column] : patch.getTypedPaths())
            {
                if (drops_typed_path(path))
                    shared_typed_paths.erase(path);
                else
                {
                    typed_paths_of_patch.emplace(path, column);
                    typed_path_types.emplace(path, object_type.getTypedPaths().at(path));
                }
            }

            auto type_without_paths = std::make_shared<DataTypeObject>(
                object_type.getSchemaFormat(),
                std::move(typed_path_types),
                object_type.getPathsToSkip(),
                object_type.getPathRegexpsToSkip(),
                object_type.getMaxDynamicPaths(),
                object_type.getMaxDynamicTypes(),
                std::move(shared_typed_paths));
            auto column_without_paths = ColumnObject::create(
                typed_paths_of_patch,
                dynamic_paths,
                std::move(shared_data),
                patch.getMaxDynamicPaths(),
                patch.getMaxDynamicPathsUpperBound(),
                patch.getGlobalMaxDynamicPaths(),
                patch.getMaxDynamicTypes());
            return {std::move(column_without_paths), std::move(type_without_paths)};
        }

        /// Collects a path that a patch of the `JSON` type sets. The paths at or below a typed path that holds an object
        /// are merged into its value.
        void addObjectPatchPath(std::string_view path, size_t row, const JSONPatchPaths & paths, PatchOps & ops) const
        {
            String prefix;
            for (size_t dot = path.find('.');; dot = path.find('.', dot + 1))
            {
                prefix = path.substr(0, dot);
                if (isObjectValuePath(prefix))
                {
                    ops.merged.emplace_back(std::string_view(prefix), PatchShape::ofPaths(&paths, prefix, row));
                    path = prefix;
                    break;
                }
                if (dot == std::string_view::npos)
                {
                    ops.replaced.emplace_back(path);
                    break;
                }
            }

            /// An object over a value drops the value.
            for (size_t dot = path.find('.'); dot != std::string_view::npos; dot = path.find('.', dot + 1))
                ops.dropped.emplace_back(path.substr(0, dot));
        }

        static void sortUnique(PatchOps & ops)
        {
            auto sort_unique = [](auto & paths)
            {
                std::sort(paths.begin(), paths.end());
                paths.erase(std::unique(paths.begin(), paths.end()), paths.end());
            };
            sort_unique(ops.replaced);
            sort_unique(ops.dropped);
            auto by_path = [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; };
            std::sort(ops.merged.begin(), ops.merged.end(), by_path);
            ops.merged.erase(
                std::unique(ops.merged.begin(), ops.merged.end(), [](const auto & lhs, const auto & rhs) { return lhs.first == rhs.first; }),
                ops.merged.end());
        }

        /// Whether the patch sets a path twice (a duplicate key, or a key with a dot and the same nested key), or a value
        /// together with a path below it (a key with a dot).
        static bool sortAndCheck(PatchOps & ops)
        {
            std::sort(ops.replaced.begin(), ops.replaced.end());
            std::sort(ops.dropped.begin(), ops.dropped.end());
            std::sort(ops.merged.begin(), ops.merged.end(), [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });
            if (std::adjacent_find(ops.replaced.begin(), ops.replaced.end()) != ops.replaced.end()
                || std::adjacent_find(ops.dropped.begin(), ops.dropped.end()) != ops.dropped.end()
                || std::adjacent_find(ops.merged.begin(), ops.merged.end(), [](const auto & lhs, const auto & rhs) { return lhs.first == rhs.first; })
                    != ops.merged.end())
                return false;

            auto intersect = [](const auto & lhs, const auto & rhs)
            {
                auto lhs_it = lhs.begin();
                auto rhs_it = rhs.begin();
                while (lhs_it != lhs.end() && rhs_it != rhs.end())
                {
                    if (*lhs_it < *rhs_it)
                        ++lhs_it;
                    else if (*rhs_it < *lhs_it)
                        ++rhs_it;
                    else
                        return true;
                }
                return false;
            };
            if (intersect(ops.replaced, ops.dropped))
                return false;
            for (const auto & [merged_path, _] : ops.merged)
            {
                if (ops.isReplaced(merged_path) || std::binary_search(ops.dropped.begin(), ops.dropped.end(), merged_path))
                    return false;
            }

            StringWithMemoryTracking prefix;
            auto has_path_below = [&](const auto & paths)
            {
                auto it = std::lower_bound(paths.begin(), paths.end(), prefix);
                return it != paths.end() && it->starts_with(prefix);
            };
            auto has_merged_below = [&]
            {
                auto it = std::lower_bound(
                    ops.merged.begin(), ops.merged.end(), prefix, [](const auto & lhs, const auto & rhs) { return lhs.first < rhs; });
                return it != ops.merged.end() && it->first.starts_with(prefix);
            };
            for (const auto & replaced_path : ops.replaced)
            {
                prefix = replaced_path;
                prefix += '.';
                if (has_path_below(ops.replaced) || has_path_below(ops.dropped) || has_merged_below())
                    return false;
            }
            return true;
        }

        /// Whether an object of the patch, merged into a typed path, has two members with the same name at some level.
        static bool hasDuplicateMembers(const TrackedValue & root)
        {
            VectorWithMemoryTracking<const TrackedValue *> to_visit{&root};
            VectorWithMemoryTracking<std::string_view> names;
            while (!to_visit.empty())
            {
                const auto * object = to_visit.back();
                to_visit.pop_back();
                names.clear();
                for (auto it = object->MemberBegin(); it != object->MemberEnd(); ++it)
                {
                    names.push_back(memberName(*it));
                    if (it->value.IsObject())
                        to_visit.push_back(&it->value);
                }
                std::sort(names.begin(), names.end());
                if (std::adjacent_find(names.begin(), names.end()) != names.end())
                    return true;
            }
            return false;
        }

        [[nodiscard]] bool hasTypedPathWithPrefix(std::string_view prefix) const
        {
            return std::ranges::any_of(typed_paths, [&](const auto & typed_path) { return typed_path.first.starts_with(prefix); });
        }

        /// The type of the typed path `path` if the parser of the type reads an object at it as the value of the path;
        /// nullptr if `path` is not typed or the parser descends into the object to reach typed sub-paths.
        [[nodiscard]] const DataTypePtr * findTypedValuePath(const String & path) const
        {
            auto typed = typed_paths.find(path);
            if (typed == typed_paths.end() || (descend_into_typed_paths && hasTypedPathWithPrefix(path + ".")))
                return nullptr;
            return &typed->second;
        }

        /// Whether an object at `path` is the value of a typed path that can hold one.
        [[nodiscard]] bool isObjectValuePath(const String & path) const
        {
            const auto * path_type = findTypedValuePath(path);
            return path_type && canHoldObject(*path_type);
        }

        static bool canHoldObject(const DataTypePtr & path_type)
        {
            const auto nested_type = removeLowCardinality(removeNullable(path_type));
            return isObject(nested_type) || isMap(nested_type) || isTuple(nested_type) || isDynamic(nested_type) || isVariant(nested_type);
        }

        /// The value of the patch if the patch sets it as a typed value of the `JSON` type.
        static std::optional<PatchShape::Carrier> objectCarrier(const PatchShape & shape)
        {
            const auto typed_value = shape.typedValue();
            if (!typed_value.value)
                return std::nullopt;
            auto value_carrier = typed_value.carrier();
            if (!value_carrier || !isObject(value_carrier->type))
                return std::nullopt;
            return value_carrier;
        }

        /// Inserts into `result` the value `patch[patch_row]` merged into `stored[stored_row]` as RFC 7396 merges their
        /// text forms: a `Map` by key, a `Tuple` by element, a `JSON` path by path. A value that is not an object
        /// replaces the other one.
        void mergeValue(
            const DataTypePtr & value_type, const IColumn & stored, size_t stored_row, const IColumn & patch, size_t patch_row,
            const PatchShape & shape, IColumn & result) const
        {
            if (!shape.setsObject() || shape.isNull() || !isObjectValue(*value_type, stored, stored_row)
                || !isObjectValue(*value_type, patch, patch_row))
            {
                result.insertFrom(patch, patch_row);
                return;
            }

            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(value_type.get()))
            {
                auto & result_nullable = assert_cast<ColumnNullable &>(result);
                mergeValue(
                    nullable_type->getNestedType(), assert_cast<const ColumnNullable &>(stored).getNestedColumn(), stored_row,
                    assert_cast<const ColumnNullable &>(patch).getNestedColumn(), patch_row, shape, result_nullable.getNestedColumn());
                result_nullable.getNullMapData().push_back(false);
            }
            else if (const auto * map_type = typeid_cast<const DataTypeMap *>(value_type.get()))
            {
                mergeMaps(*map_type, assert_cast<const ColumnMap &>(stored), stored_row, assert_cast<const ColumnMap &>(patch), patch_row, shape, assert_cast<ColumnMap &>(result));
            }
            else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(value_type.get()))
            {
                const auto & stored_tuple = assert_cast<const ColumnTuple &>(stored);
                const auto & patch_tuple = assert_cast<const ColumnTuple &>(patch);
                auto & result_tuple = assert_cast<ColumnTuple &>(result);
                for (size_t k = 0; k < tuple_type->getElements().size(); ++k)
                {
                    const auto & name = tuple_type->getElementNames()[k];
                    if (shape.isSet(name))
                        mergeValue(tuple_type->getElement(k), stored_tuple.getColumn(k), stored_row, patch_tuple.getColumn(k), patch_row, shape.member(name), result_tuple.getColumn(k));
                    else
                        result_tuple.getColumn(k).insertFrom(stored_tuple.getColumn(k), stored_row);
                }
                result_tuple.addSize(1);
            }
            else if (isObject(value_type))
            {
                const ObjectMergePatcher patcher(value_type, convert_settings, escape_dots_in_keys, descend_into_typed_paths);
                ColumnPtr merged;
                if (shape.node)
                {
                    auto object_patch = ColumnString::create();
                    writeJSONDocument(*shape.node, *object_patch);
                    merged = patcher.apply(stored.cut(stored_row, 1), std::move(object_patch), 1);
                }
                else if (const auto object = objectCarrier(shape))
                {
                    merged = patcher.applyObjectPatch(stored.cut(stored_row, 1), object->column->cut(object->row, 1), object->type, 1, /* parent = */ nullptr);
                }
                else
                {
                    merged = patcher.applyObjectPatch(stored.cut(stored_row, 1), patch.cut(patch_row, 1), value_type, 1, &shape);
                }
                result.insertFrom(*merged, 0);
            }
            else if (isDynamic(value_type))
            {
                /// A value of another type replaces the stored one.
                const auto stored_type = assert_cast<const ColumnDynamic &>(stored).getTypeAt(stored_row);
                if (!stored_type->equals(*assert_cast<const ColumnDynamic &>(patch).getTypeAt(patch_row)))
                {
                    result.insertFrom(patch, patch_row);
                    return;
                }
                const auto stored_value = castColumnTo(stored.cut(stored_row, 1), value_type, stored_type, convert_settings);
                const auto patch_value = castColumnTo(patch.cut(patch_row, 1), value_type, stored_type, convert_settings);
                auto merged = stored_type->createColumn();
                mergeValue(stored_type, *stored_value, 0, *patch_value, 0, shape, *merged);
                result.insertFrom(*castColumnTo(std::move(merged), stored_type, value_type, convert_settings), 0);
            }
            else
            {
                const auto & variant_type = assert_cast<const DataTypeVariant &>(*value_type);
                const auto & stored_variant = assert_cast<const ColumnVariant &>(stored);
                const auto & patch_variant = assert_cast<const ColumnVariant &>(patch);
                const auto stored_discriminator = stored_variant.globalDiscriminatorAt(stored_row);
                const auto patch_discriminator = patch_variant.globalDiscriminatorAt(patch_row);
                const auto & stored_alternative = stored_variant.getVariantByGlobalDiscriminator(stored_discriminator);
                const auto & patch_alternative = patch_variant.getVariantByGlobalDiscriminator(patch_discriminator);
                const auto stored_offset = stored_variant.offsetAt(stored_row);
                const auto patch_offset = patch_variant.offsetAt(patch_row);
                if (stored_discriminator == patch_discriminator)
                {
                    const auto & alternative = variant_type.getVariant(stored_discriminator);
                    auto merged = alternative->createColumn();
                    mergeValue(alternative, stored_alternative, stored_offset, patch_alternative, patch_offset, shape, *merged);
                    assert_cast<ColumnVariant &>(result).insertIntoVariantFrom(stored_discriminator, *merged, 0);
                    return;
                }

                /// Objects of different alternatives are merged in the `JSON` alternative, which holds both.
                const auto & variants = variant_type.getVariants();
                const auto object_alternative = std::ranges::find_if(variants, [](const auto & variant) { return isObject(variant); });
                if (object_alternative == variants.end())
                {
                    result.insertFrom(patch, patch_row);
                    return;
                }
                const auto & object_type = *object_alternative;
                const auto stored_value = castColumnTo(
                    stored_alternative.cut(stored_offset, 1), variant_type.getVariant(stored_discriminator), object_type, convert_settings);
                const auto patch_value = castColumnTo(
                    patch_alternative.cut(patch_offset, 1), variant_type.getVariant(patch_discriminator), object_type, convert_settings);
                auto merged = object_type->createColumn();
                mergeValue(object_type, *stored_value, 0, *patch_value, 0, shape, *merged);
                assert_cast<ColumnVariant &>(result).insertIntoVariantFrom(
                    static_cast<ColumnVariant::Discriminator>(object_alternative - variants.begin()), *merged, 0);
            }
        }

        /// Merges by key, as the members of an object: an entry of the patch updates the first entry with its key, or is
        /// added after the others.
        void mergeMaps(
            const DataTypeMap & map_type, const ColumnMap & stored, size_t stored_row, const ColumnMap & patch, size_t patch_row,
            const PatchShape & shape, ColumnMap & result) const
        {
            const auto & stored_entries = stored.getNestedData();
            const auto & patch_entries = patch.getNestedData();
            const auto & stored_offsets = stored.getNestedColumn().getOffsets();
            const auto & patch_offsets = patch.getNestedColumn().getOffsets();
            const auto & patch_keys = patch_entries.getColumn(0);
            const auto & patch_values = patch_entries.getColumn(1);
            const bool keys_are_names = isString(removeLowCardinality(map_type.getKeyType()));

            struct Entry
            {
                const IColumn * keys;
                size_t key_row;
                const IColumn * values;
                size_t value_row;
            };
            VectorWithMemoryTracking<Entry> entries;
            for (size_t k = stored_offsets[static_cast<ssize_t>(stored_row) - 1]; k < stored_offsets[stored_row]; ++k)
                entries.push_back({&stored_entries.getColumn(0), k, &stored_entries.getColumn(1), k});

            /// The merged values, and copies of those that are merged again.
            MutableColumns merged_values;
            const size_t patch_start = patch_offsets[static_cast<ssize_t>(patch_row) - 1];
            for (size_t j = patch_start; j < patch_offsets[patch_row]; ++j)
            {
                auto it = std::find_if(entries.begin(), entries.end(), [&](const Entry & entry) { return entry.keys->compareAt(entry.key_row, j, patch_keys, 1) == 0; });
                if (it == entries.end())
                {
                    entries.push_back({&patch_keys, j, &patch_values, j});
                    continue;
                }

                const std::optional<std::string_view> name = keys_are_names ? std::optional(patch_keys.getDataAt(j)) : std::nullopt;
                auto & merged = merged_values.emplace_back(patch_values.cloneEmpty());
                mergeValue(map_type.getValueType(), *it->values, it->value_row, patch_values, j, shape.memberAt(j - patch_start, name), *merged);
                it->values = merged.get();
                it->value_row = 0;
            }

            auto & result_entries = result.getNestedData();
            for (const auto & entry : entries)
            {
                result_entries.getColumn(0).insertFrom(*entry.keys, entry.key_row);
                result_entries.getColumn(1).insertFrom(*entry.values, entry.value_row);
            }
            result_entries.addSize(entries.size());
            result.getNestedColumn().getOffsets().push_back(result_entries.size());
        }

        const DataTypePtr type;
        const DataTypeObject::TypedPathsMap & typed_paths;
        const FunctionConvertSettingsPtr convert_settings;
        const bool escape_dots_in_keys;
        const bool descend_into_typed_paths;
    };

    // select JSONMergePatch('{"a":1}','{"name": "joey"}','{"name": "tom"}','{"name": "zoey"}');
    //           ||
    //           \/
    // ┌───────────────────────┐
    // │ {"a":1,"name":"zoey"} │
    // └───────────────────────┘
    class FunctionJSONMergePatch final : public IFunction
    {
    public:
        static constexpr auto name = "JSONMergePatch";
        static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionJSONMergePatch>(context); }

        explicit FunctionJSONMergePatch(ContextPtr context)
            : convert_settings(createFunctionConvertSettings(context, FormatSettings::DateTimeOverflowBehavior::Saturate))
            , format_settings(context ? getFormatSettings(context) : FormatSettings{})
            , format_settings_hash(context ? getFormatSettingsHash(context->getSettingsRef()) : 0)
        {
        }

        [[nodiscard]] String getName() const override { return name; }

        /// The captured settings decide how a patch is converted to the `JSON` type, see `IFunctionBase::updateHash`.
        void updateHash(SipHash & hash) const override
        {
            hash.update(format_settings_hash);
            convert_settings->updateHash(hash);
        }

        [[nodiscard]] bool isVariadic() const override { return true; }
        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
        /// A `LowCardinality` dictionary always holds the type's default value at index 0, even when no
        /// row references it, so a function that throws on the default value must not be executed on
        /// the whole dictionary - it would fail on entirely valid data.
        [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(String, ...) -> String OR (T : JSON, [String | JSON], ...) -> T";
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            chassert(!arguments.empty());

            if (isObject(arguments[0].type))
                return executeForObject(arguments, input_rows_count);

            TrackedPoolAllocator allocator;

            const bool is_first_const = isColumnConst(*arguments[0].column);
            const auto * first_column_arg_string = is_first_const
                        ? checkAndGetColumnConstData<ColumnString>(arguments[0].column.get())
                        : checkAndGetColumn<ColumnString>(arguments[0].column.get());

            if (!first_column_arg_string)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Arguments of function {} must be strings", getName());

            VectorWithMemoryTracking<TrackedDocument> merged_jsons;
            merged_jsons.reserve(input_rows_count);

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto & merged_json = merged_jsons.emplace_back(rapidjson::Type::kObjectType, &allocator);
                parseJSONDocument(first_column_arg_string->getDataAt(is_first_const ? 0 : i), merged_json);
            }

            for (size_t col_idx = 1; col_idx < arguments.size(); ++col_idx)
            {
                const bool is_const = isColumnConst(*arguments[col_idx].column);
                const auto * column_arg_string = is_const
                            ? checkAndGetColumnConstData<ColumnString>(arguments[col_idx].column.get())
                            : checkAndGetColumn<ColumnString>(arguments[col_idx].column.get());

                if (!column_arg_string)
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Arguments of function {} must be strings", getName());

                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    TrackedDocument document(&allocator);
                    parseJSONDocument(column_arg_string->getDataAt(is_const ? 0 : i), document);
                    mergeObjects(merged_jsons[i], document, allocator);
                }
            }

            auto result = ColumnString::create();
            for (size_t i = 0; i < input_rows_count; ++i)
                writeJSONDocument(merged_jsons[i], *result);

            return result;
        }

    private:
        [[nodiscard]] ColumnPtr executeForObject(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
        {
            ColumnPtr result = arguments[0].column->convertToFullColumnIfConst();
            if (input_rows_count == 0)
                return result;

            const ObjectMergePatcher patcher(
                arguments[0].type,
                convert_settings,
                format_settings.json.json_type_escape_dots_in_keys,
                format_settings.json.type_json_allow_duplicated_key_with_literal_and_nested_object);
            for (size_t i = 1; i < arguments.size(); ++i)
            {
                if (isObject(arguments[i].type))
                    result = patcher.applyObjectPatch(result, arguments[i].column, arguments[i].type, input_rows_count, /* parent = */ nullptr);
                else
                    result = patcher.apply(result, arguments[i].column, input_rows_count);
            }
            return result;
        }

        const FunctionConvertSettingsPtr convert_settings;
        const FormatSettings format_settings;
        const UInt64 format_settings_hash;
    };

}

REGISTER_FUNCTION(JSONMergePatch)
{
    /// jsonMergePatch documentation
    FunctionDocumentation::Description description = R"(
Returns the merged JSON object string which is formed by merging multiple JSON objects.

If the first argument has the `JSON` type, the result has the same type.
The patches update the stored paths directly, without converting the value to text.
For a `JSON` first argument, `null` in a patch removes the path; a typed path, a key in a `Map` typed path, or an element of a `Tuple` typed path gets the default value instead.
A patch of the `JSON` type is merged path by path.
    )";
    FunctionDocumentation::Syntax syntax = "JSONMergePatch(json1[, json2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"json1[, json2, ...]", "One or more strings with valid JSON, or values of the `JSON` type.", {"String", "JSON"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the merged JSON object string, if the JSON object strings are valid. If the first argument has the `JSON` type, returns a value of the same type.",
        {"String", "JSON"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT JSONMergePatch('{"a":1}', '{"name": "joey"}', '{"name": "tom"}', '{"name": "zoey"}') AS res;
        )",
        R"(
┌─res───────────────────┐
│ {"a":1,"name":"zoey"} │
└───────────────────────┘
        )"
    },
    {
        "JSON type",
        R"(
SELECT JSONMergePatch('{"a":1,"b":{"c":2,"d":3}}'::JSON, '{"b":{"c":null},"e":4}') AS res, toTypeName(res) AS type;
        )",
        R"(
┌─res───────────────────────┬─type─┐
│ {"a":1,"b":{"d":3},"e":4} │ JSON │
└───────────────────────────┴──────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 10};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionJSONMergePatch>(documentation);

    factory.registerAlias("jsonMergePatch", "JSONMergePatch");
}

}

#endif
