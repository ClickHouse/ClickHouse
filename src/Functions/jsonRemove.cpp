#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/Serializations/SerializationDynamic.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <Formats/JSONExtractTree.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/JSONPath/ASTs/ASTJSONPath.h>
#include <Functions/JSONPath/ASTs/ASTJSONPathMemberAccess.h>
#include <Functions/JSONPath/ASTs/ASTJSONPathRange.h>
#include <Functions/JSONPath/ASTs/ASTJSONPathRoot.h>
#include <Functions/JSONPath/Parsers/ParserJSONPath.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromVector.h>
#include <Interpreters/Context.h>
#include <Parsers/Lexer.h>
#include <Common/JSONParsers/RapidJSONMemoryTrackerAllocator.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include "config.h"

#include <algorithm>
#include <span>
#include <string_view>
#include <utility>
#include <variant>

#if USE_RAPIDJSON

#define RAPIDJSON_PARSE_DEFAULT_FLAGS (kParseIterativeFlag)

#include <rapidjson/error/en.h>
#include <rapidjson/reader.h>
#include <Common/JSONParsers/RapidJSONParser.h>
#if USE_SIMDJSON
#include <Common/JSONParsers/SimdJSONParser.h>
#endif

namespace DB
{
namespace Setting
{
extern const SettingsBool allow_simdjson;
extern const SettingsUInt64 max_parser_backtracks;
extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int INCORRECT_DATA;
}

namespace
{
using TrackedReader = rapidjson::GenericReader<rapidjson::UTF8<char>, rapidjson::UTF8<char>, RapidJSONMemoryTrackerAllocator>;

struct PathStep
{
    enum class Type
    {
        Member,
        Index,
    };

    Type type;
    String member_name;
    UInt32 index = 0;
};

using ParsedPath = VectorWithMemoryTracking<PathStep>;
using ParsedPaths = VectorWithMemoryTracking<ParsedPath>;
using MemberNameLookup = UnorderedMapWithMemoryTracking<std::string_view, const String *>;

struct JSONSlice
{
    size_t offset = 0;
    size_t length = 0;
};

using JSONNodeIndex = size_t;

struct JSONObjectMember
{
    /// Points to a constant JSONPath name, or null if no path selects this key.
    const String * name = nullptr;
    JSONSlice raw_name;
    JSONNodeIndex value;
};

using JSONObjectMembers = VectorWithMemoryTracking<JSONObjectMember>;
using JSONArrayElements = VectorWithMemoryTracking<JSONNodeIndex>;

/// A node holds only the contents of its JSON type, avoiding two empty vectors for every scalar.
struct JSONNode
{
    using Value = std::variant<JSONSlice, JSONObjectMembers, JSONArrayElements>;
    Value value;
};

using JSONNodes = VectorWithMemoryTracking<JSONNode>;
using JSONNodeIndices = VectorWithMemoryTracking<JSONNodeIndex>;

struct JSONPathTraversalScratch
{
    JSONNodeIndices current;
    JSONNodeIndices next;
};

/// RapidJSON keeps an optimized local copy of MemoryStream while parsing strings and numbers,
/// so a SAX handler cannot observe its live cursor. This custom stream uses RapidJSON's default
/// reference semantics and remembers the start of each string token, letting the handler point
/// nodes directly at slices of the original JSON.
class JSONInputStream
{
public:
    using Ch = char;

    explicit JSONInputStream(std::string_view data_)
        : data(data_)
    {
    }

    void reset(std::string_view data_)
    {
        data = data_;
        position = 0;
        last_string_start = 0;
        in_string = false;
        escaped = false;
        in_exponent = false;
    }

    /// Even with kParseNumbersAsStringsFlag, RapidJSON rejects valid exponents above
    /// the double range. Give its parser zero exponent digits, while retaining the
    /// original bytes and offsets for JSONTreeBuilder's raw-number slices.
    [[nodiscard]] Ch Peek() const
    {
        if (position == data.size())
            return '\0';

        const Ch value = data[position];
        return maskExponentDigit(value);
    }

    Ch Take()
    {
        if (position == data.size())
            return '\0';

        const size_t offset = position;
        const Ch value = data[position];
        ++position;
        const Ch masked_value = maskExponentDigit(value);
        if (in_string)
        {
            if (escaped)
                escaped = false;
            else if (value == '\\')
                escaped = true;
            else if (value == '"')
                in_string = false;
        }
        else if (value == '"')
        {
            in_string = true;
            in_exponent = false;
            last_string_start = offset;
        }
        else if (in_exponent)
        {
            if (!isDigit(value) && value != '+' && value != '-')
                in_exponent = false;
        }
        else if (value == 'e' || value == 'E')
        {
            in_exponent = true;
        }

        return masked_value;
    }

    [[nodiscard]] size_t Tell() const { return position; }
    [[nodiscard]] size_t getLastStringStart() const { return last_string_start; }

    Ch * PutBegin() { return nullptr; }
    void Put(Ch) { }
    size_t PutEnd(Ch *) { return 0; }

private:
    static bool isDigit(Ch value) { return value >= '0' && value <= '9'; }
    [[nodiscard]] Ch maskExponentDigit(Ch value) const { return in_exponent && isDigit(value) ? '0' : value; }

    std::string_view data;
    size_t position = 0;
    size_t last_string_start = 0;
    bool in_string = false;
    bool escaped = false;
    bool in_exponent = false;
};

class JSONTreeBuilder : public rapidjson::BaseReaderHandler<rapidjson::UTF8<char>, JSONTreeBuilder>
{
public:
    JSONTreeBuilder(JSONInputStream & stream_, const MemberNameLookup & member_names_)
        : stream(stream_), member_names(member_names_)
    {
    }

    void reset()
    {
        stack.clear();
        nodes.clear();
        root = 0;
    }

    bool Null()
    {
        addScalarFromEnd(4);
        return true;
    }

    bool Bool(bool value)
    {
        addScalarFromEnd(value ? 4 : 5);
        return true;
    }

    bool RawNumber(const char *, rapidjson::SizeType length, bool)
    {
        addScalarFromEnd(length);
        return true;
    }

    bool String(const char *, rapidjson::SizeType, bool)
    {
        addNode(getRawStringSlice());
        return true;
    }

    bool StartObject()
    {
        const auto node = addNode(JSONObjectMembers{});
        stack.push_back({node, {}, {}});
        return true;
    }

    bool Key(const char * value, rapidjson::SizeType length, bool)
    {
        auto & frame = stack.back();
        /// RapidJSON already decoded the key; intern only keys referenced by JSONPaths.
        const auto it = member_names.find(std::string_view(value, length));
        frame.member_name = it == member_names.end() ? nullptr : it->second;
        frame.raw_member_name = getRawStringSlice();
        return true;
    }

    bool EndObject(rapidjson::SizeType)
    {
        stack.pop_back();
        return true;
    }

    bool StartArray()
    {
        const auto node = addNode(JSONArrayElements{});
        stack.push_back({node, {}, {}});
        return true;
    }

    bool EndArray(rapidjson::SizeType)
    {
        stack.pop_back();
        return true;
    }

    JSONNodes & getNodes() { return nodes; }
    [[nodiscard]] JSONNodeIndex getRoot() const { return root; }

private:
    struct ContainerFrame
    {
        JSONNodeIndex node;
        const ::String * member_name = nullptr;
        JSONSlice raw_member_name;
    };

    using ContainerStack = VectorWithMemoryTracking<ContainerFrame>;

    [[nodiscard]] JSONSlice getRawStringSlice() const
    {
        const size_t end_offset = stream.Tell();
        const size_t start_offset = stream.getLastStringStart();
        return {start_offset, end_offset - start_offset};
    }

    void addScalarFromEnd(size_t length)
    {
        const size_t end_offset = stream.Tell();
        addNode(JSONSlice{end_offset - length, length});
    }

    JSONNodeIndex addNode(JSONNode::Value value)
    {
        nodes.push_back({std::move(value)});

        const auto node_index = nodes.size() - 1;
        if (stack.empty())
        {
            root = node_index;
            return node_index;
        }

        auto & frame = stack.back();
        auto & parent = nodes[frame.node];
        if (auto * members = std::get_if<JSONObjectMembers>(&parent.value))
        {
            members->push_back({frame.member_name, frame.raw_member_name, node_index});
            frame.member_name = nullptr;
        }
        else
        {
            std::get<JSONArrayElements>(parent.value).push_back(node_index);
        }

        return node_index;
    }

    JSONInputStream & stream;
    const MemberNameLookup & member_names;
    JSONNodes nodes;
    ContainerStack stack;
    JSONNodeIndex root = 0;
};

ParsedPath parseJSONPath(const String & path, uint32_t parse_depth, uint32_t parse_backtracks)
{
    Tokens tokens(path.data(), path.data() + path.size());
    IParser::Pos token_iterator(tokens, parse_depth, parse_backtracks);

    Expected expected;
    ASTPtr ast;
    ParserJSONPath parser;
    if (!parser.parse(token_iterator, ast, expected))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unable to parse JSONPath '{}' for function JSONRemove", path);

    const auto * json_path = ast ? ast->as<ASTJSONPath>() : nullptr;
    if (!json_path || !json_path->jsonpath_query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid JSONPath for function JSONRemove: {}", path);

    const auto & children = json_path->jsonpath_query->children;
    if (children.empty() || !typeid_cast<const ASTJSONPathRoot *>(children.front().get()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid JSONPath for function JSONRemove: {}", path);

    ParsedPath result;
    result.reserve(children.size() - 1);

    for (size_t i = 1; i < children.size(); ++i)
    {
        const auto * member = typeid_cast<const ASTJSONPathMemberAccess *>(children[i].get());
        if (member)
        {
            result.push_back({PathStep::Type::Member, member->member_name, 0});
            continue;
        }

        const auto * range = typeid_cast<const ASTJSONPathRange *>(children[i].get());
        if (range && !range->is_star && range->ranges.size() == 1)
        {
            const auto [begin, end] = range->ranges.front();
            if (end > begin && end - begin == 1)
            {
                result.push_back({PathStep::Type::Index, {}, begin});
                continue;
            }
        }

        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "JSONPath '{}' must select one object member or one array "
            "element for function JSONRemove",
            path);
    }

    if (result.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "JSONPath '{}' cannot remove the root value", path);

    return result;
}

void collectNextNodes(
    const JSONNodes & nodes,
    const JSONNodeIndices & parent_indices,
    const PathStep & step,
    JSONNodeIndices & next_parent_indices)
{
    next_parent_indices.clear();

    for (const auto parent_index : parent_indices)
    {
        const auto & parent = nodes[parent_index];
        if (step.type == PathStep::Type::Member)
        {
            if (const auto * members = std::get_if<JSONObjectMembers>(&parent.value))
            {
                for (const auto & member : *members)
                {
                    if (member.name && *member.name == step.member_name)
                        next_parent_indices.push_back(member.value);
                }
            }
        }
        else if (const auto * elements = std::get_if<JSONArrayElements>(&parent.value);
                 elements && step.index < elements->size())
        {
            next_parent_indices.push_back((*elements)[step.index]);
        }
    }
}

void removePathStep(JSONNode & parent, const PathStep & step)
{
    if (step.type == PathStep::Type::Member)
    {
        if (auto * members = std::get_if<JSONObjectMembers>(&parent.value))
            std::erase_if(*members, [&](const auto & member) { return member.name && *member.name == step.member_name; });
        return;
    }

    auto * elements = std::get_if<JSONArrayElements>(&parent.value);
    if (elements && step.index < elements->size())
        elements->erase(elements->begin() + step.index);
}

void removeAtPath(
    JSONNodes & nodes,
    JSONNodeIndex root,
    const ParsedPath & path,
    JSONPathTraversalScratch & scratch)
{
    auto & parent_indices = scratch.current;
    auto & next_parent_indices = scratch.next;
    parent_indices.clear();
    next_parent_indices.clear();
    parent_indices.push_back(root);

    for (size_t i = 0; i + 1 < path.size(); ++i)
    {
        collectNextNodes(nodes, parent_indices, path[i], next_parent_indices);
        if (next_parent_indices.empty())
            return;

        parent_indices.swap(next_parent_indices);
    }

    for (const auto parent_index : parent_indices)
        removePathStep(nodes[parent_index], path.back());
}

void appendSlice(ColumnString::Chars & output, std::string_view json, JSONSlice slice)
{
    const auto * begin = reinterpret_cast<const UInt8 *>(json.data() + slice.offset);
    output.insert(begin, begin + slice.length);
}

struct JSONSerializationFrame
{
    JSONNodeIndex node;
    size_t next_child = 0;
    bool started = false;
};

using JSONSerializationStack = VectorWithMemoryTracking<JSONSerializationFrame>;

void serializeJSON(
    const JSONNodes & nodes,
    JSONNodeIndex node_index,
    std::string_view json,
    ColumnString::Chars & output,
    JSONSerializationStack & stack)
{
    /// Use an explicit stack so deeply nested JSON cannot overflow the C++ call stack.
    stack.clear();
    stack.push_back({node_index});

    while (!stack.empty())
    {
        auto & frame = stack.back();
        const auto & node = nodes[frame.node];

        if (const auto * slice = std::get_if<JSONSlice>(&node.value))
        {
            appendSlice(output, json, *slice);
            stack.pop_back();
            continue;
        }

        const auto * members = std::get_if<JSONObjectMembers>(&node.value);
        if (!frame.started)
        {
            output.push_back(members ? '{' : '[');
            frame.started = true;
        }

        if (members)
        {
            if (frame.next_child == members->size())
            {
                output.push_back('}');
                stack.pop_back();
                continue;
            }

            if (frame.next_child)
                output.push_back(',');

            const auto & member = (*members)[frame.next_child];
            ++frame.next_child;
            appendSlice(output, json, member.raw_name);
            output.push_back(':');
            stack.push_back({member.value});
            continue;
        }

        const auto & elements = std::get<JSONArrayElements>(node.value);
        if (frame.next_child == elements.size())
        {
            output.push_back(']');
            stack.pop_back();
            continue;
        }

        if (frame.next_child)
            output.push_back(',');

        const JSONNodeIndex element = elements[frame.next_child];
        ++frame.next_child;
        stack.push_back({element});
    }
}

/// Retains parser, tree, traversal, and serialization buffers across all rows in a block.
class JSONRemoveProcessor
{
public:
    explicit JSONRemoveProcessor(const ParsedPaths & paths_)
        : paths(paths_)
        , stream(std::string_view{})
        , builder(stream, member_names)
    {
        /// Constant paths outlive the processor, so matched member names need no per-row copies.
        for (const auto & path : paths)
            for (const auto & step : path)
                if (step.type == PathStep::Type::Member)
                    member_names.emplace(step.member_name, &step.member_name);
    }

    /// The builder references the stream and lookup, so the processor must not move or copy.
    JSONRemoveProcessor(const JSONRemoveProcessor &) = delete;
    JSONRemoveProcessor & operator=(const JSONRemoveProcessor &) = delete;

    void appendResult(std::string_view json, ColumnString::Chars & output)
    {
        /// RapidJSON treats '\0' as end-of-stream and would silently ignore a suffix.
        if (json.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid JSON string in function JSONRemove: embedded NULL byte");

        stream.reset(json);
        builder.reset();
        const auto parse_result
            = reader.Parse<rapidjson::kParseIterativeFlag | rapidjson::kParseNumbersAsStringsFlag>(stream, builder);
        if (parse_result.IsError())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Wrong JSON string passed to function JSONRemove: {}",
                rapidjson::GetParseError_En(parse_result.Code()));

        const auto root = builder.getRoot();
        auto & nodes = builder.getNodes();
        for (const auto & path : paths)
            removeAtPath(nodes, root, path, traversal_scratch);

        serializeJSON(nodes, root, json, output, serialization_stack);
    }

private:
    const ParsedPaths & paths;
    MemberNameLookup member_names;
    JSONInputStream stream;
    JSONTreeBuilder builder;
    TrackedReader reader;
    JSONPathTraversalScratch traversal_scratch;
    JSONSerializationStack serialization_stack;
};

/// Without `json_type_escape_dots_in_keys`, the `JSON` type stores a key with a dot as nested keys,
/// so a dot in a member name separates keys, as on insert.
ParsedPath convertPathForObject(const ParsedPath & path, bool escape_dots_in_keys)
{
    if (escape_dots_in_keys)
        return path;

    ParsedPath result;
    result.reserve(path.size());
    for (const auto & step : path)
    {
        if (step.type != PathStep::Type::Member)
        {
            result.push_back(step);
            continue;
        }

        std::string_view name = step.member_name;
        while (true)
        {
            const size_t dot = name.find('.');
            result.push_back({PathStep::Type::Member, String(name.substr(0, dot)), 0});
            if (dot == std::string_view::npos)
                break;
            name.remove_prefix(dot + 1);
        }
    }
    return result;
}

bool isDescendantPath(std::string_view path, std::string_view ancestor)
{
    return path.size() > ancestor.size() && path.starts_with(ancestor) && path[ancestor.size()] == '.';
}

std::string_view toStringView(const ColumnString::Chars & chars)
{
    return {reinterpret_cast<const char *>(chars.data()), chars.size()};
}

/// Whether the step can change a value of the type. Only skips work: the text of the value decides.
bool mayChangeValue(const DataTypePtr & type, const PathStep & step)
{
    switch (removeLowCardinalityAndNullable(type)->getTypeId())
    {
        case TypeIndex::Tuple:
        case TypeIndex::Map:
        case TypeIndex::Object:
        case TypeIndex::Variant:
        case TypeIndex::Dynamic:
            return true;
        case TypeIndex::Array:
            return step.type == PathStep::Type::Index;
        default:
            return false;
    }
}

bool mayChangeValue(const DataTypePtr & type, const ParsedPaths & paths)
{
    return std::ranges::any_of(paths, [&](const ParsedPath & path) { return mayChangeValue(type, path.front()); });
}

bool mayChangeDynamicValues(const ColumnDynamic & column, const ParsedPaths & paths)
{
    const auto & variants = assert_cast<const DataTypeVariant &>(*column.getVariantInfo().variant_type).getVariants();
    return !column.getSharedVariant().empty()
        || std::ranges::any_of(variants, [&](const DataTypePtr & variant) { return mayChangeValue(variant, paths); });
}

/// Removes the paths from the text of a value, as the `String` overload does.
class ValueTextRemover
{
public:
    explicit ValueTextRemover(ParsedPaths paths_) : paths(std::move(paths_)), processor(paths) {}

    /// Returns false if the paths do not change the value.
    [[nodiscard]] bool remove(const ColumnString::Chars & text, ColumnString::Chars & result)
    {
        result.clear();
        processor.appendResult(toStringView(text), result);
        /// The processor copies the parts it keeps as they are.
        return toStringView(result) != toStringView(text);
    }

private:
    const ParsedPaths paths;
    JSONRemoveProcessor processor;
};

/// The stored paths of a `JSON` column that one path removes or changes.
struct PathSelection
{
    std::span<const PathStep> steps;
    StringWithMemoryTracking full_path;
    size_t first_key_size = 0;
    bool remove_subtree = false;

    /// 0: the stored path is removed. N > 0: the stored path is the path of the first N steps, the rest of the steps change its value.
    [[nodiscard]] std::optional<size_t> classify(std::string_view stored_path) const
    {
        const std::string_view full = full_path;
        if (remove_subtree && (stored_path == full || isDescendantPath(stored_path, full)))
            return 0;
        if (stored_path == full || isDescendantPath(full, stored_path))
        {
            const size_t depth = 1 + static_cast<size_t>(std::ranges::count(stored_path, '.'));
            if (depth < steps.size())
                return depth;
        }
        return std::nullopt;
    }
};

/// Only the leading member steps that are keys of the document select stored paths. With escaping, a stored key
/// is written with `%2E` unescaped, so a member name spelled with `%2E` is no key of the document.
std::optional<PathSelection> selectPath(std::span<const PathStep> steps, bool escape_dots_in_keys)
{
    PathSelection selection{.steps = steps, .full_path = {}, .first_key_size = 0, .remove_subtree = false};
    size_t num_members = 0;
    for (; num_members < steps.size() && steps[num_members].type == PathStep::Type::Member; ++num_members)
    {
        const auto & name = steps[num_members].member_name;
        const String key = escape_dots_in_keys ? escapeDotInJSONKey(name) : name;
        if (escape_dots_in_keys && unescapeDotInJSONKey(key) != name)
            break;

        if (num_members)
            selection.full_path += '.';
        selection.full_path += key;
        if (!num_members)
            selection.first_key_size = selection.full_path.size();
    }
    if (num_members == 0)
        return std::nullopt;
    selection.remove_subtree = num_members == steps.size();
    return selection;
}

/// What all the paths do to one stored path, in their order, as the formula's single cast sees it: removing it wins,
/// otherwise every path that goes into its value is applied to the value at once.
struct StoredPathChange
{
    bool removed = false;
    ParsedPaths value_paths;
};

StoredPathChange getStoredPathChange(std::span<const PathSelection> selections, std::string_view stored_path)
{
    StoredPathChange change;
    for (const auto & selection : selections)
    {
        const auto depth = selection.classify(stored_path);
        if (!depth)
            continue;
        if (*depth == 0)
            return {.removed = true, .value_paths = {}};
        change.value_paths.emplace_back(selection.steps.begin() + *depth, selection.steps.end());
    }
    return change;
}

/// Removes constant paths, in their order, from a column of the `JSON` data type, keeping its type and its number of rows.
/// The result is `CAST(JSONRemove(CAST(json AS String), paths...) AS <type>)`, built from the stored paths: only a value
/// the path goes into (an array element, a member of a typed `Tuple` or `Map`) is rewritten through its text.
template <typename Parser>
class ObjectPathRemover
{
public:
    explicit ObjectPathRemover(const FormatSettings & format_settings_)
        : format_settings(format_settings_)
        , insert_settings(getJSONTypeInsertSettings(format_settings))
        , shared_data_insert_settings(insert_settings)
        , escape_dots_in_keys(format_settings.json.json_type_escape_dots_in_keys)
    {
        /// As the `JSON` type inserts into shared data: every value gets its own types.
        shared_data_insert_settings.try_existing_variants_in_dynamic_first = false;
    }

    /// Returns `column` itself if nothing changes.
    [[nodiscard]] ColumnPtr removePaths(const ColumnPtr & column, const DataTypeObject & type, std::span<const ParsedPath> paths)
    {
        checkStackSize();
        const auto & column_object = assert_cast<const ColumnObject &>(*column);

        VectorWithMemoryTracking<PathSelection> selections;
        selections.reserve(paths.size());
        for (const auto & path : paths)
            if (auto selection = selectPath(path, escape_dots_in_keys))
                selections.push_back(std::move(*selection));
        if (selections.empty())
            return column;

        bool changed = false;
        UnorderedMapWithMemoryTracking<String, ColumnPtr> typed_paths;
        typed_paths.reserve(column_object.getTypedPaths().size());
        for (const auto & [path, path_column] : column_object.getTypedPaths())
        {
            const ColumnPtr & old_column = path_column;
            ColumnPtr new_column = old_column;
            const auto change = getStoredPathChange(selections, path);
            if (change.removed)
            {
                const auto & path_type = type.getTypedPaths().at(path);
                auto defaults = path_type->createColumn();
                path_type->insertManyDefaultsInto(*defaults, old_column->size());
                new_column = std::move(defaults);
            }
            else if (!change.value_paths.empty())
            {
                const auto & path_type = type.getTypedPaths().at(path);
                if (path_type->getTypeId() == TypeIndex::Object)
                {
                    new_column = removePaths(old_column, assert_cast<const DataTypeObject &>(*path_type), change.value_paths);
                }
                else
                {
                    NodePtr node;
                    auto get_node = [&]() -> const Node &
                    {
                        if (!node)
                            node = buildJSONExtractTree<Parser>(path_type, "JSONRemove");
                        return *node;
                    };
                    new_column = rewriteValues(old_column, path_type, get_node, change.value_paths, path, true);
                }
            }
            changed |= new_column != old_column;
            typed_paths.emplace(path, std::move(new_column));
        }

        NodePtr dynamic_node;
        auto get_dynamic_node = [&]() -> const Node &
        {
            if (!dynamic_node)
                dynamic_node = buildJSONExtractTreeForDynamicPaths<Parser>(type.getPtr());
            return *dynamic_node;
        };

        const auto dynamic_type = column_object.getDynamicType();
        UnorderedMapWithMemoryTracking<String, ColumnPtr> dynamic_paths;
        dynamic_paths.reserve(column_object.getDynamicPaths().size());
        for (const auto & [path, path_column] : column_object.getDynamicPaths())
        {
            const ColumnPtr & old_column = path_column;
            const auto change = getStoredPathChange(selections, path);
            if (change.removed)
            {
                changed = true;
                continue;
            }

            ColumnPtr new_column = change.value_paths.empty()
                ? old_column
                : rewriteValues(old_column, dynamic_type, get_dynamic_node, change.value_paths, path, false);
            changed |= new_column != old_column;
            dynamic_paths.emplace(path, std::move(new_column));
        }

        ColumnPtr shared_data = removeFromSharedData(column_object, selections, get_dynamic_node);
        changed |= shared_data != column_object.getSharedDataPtr();
        if (!changed)
            return column;

        /// Lock `max_dynamic_paths` if shared data is non-empty, so that the next `insertRangeFrom` does not move shared data paths
        /// into the slots of the dynamic paths left out.
        size_t max_dynamic_paths = column_object.getMaxDynamicPaths();
        if (!assert_cast<const ColumnArray &>(*shared_data).getData().empty())
            max_dynamic_paths = std::min(dynamic_paths.size(), column_object.getMaxDynamicPathsUpperBound());

        return ColumnObject::create(
            typed_paths,
            dynamic_paths,
            shared_data,
            max_dynamic_paths,
            column_object.getMaxDynamicPathsUpperBound(),
            column_object.getGlobalMaxDynamicPaths(),
            column_object.getMaxDynamicTypes());
    }

private:
    using Node = JSONExtractTreeNode<Parser>;
    using NodePtr = std::unique_ptr<Node>;

    template <typename Write>
    void writeText(Write && write)
    {
        text.clear();
        WriteBufferFromVector<ColumnString::Chars> out(text, AppendModeTag());
        write(out);
        out.finalize();
    }

    /// Parses `new_text` and inserts it into the column. If the value does not fit, inserts nothing and returns false.
    [[nodiscard]] bool insertNewText(
        IColumn & column, const Node & node, const JSONExtractInsertSettings & settings, std::string_view path, String & error)
    {
        typename Parser::Element element;
        if (!parser.parse(toStringView(new_text), element))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot parse the result of function JSONRemove for path {} of a JSON column: {}",
                path,
                toStringView(new_text));

        const size_t size = column.size();
        if (node.insertResultToColumn(column, element, settings, format_settings, error))
            return true;

        if (column.size() > size)
            column.popBack(column.size() - size);
        return false;
    }

    /// Rewrites, through its text, every value of a typed or dynamic path column that the paths change.
    template <typename GetNode>
    [[nodiscard]] ColumnPtr rewriteValues(
        const ColumnPtr & column,
        const DataTypePtr & value_type,
        GetNode & get_node,
        const ParsedPaths & value_paths,
        std::string_view path,
        bool is_typed_path)
    {
        const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(column.get());
        if (column_dynamic ? !mayChangeDynamicValues(*column_dynamic, value_paths) : !mayChangeValue(value_type, value_paths))
            return column;

        ValueTextRemover text_remover(value_paths);
        const auto serialization = value_type->getDefaultSerialization();
        /// The parser fills a column with dynamic subcolumns in row order, reusing the variants created by earlier rows,
        /// so the changed values go through one fresh column instead of a copy that keeps the variants of the old values.
        const bool has_dynamic_subcolumns = value_type->hasDynamicSubcolumns();
        MutableColumnPtr result;
        MutableColumnPtr parsed;
        for (size_t row = 0; row < column->size(); ++row)
        {
            bool row_changed = false;
            if (!column_dynamic || isChangeableDynamicValue(column_dynamic->getTypeAt(row), value_paths))
            {
                writeText([&](WriteBuffer & out) { serialization->serializeTextJSON(*column, row, out, format_settings); });
                row_changed = text_remover.remove(text, new_text);
            }

            if (!row_changed)
            {
                if (result)
                    result->insertFrom(*column, row);
                continue;
            }

            if (!result)
            {
                result = column->cloneEmpty();
                result->reserve(column->size());
                result->insertRangeFrom(*column, 0, row);
            }

            String error;
            if (has_dynamic_subcolumns)
            {
                if (!parsed)
                    parsed = value_type->createColumn();
                if (insertNewText(*parsed, get_node(), insert_settings, path, error))
                {
                    result->insertFrom(*parsed, parsed->size() - 1);
                    continue;
                }
            }
            else if (insertNewText(*result, get_node(), insert_settings, path, error))
            {
                continue;
            }

            /// As on insert, a value that does not fit its typed path is skipped, which leaves the default.
            if (is_typed_path && format_settings.json.type_json_skip_invalid_typed_paths)
            {
                value_type->insertDefaultInto(*result);
                continue;
            }

            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot insert the result of function JSONRemove into path {} of a JSON column: {}", path, error);
        }

        if (!result)
            return column;
        return result;
    }

    static bool isChangeableDynamicValue(const DataTypePtr & type, const ParsedPaths & paths)
    {
        return type && mayChangeValue(type, paths);
    }

    template <typename GetNode>
    [[nodiscard]] ColumnPtr removeFromSharedData(
        const ColumnObject & column_object,
        std::span<const PathSelection> selections,
        GetNode & get_node)
    {
        const auto & shared_data = column_object.getSharedDataPtr();
        const auto [paths, values] = column_object.getSharedDataPathsAndValues();
        const auto & offsets = column_object.getSharedDataOffsets();

        /// The paths are sorted in each row, and every selected path starts with the first key.
        bool has_candidates = false;
        for (size_t row = 0; row < offsets.size() && !has_candidates; ++row)
        {
            const size_t end = offsets[row];
            for (const auto & selection : selections)
            {
                const std::string_view first_key = std::string_view(selection.full_path).substr(0, selection.first_key_size);
                const size_t lower_bound
                    = ColumnObject::findPathLowerBoundInSharedData(first_key, *paths, offsets[static_cast<ssize_t>(row) - 1], end);
                if (lower_bound < end && paths->getDataAt(lower_bound).starts_with(first_key))
                {
                    has_candidates = true;
                    break;
                }
            }
        }
        if (!has_candidates)
            return shared_data;

        auto new_shared_data = shared_data->cloneEmpty();
        auto [new_paths, new_values, new_offsets] = ColumnObject::getSharedDataPathsValuesAndOffsets(*new_shared_data);
        new_offsets->reserve(offsets.size());
        const auto dynamic_type = column_object.getDynamicType();
        /// The change of a stored path depends only on its name; the names are views into the paths of the input.
        UnorderedMapWithMemoryTracking<std::string_view, std::unique_ptr<ValueTextRemover>> text_removers;
        bool changed = false;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i < offsets[row]; ++i)
            {
                const auto path = paths->getDataAt(i);
                const auto value = values->getDataAt(i);
                const auto change = getStoredPathChange(selections, path);
                if (change.removed)
                {
                    changed = true;
                    continue;
                }

                if (!change.value_paths.empty())
                {
                    auto & text_remover = text_removers[path];
                    if (!text_remover)
                        text_remover = std::make_unique<ValueTextRemover>(change.value_paths);
                    if (rewriteSharedValue(path, value, change.value_paths, *text_remover, get_node, dynamic_type, *new_paths, *new_values))
                    {
                        changed = true;
                        continue;
                    }
                }

                new_paths->insertData(path.data(), path.size());
                new_values->insertData(value.data(), value.size());
            }
            new_offsets->push_back(new_paths->size());
        }

        if (!changed)
            return shared_data;
        return new_shared_data;
    }

    /// Appends the value with the paths removed, inserted as the `JSON` type inserts a value into shared data.
    /// Returns false, appending nothing, if the paths do not change the value.
    template <typename GetNode>
    [[nodiscard]] bool rewriteSharedValue(
        std::string_view path,
        std::string_view value,
        const ParsedPaths & value_paths,
        ValueTextRemover & text_remover,
        GetNode & get_node,
        const DataTypePtr & dynamic_type,
        ColumnString & new_paths,
        ColumnString & new_values)
    {
        ReadBufferFromMemory buf(value);
        if (!mayChangeValue(decodeDataType(buf), value_paths))
            return false;

        writeText([&](WriteBuffer & out) { SerializationDynamic::serializeBinaryEncodedValueTextJSON(value, out, format_settings, false, 0); });
        if (!text_remover.remove(text, new_text))
            return false;

        auto parsed = dynamic_type->createColumn();
        String error;
        if (!insertNewText(*parsed, get_node(), shared_data_insert_settings, path, error))
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot insert the result of function JSONRemove into path {} of a JSON column: {}", path, error);

        ColumnObject::serializePathAndValueIntoSharedData(&new_paths, &new_values, path, assert_cast<const ColumnDynamic &>(*parsed), 0);
        return true;
    }

    const FormatSettings & format_settings;
    const JSONExtractInsertSettings insert_settings;
    JSONExtractInsertSettings shared_data_insert_settings;
    const bool escape_dots_in_keys;
    Parser parser;
    ColumnString::Chars text;
    ColumnString::Chars new_text;
};

bool isStringOrObject(const IDataType & type)
{
    return isString(type) || isObject(type);
}

class FunctionJSONRemove final : public IFunction
{
public:
    static constexpr auto name = "JSONRemove";
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionJSONRemove>(context); }

    explicit FunctionJSONRemove(ContextPtr context)
        : max_parser_depth(context->getSettingsRef()[Setting::max_parser_depth])
        , max_parser_backtracks(context->getSettingsRef()[Setting::max_parser_backtracks])
        , format_settings(getFormatSettings(context))
        , format_settings_hash(getFormatSettingsHash(context->getSettingsRef()))
        , allow_simdjson(context->getSettingsRef()[Setting::allow_simdjson])
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    /// The captured parser settings decide whether constant JSONPaths are parsed or rejected, and the format settings
    /// and the JSON parser decide the result for the `JSON` input, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override
    {
        hash.update(max_parser_depth);
        hash.update(max_parser_backtracks);
        hash.update(format_settings_hash);
        hash.update(allow_simdjson);
    }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto string_validator = static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString);
        FunctionArgumentDescriptors mandatory_args{
            {"json", &isStringOrObject, nullptr, "String or JSON"},
            {"path", string_validator, nullptr, "String"},
        };
        FunctionArgumentDescriptor path_arg{"path", string_validator, nullptr, "String"};
        validateFunctionArgumentsWithVariadics(*this, arguments, mandatory_args, path_arg);
        if (isObject(arguments[0].type))
            return arguments[0].type;
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto paths = parseConstantPaths(arguments);

        if (isObject(arguments[0].type))
        {
#if USE_SIMDJSON
            if (allow_simdjson)
                return executeOnObject<SimdJSONParser>(arguments[0], paths, input_rows_count);
#endif
            return executeOnObject<RapidJSONParser>(arguments[0], paths, input_rows_count);
        }

        const bool json_is_const = isColumnConst(*arguments[0].column);
        const auto * json_column = json_is_const ? checkAndGetColumnConstData<ColumnString>(arguments[0].column.get())
                                                 : checkAndGetColumn<ColumnString>(arguments[0].column.get());
        if (!json_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "First argument of function {} must be a String", getName());

        auto result = ColumnString::create();
        result->reserve(json_is_const ? 1 : input_rows_count);
        if (!input_rows_count && !json_is_const)
            return result;

        auto & result_chars = result->getChars();
        auto & result_offsets = result->getOffsets();
        result_chars.reserve_exact(json_is_const ? json_column->getDataAt(0).size() : json_column->getChars().size());

        JSONRemoveProcessor processor(paths);

        const size_t rows_to_process = json_is_const ? 1 : input_rows_count;
        for (size_t row = 0; row < rows_to_process; ++row)
        {
            const auto json = json_column->getDataAt(json_is_const ? 0 : row);
            processor.appendResult(json, result_chars);
            result_offsets.push_back(result_chars.size());
        }

        if (json_is_const)
            return ColumnConst::create(std::move(result), input_rows_count);

        return result;
    }

private:
    /// `Parser` is the parser the `JSON` type parses its text with.
    template <typename Parser>
    [[nodiscard]] ColumnPtr executeOnObject(const ColumnWithTypeAndName & argument, const ParsedPaths & paths, size_t input_rows_count) const
    {
        const auto & type = assert_cast<const DataTypeObject &>(*argument.type);
        ObjectPathRemover<Parser> remover(format_settings);
        const auto * column_const = typeid_cast<const ColumnConst *>(argument.column.get());
        ParsedPaths object_paths;
        object_paths.reserve(paths.size());
        for (const auto & path : paths)
            object_paths.push_back(convertPathForObject(path, format_settings.json.json_type_escape_dots_in_keys));
        ColumnPtr result = remover.removePaths(column_const ? column_const->getDataColumnPtr() : argument.column, type, object_paths);

        if (column_const)
            return ColumnConst::create(result, input_rows_count);
        return result;
    }

    [[nodiscard]] ParsedPaths parseConstantPaths(const ColumnsWithTypeAndName & arguments) const
    {
        ParsedPaths paths;
        paths.reserve(arguments.size() - 1);

        const auto parse_depth = static_cast<uint32_t>(max_parser_depth);
        const auto parse_backtracks = static_cast<uint32_t>(max_parser_backtracks);
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            if (!isColumnConst(*arguments[i].column))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Path arguments of function {} must be constant Strings", getName());

            const auto * path_column = checkAndGetColumnConstData<ColumnString>(arguments[i].column.get());
            if (!path_column)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Path arguments of function {} must be Strings", getName());

            paths.push_back(parseJSONPath(String{path_column->getDataAt(0)}, parse_depth, parse_backtracks));
        }
        return paths;
    }

    const UInt64 max_parser_depth;
    const UInt64 max_parser_backtracks;
    const FormatSettings format_settings;
    const UInt64 format_settings_hash;
    const bool allow_simdjson;
};
}

REGISTER_FUNCTION(JSONRemove)
{
    FunctionDocumentation::Description description = R"(
Removes one or more object members or array elements from a JSON string using JSONPath.
Each path must resolve to one object member name or array position. Paths are applied from left to right.
A JSONPath range that resolves to one array position, such as `$[1 to 2]`, is treated as that position and is equivalent to `$[1]`.
Object member steps follow all members with matching names, including duplicates.
A final object member step removes all matching members. Missing paths do not remove any values.
The result is compacted. Invalid JSON causes an exception.

Since version 26.12, `json` can also be a value of the [`JSON`](/reference/data-types/newjson) data type.
Then the result has the same `JSON` type, and it is built from the stored paths without converting the whole value to text:

- The result is the same as `CAST(JSONRemove(CAST(json AS String), path[, path ...]), toTypeName(json))`.
- A removed typed path gets the default value of its type.
- A dot in a member name separates keys: `$."a.b"` is `$.a.b`, also inside a typed `Map`, whose keys keep their dots on insert.
- With `json_type_escape_dots_in_keys = 1`, `$."a.b"` is the single key `a.b`, as the value written as text spells it.
- Values that the paths do not change keep their stored types and values, such as `-0` or `NaN` in a `Float64`, while the cast reads them back from their text.
- The types inside `Dynamic`, and which paths are dynamic paths or in shared data, can differ from the cast.
        )";
    FunctionDocumentation::Syntax syntax = "JSONRemove(json, path[, path ...])";
    FunctionDocumentation::Arguments arguments
        = {{"json", "A string containing valid JSON, or a value of the `JSON` data type.", {"String", "JSON"}},
           {"path[, path ...]",
            "One or more constant strings containing JSONPath expressions. Each "
            "path must resolve to one object member name or array position. A range that resolves "
            "to one array position, such as $[1 to 2], is accepted as $[1].",
            {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns the JSON document as a compact string, or a value of the same `JSON` type for `JSON` input.", {"String", "JSON"}};
    FunctionDocumentation::Examples examples
        = {{"Usage example",
            R"(
SELECT JSONRemove('{"a":1,"b":2}', '$.a');
SELECT JSON_REMOVE('[0,1,2]', '$[0]', '$[1]');
            )",
            R"(
{"b":2}
[1]
            )"},
           {"JSON data type",
            R"(
SELECT JSONRemove('{"a":{"b":1,"c":2},"d":[1,2,3]}'::JSON, '$.a.b', '$.d[0]');
            )",
            R"(
{"a":{"c":2},"d":[2,3]}
            )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {26, 10};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionJSONRemove>(documentation);
    factory.registerAlias("JSON_REMOVE", "JSONRemove", FunctionFactory::Case::Insensitive);
}

}

#endif
