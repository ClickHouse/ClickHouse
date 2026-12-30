#include <Interpreters/PlanDocument.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/EnumReflection.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <array>
#include <type_traits>
#include <fmt/ranges.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

constexpr UInt64 plan_document_version = 1;
constexpr size_t max_plan_document_nodes = 1000;

using JSONObjectPtr = Poco::JSON::Object::Ptr;

template <typename Enum>
using EnumNames = std::array<std::pair<Enum, const char *>, magic_enum::enum_count<Enum>()>;

constexpr EnumNames<PlanDocument::NodeKind> namesOfValues(PlanDocument::NodeKind)
{
    using enum PlanDocument::NodeKind;
    return {{{Read, "read"}, {Filter, "filter"}, {Project, "project"}, {Join, "join"}, {Aggregate, "aggregate"}, {Sort, "sort"},
        {Limit, "limit"}, {LimitBy, "limit_by"}, {ArrayJoin, "array_join"}, {Distinct, "distinct"}, {Window, "window"},
        {Fill, "fill"}, {Union, "union"}, {Intersect, "intersect"}, {Except, "except"}, {Exchange, "exchange"}}};
}

constexpr EnumNames<PlanDocument::ReadMode> namesOfValues(PlanDocument::ReadMode)
{
    using enum PlanDocument::ReadMode;
    return {{{Single, "single"}, {Parallel, "parallel"}, {Replicated, "replicated"}}};
}

constexpr EnumNames<PlanDocument::Phase> namesOfValues(PlanDocument::Phase)
{
    using enum PlanDocument::Phase;
    return {{{Single, "single"}, {Partial, "partial"}, {Final, "final"}}};
}

constexpr EnumNames<PlanDocument::ExchangeKind> namesOfValues(PlanDocument::ExchangeKind)
{
    using enum PlanDocument::ExchangeKind;
    return {{{Gather, "gather"}, {Shuffle, "shuffle"}, {Broadcast, "broadcast"}, {Scatter, "scatter"}}};
}

template <typename Enum>
constexpr const char * nameOf(Enum value)
{
    for (const auto & [enum_value, name] : namesOfValues(value))
        if (enum_value == value)
            return name;
    return nullptr;
}

/// The arrays above have a place for each value. A place that is not filled gives a value without a name.
template <typename Enum>
constexpr bool allValuesHaveNames()
{
    for (const auto value : magic_enum::enum_values<Enum>())
        if (nameOf(value) == nullptr)
            return false;
    return true;
}

static_assert(allValuesHaveNames<PlanDocument::NodeKind>());
static_assert(allValuesHaveNames<PlanDocument::ReadMode>());
static_assert(allValuesHaveNames<PlanDocument::Phase>());
static_assert(allValuesHaveNames<PlanDocument::ExchangeKind>());

/// Reads the fields of one JSON object and remembers which of them were read, so that a field which the
/// document format does not have for this object is an error and not a silently ignored text.
class FieldReader
{
public:
    FieldReader(const JSONObjectPtr & object_, String what_)
        : object(object_)
        , what(std::move(what_))
    {
    }

    template <typename T>
    void required(const char * name, T & value)
    {
        read(name, value);
    }

    template <typename T>
    void optional(const char * name, T & value, const std::type_identity_t<T> & default_value = {})
    {
        if (object->has(name))
            read(name, value);
        else
            value = default_value;
    }

    String getString(const char * name)
    {
        String value;
        read(name, value);
        return value;
    }

    UInt64 getUInt64(const char * name)
    {
        UInt64 value = 0;
        read(name, value);
        return value;
    }

    Poco::JSON::Array::Ptr getArray(const char * name)
    {
        return getArray(name, "an array");
    }

    void checkNoOtherFields() const
    {
        for (const auto & [name, _] : *object)
            if (!used.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown field '{}' in {}", name, what);
    }

private:
    void read(const char * name, String & value)
    {
        const auto json_value = get(name);
        if (!json_value.isString())
            throwWrongType(name, "a string");
        value = json_value.extract<String>();
    }

    void read(const char * name, bool & value)
    {
        const auto json_value = get(name);
        if (!json_value.isBoolean())
            throwWrongType(name, "`true` or `false`");
        value = json_value.extract<bool>();
    }

    void read(const char * name, UInt64 & value)
    {
        const auto json_value = get(name);
        /// The parser gives an unsigned number only for a value that `Int64` cannot hold.
        if (!json_value.isInteger() || (json_value.isSigned() && json_value.convert<Int64>() < 0))
            throwWrongType(name, "a non-negative integer");
        value = json_value.convert<UInt64>();
    }

    template <typename T>
    void read(const char * name, std::optional<T> & value)
    {
        read(name, value.emplace());
    }

    void read(const char * name, Names & value)
    {
        const char * type = "an array of strings";
        value = toStrings(*getArray(name, type), name, type);
    }

    void read(const char * name, VectorWithMemoryTracking<Names> & value)
    {
        const char * type = "an array of arrays of strings";
        const auto lists = getArray(name, "an array");
        for (size_t i = 0; i < lists->size(); ++i)
        {
            const auto list = lists->getArray(static_cast<unsigned>(i));
            if (!list)
                throwWrongType(name, type);
            value.push_back(toStrings(*list, name, type));
        }
    }

    template <typename Enum>
    requires std::is_enum_v<Enum>
    void read(const char * name, Enum & value)
    {
        const auto text = getString(name);
        Names known;
        for (const auto & [enum_value, enum_name] : namesOfValues(Enum{}))
        {
            if (text == enum_name)
            {
                value = enum_value;
                return;
            }
            known.push_back(enum_name);
        }
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown value '{}' of the field '{}' of {}, expected one of: {}",
            text, name, what, fmt::join(known, ", "));
    }

    Names toStrings(const Poco::JSON::Array & array, const char * name, const char * type) const
    {
        Names result;
        for (size_t i = 0; i < array.size(); ++i)
        {
            const auto element = array.get(static_cast<unsigned>(i));
            if (!element.isString())
                throwWrongType(name, type);
            result.push_back(element.extract<String>());
        }
        return result;
    }

    Poco::JSON::Array::Ptr getArray(const char * name, const char * type)
    {
        used.insert(name);
        if (!object->isArray(name))
            throwWrongType(name, type);
        return object->getArray(name);
    }

    Poco::Dynamic::Var get(const char * name)
    {
        used.insert(name);
        if (!object->has(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: {} has no field '{}'", what, name);
        return object->get(name);
    }

    [[noreturn]] void throwWrongType(const char * name, const char * type) const
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be {}", name, what, type);
    }

    JSONObjectPtr object;
    String what;
    UnorderedSetWithMemoryTracking<String> used;
};

/// Writes the fields of one JSON object. An optional field with its default value is not written.
class FieldWriter
{
public:
    explicit FieldWriter(WriteBuffer & out_)
        : out(out_)
    {
        /// The texts of the expressions stay as they are written in SQL.
        format_settings.json.escape_forward_slashes = false;
    }

    template <typename T>
    void required(const char * name, const T & value)
    {
        writeString(is_first_field ? "{" : ", ", out);
        is_first_field = false;
        write(String(name));
        writeString(": ", out);
        write(value);
    }

    template <typename T>
    void optional(const char * name, const T & value, const std::type_identity_t<T> & default_value = {})
    {
        if (value != default_value)
            required(name, value);
    }

private:
    void write(const String & value) { writeJSONString(value, out, format_settings); }
    void write(bool value) { writeString(value ? "true" : "false", out); }
    void write(UInt64 value) { writeIntText(value, out); }

    template <typename T>
    void write(const std::optional<T> & value)
    {
        write(value.value());
    }

    template <typename Enum>
    requires std::is_enum_v<Enum>
    void write(Enum value)
    {
        write(String(nameOf(value)));
    }

    void write(const Names & values) { writeList(values); }
    void write(const VectorWithMemoryTracking<Names> & values) { writeList(values); }

    void writeList(const auto & values)
    {
        writeChar('[', out);
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (i != 0)
                writeString(", ", out);
            write(values[i]);
        }
        writeChar(']', out);
    }

    WriteBuffer & out;
    FormatSettings format_settings;
    bool is_first_field = true;
};

/// The fields of a node, except its id, its kind and the ids of other nodes. `Fields` is `FieldReader`, which fills the
/// node, or `FieldWriter`.
template <typename Fields, typename Node>
void visitFieldsOfKind(Fields & fields, Node & node)
{
    using NodeKind = PlanDocument::NodeKind;

    switch (node.kind)
    {
        case NodeKind::Read:
            fields.required("table", node.table);
            fields.required("columns", node.columns);
            fields.optional("filter", node.condition);
            fields.optional("mode", node.read_mode);
            fields.optional("final", node.is_final);
            fields.optional("sample", node.sample);
            fields.optional("sample_offset", node.sample_offset);
            break;
        case NodeKind::Filter:
            fields.required("condition", node.condition);
            fields.optional("columns", node.columns);
            break;
        case NodeKind::Project:
            fields.required("columns", node.columns);
            break;
        case NodeKind::Join:
            fields.optional("kind", node.join_kind, "inner");
            fields.optional("strictness", node.join_strictness, "all");
            fields.optional("algorithm", node.join_algorithm);
            fields.optional("set_operation", node.join_set_operation);
            /// A cross join returns each pair of rows, so it has no condition.
            if (node.join_kind != "cross")
                fields.required("on", node.condition);
            fields.optional("columns", node.columns);
            break;
        case NodeKind::Aggregate:
            fields.optional("phase", node.phase);
            /// A final node takes its other fields from its partial node.
            if (node.phase == PlanDocument::Phase::Final)
                break;
            fields.optional("keys", node.keys);
            fields.optional("aggregates", node.aggregates);
            fields.optional("grouping", node.grouping);
            fields.optional("grouping_sets", node.grouping_sets);
            fields.optional("use_nulls", node.use_nulls);
            break;
        case NodeKind::Sort:
            fields.optional("phase", node.phase);
            if (node.phase == PlanDocument::Phase::Final)
                break;
            fields.required("by", node.sort_by);
            fields.optional("limit", node.limit);
            fields.optional("offset", node.offset);
            fields.optional("partition_by", node.keys);
            break;
        case NodeKind::Limit:
            fields.optional("limit", node.limit);
            fields.optional("offset", node.offset);
            fields.optional("with_ties", node.sort_by);
            break;
        case NodeKind::LimitBy:
            fields.required("by", node.keys);
            fields.required("limit", node.limit);
            fields.optional("offset", node.offset);
            break;
        case NodeKind::ArrayJoin:
            fields.required("columns", node.columns);
            fields.optional("left", node.is_left);
            break;
        case NodeKind::Distinct:
            fields.optional("phase", node.phase);
            break;
        case NodeKind::Window:
            fields.optional("partition_by", node.keys);
            fields.optional("order_by", node.sort_by);
            fields.optional("frame", node.frame);
            fields.required("functions", node.aggregates);
            break;
        case NodeKind::Fill:
            fields.required("by", node.sort_by);
            break;
        case NodeKind::Union:
            break;
        case NodeKind::Intersect:
        case NodeKind::Except:
            fields.optional("distinct", node.is_distinct);
            break;
        case NodeKind::Exchange:
            fields.required("kind", node.exchange_kind);
            fields.optional("keys", node.keys);
            fields.optional("sorted_by", node.sort_by);
            break;
    }
}

bool hasTwoInputs(PlanDocument::NodeKind kind)
{
    using enum PlanDocument::NodeKind;
    return kind == Join || kind == Intersect || kind == Except;
}

bool hasListOfInputs(PlanDocument::NodeKind kind)
{
    return hasTwoInputs(kind) || kind == PlanDocument::NodeKind::Union;
}

/// The ids of the nodes that a node names. They are resolved after all nodes are read.
struct NodeReferences
{
    Names inputs;
    Names sets;
    std::optional<Names> runtime_filters_at;
};

/// Reads a node. The ids of other nodes go to `references`.
PlanDocument::Node parseNode(FieldReader & reader, const String & what, NodeReferences & references)
{
    using NodeKind = PlanDocument::NodeKind;

    PlanDocument::Node node;
    reader.required("id", node.id);
    reader.required("op", node.kind);

    if (hasListOfInputs(node.kind))
        reader.required("inputs", references.inputs);
    else if (node.kind != NodeKind::Read)
        references.inputs = {reader.getString("input")};

    if (node.kind == NodeKind::Read || node.kind == NodeKind::Filter || node.kind == NodeKind::Project)
    {
        reader.optional("sets", references.sets);
        reader.optional("scalars", node.scalars);
    }
    if (node.kind == NodeKind::Join)
        reader.optional("runtime_filters_at", references.runtime_filters_at);

    visitFieldsOfKind(reader, node);

    if (node.sample.empty() && !node.sample_offset.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: {} has `sample_offset` but no `sample`", what);
    if (node.kind == NodeKind::Distinct && node.phase == PlanDocument::Phase::Final)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: {} has the phase 'final'. A `distinct` node without a phase removes all equal rows", what);

    reader.checkNoOtherFields();
    return node;
}

/// The planner lists the keys of `GROUPING SETS` in the order of their first use in the sets. The node must give its
/// keys in that order, because the keys of the node and the keys of the plan are matched by position.
void checkGroupingSets(const PlanDocument::Node & node)
{
    if (!node.grouping.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the aggregate node '{}' has both fields 'grouping' and 'grouping_sets'", node.id);

    Names keys_of_sets;
    for (const auto & set : node.grouping_sets)
    {
        for (const auto & key : set)
        {
            if (std::ranges::find(node.keys, key) == node.keys.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the key '{}' of a grouping set of the aggregate node '{}' is not one of its keys", key, node.id);
            if (std::ranges::find(keys_of_sets, key) == keys_of_sets.end())
                keys_of_sets.push_back(key);
        }
    }

    if (keys_of_sets != node.keys)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the keys of the aggregate node '{}' must be the keys of its grouping sets in the order of their "
            "first use: {}", node.id, fmt::join(keys_of_sets, ", "));
}

void checkNodeFields(const PlanDocument::Node & node)
{
    using NodeKind = PlanDocument::NodeKind;

    /// Such a node takes its other fields from its `partial` node.
    const bool is_final = node.phase == PlanDocument::Phase::Final;
    if (hasTwoInputs(node.kind) && node.inputs.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the {} node '{}' must have two inputs, it has {}",
            nameOf(node.kind), node.id, node.inputs.size());
    if (node.kind == NodeKind::Union && node.inputs.size() < 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the union node '{}' must have two inputs or more, it has {}",
            node.id, node.inputs.size());
    if (node.kind == NodeKind::Window && node.aggregates.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the window node '{}' has no functions", node.id);
    if (!node.sets.empty() && node.kind != NodeKind::Project && node.condition.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' has sets, so it must have a filter", node.id);
    if (node.kind == NodeKind::Filter && node.condition.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the filter node '{}' has an empty condition", node.id);
    if (node.kind == NodeKind::Aggregate && !is_final && node.keys.empty() && node.aggregates.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the aggregate node '{}' has no keys and no aggregates", node.id);
    if (!node.grouping.empty() && node.grouping != "rollup" && node.grouping != "cube")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: unknown value '{}' of the field 'grouping' of the aggregate node '{}', expected one of: rollup, cube",
            node.grouping, node.id);
    if (!node.grouping.empty() && node.keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the aggregate node '{}' has the field 'grouping', so it must have keys", node.id);
    if (!node.grouping_sets.empty())
        checkGroupingSets(node);
    if (node.use_nulls && node.grouping.empty() && node.grouping_sets.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the aggregate node '{}' has the field 'use_nulls', so it must have the field 'grouping' or "
            "'grouping_sets'", node.id);
    if (node.kind == NodeKind::Limit && !node.limit && node.offset == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the limit node '{}' has no limit and no offset", node.id);
    if (node.kind == NodeKind::LimitBy && node.keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the limit_by node '{}' has no columns in the field 'by'", node.id);
    if (node.kind == NodeKind::ArrayJoin && node.columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the array_join node '{}' has no columns", node.id);
    if ((node.kind == NodeKind::Sort || node.kind == NodeKind::Fill) && !is_final && node.sort_by.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the {} node '{}' has no sort elements",
            nameOf(node.kind), node.id);
    /// A sort with `partition_by` gives several sorted streams, and a limit counts the rows of all of them.
    if (node.kind == NodeKind::Sort && !node.keys.empty() && (node.limit || node.phase != PlanDocument::Phase::Single))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the sort node '{}' has the field 'partition_by', so it cannot have a limit or a phase", node.id);
    /// Without a limit, each node of the cluster would send all its rows, and the two phases would save nothing.
    if (node.kind == NodeKind::Sort && node.phase == PlanDocument::Phase::Partial && !node.limit)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the partial sort node '{}' must have a limit", node.id);
    /// The first rows of each node of the cluster do not say which rows the sort of all rows skips.
    if (node.kind == NodeKind::Sort && node.offset != 0 && (!node.limit || node.phase != PlanDocument::Phase::Single))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the sort node '{}' has an offset, so it must have a limit and no phase", node.id);
    /// The rows that are equal to the last row are counted from a limit.
    if (node.kind == NodeKind::Limit && !node.sort_by.empty() && !node.limit)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the limit node '{}' has the field 'with_ties', so it must have a limit", node.id);

    if (node.kind == NodeKind::Exchange)
    {
        const bool has_keys = !node.keys.empty();
        if (node.exchange_kind == PlanDocument::ExchangeKind::Shuffle && !has_keys)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the shuffle exchange '{}' has no keys", node.id);
        bool is_kind_without_keys
            = node.exchange_kind == PlanDocument::ExchangeKind::Gather || node.exchange_kind == PlanDocument::ExchangeKind::Broadcast;
        if (is_kind_without_keys && has_keys)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the exchange '{}' of this kind cannot have keys", node.id);
        /// Only a gather gives the rows of all nodes to one reader, which can merge them in their order.
        if (node.exchange_kind != PlanDocument::ExchangeKind::Gather && !node.sort_by.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the exchange '{}' has the field `sorted_by`, which only a gather exchange can have", node.id);
    }
}

/// The id of a set or of a scalar is a name in the expressions of the node. With this form it cannot be read as
/// something else, as `s.x` could be the element `x` of `s`.
void checkIdOfPlanInExpressions(const String & id, std::string_view prefix, const PlanDocument::Node & node, const char * what)
{
    const bool has_form = id.starts_with(prefix) && id.size() > prefix.size() && std::ranges::all_of(id, isWordCharASCII);
    if (!has_form)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the node '{}' names the {} '{}'. The id of a {} must be `{}` followed by letters, digits or `_`",
            node.id, what, id, what, prefix);
}

/// A filter removes rows of the first input of the join, so each place is that input or a node below it.
void checkPlacesOfRuntimeFilter(const PlanDocument & document, const PlanDocument::Node & join)
{
    using NodeKind = PlanDocument::NodeKind;

    const bool is_distributed = document.hasExchange();
    if (is_distributed && join.runtime_filters_at->empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the join node '{}' has an empty list in `runtime_filters_at`. In a document with exchanges the server "
            "that runs the join adds a filter on its own", join.id);
    /// Such a filter keeps the rows without a match, so a filter of a part of the keys would drop correct rows.
    if (is_distributed && join.join_kind == "left" && join.join_strictness == "anti")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the join node '{}' has the field `runtime_filters_at`, but the filter of a left anti join cannot be "
            "sent to another server", join.id);

    enum class Position : uint8_t
    {
        NotBelowInput,
        InTaskOfJoin,
        BelowExchange,
    };
    VectorWithMemoryTracking<Position> positions(document.nodes.size(), Position::NotBelowInput);
    VectorWithMemoryTracking<size_t> nodes_to_visit{join.inputs.front()};
    positions[join.inputs.front()] = Position::InTaskOfJoin;
    while (!nodes_to_visit.empty())
    {
        const size_t index = nodes_to_visit.back();
        nodes_to_visit.pop_back();
        const auto & node = document.nodes[index];
        for (const size_t input : node.inputs)
        {
            if (positions[input] != Position::NotBelowInput)
                continue;
            positions[input] = node.kind == NodeKind::Exchange ? Position::BelowExchange : positions[index];
            nodes_to_visit.push_back(input);
        }
    }

    for (const size_t place : *join.runtime_filters_at)
    {
        const auto & node = document.nodes[place];
        if (positions[place] == Position::NotBelowInput)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' in `runtime_filters_at` of the join node '{}' is not the first input of the join and "
                "not below it", node.id, join.id);
        const bool can_move_in_task
            = positions[place] != Position::BelowExchange || (node.kind != NodeKind::Read && node.kind != NodeKind::Exchange);
        if (is_distributed && can_move_in_task)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the node '{}' in `runtime_filters_at` of the join node '{}' must be a `read` or an `exchange` node "
                "below an exchange. The server that runs a task moves the filters in the task on its own", node.id, join.id);
    }
}

/// The nodes that `node` takes rows from: its inputs, then the root nodes of the plans of its sets.
VectorWithMemoryTracking<size_t> sourcesOf(const PlanDocument::Node & node)
{
    auto sources = node.inputs;
    sources.insert(sources.end(), node.sets.begin(), node.sets.end());
    return sources;
}

/// For each node, the positions of the root nodes of the plans of its scalars.
using ScalarsOfNodes = VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>>;

/// Every node except the result is used, as an input, as a set or as a scalar, and the result is used by no node. A
/// node can be an input of more than one node, or the set of more than one node: its rows are then made one time for
/// all of them. A node is not both.
void checkUses(const PlanDocument & document, const ScalarsOfNodes & scalars_of_nodes)
{
    VectorWithMemoryTracking<size_t> uses_as_input(document.nodes.size(), 0);
    VectorWithMemoryTracking<size_t> uses_as_set(document.nodes.size(), 0);
    VectorWithMemoryTracking<size_t> uses_as_scalar(document.nodes.size(), 0);
    for (size_t i = 0; i < document.nodes.size(); ++i)
    {
        for (const auto input : document.nodes[i].inputs)
            ++uses_as_input[input];
        for (const auto set : document.nodes[i].sets)
            ++uses_as_set[set];
        for (const auto scalar : scalars_of_nodes[i])
            ++uses_as_scalar[scalar];
    }

    for (size_t i = 0; i < document.nodes.size(); ++i)
    {
        const auto & id = document.nodes[i].id;
        const size_t uses = uses_as_input[i] + uses_as_set[i] + uses_as_scalar[i];
        if (i == document.result && uses != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the result node '{}' is used by another node", id);
        if (i != document.result && uses == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' is not used", id);
        if (uses_as_set[i] != 0 && uses_as_input[i] != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' is a set of a node and an input of a node. It can be only one of them", id);
    }
}

/// The walk from the result node comes to every node, and no node takes rows or a value from itself.
void checkTree(const PlanDocument & document, const ScalarsOfNodes & scalars_of_nodes)
{
    checkUses(document, scalars_of_nodes);

    enum class State : uint8_t
    {
        NotReached,
        /// The walk is in the sources of the node.
        Open,
        Done,
    };
    VectorWithMemoryTracking<State> states(document.nodes.size(), State::NotReached);

    struct Frame
    {
        size_t node = 0;
        VectorWithMemoryTracking<size_t> sources;
        size_t next_source = 0;
    };
    VectorWithMemoryTracking<Frame> stack;
    auto open = [&](size_t node)
    {
        states[node] = State::Open;
        auto sources = sourcesOf(document.nodes[node]);
        sources.insert(sources.end(), scalars_of_nodes[node].begin(), scalars_of_nodes[node].end());
        stack.push_back(Frame{.node = node, .sources = std::move(sources)});
    };

    open(document.result);
    while (!stack.empty())
    {
        auto & frame = stack.back();
        if (frame.next_source == frame.sources.size())
        {
            states[frame.node] = State::Done;
            stack.pop_back();
            continue;
        }

        const size_t source = frame.sources[frame.next_source];
        ++frame.next_source;
        if (states[source] == State::Open)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' is in a cycle", document.nodes[source].id);
        if (states[source] == State::NotReached)
            open(source);
    }

    /// Each node is used, so a node that the walk did not come to is in a cycle or is used only by such nodes.
    for (size_t i = 0; i < document.nodes.size(); ++i)
        if (states[i] == State::NotReached)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' is in a cycle, or only the nodes of a cycle use it", document.nodes[i].id);
}

Names idsOf(const PlanDocument & document, const VectorWithMemoryTracking<size_t> & positions)
{
    Names ids;
    for (const auto position : positions)
        ids.push_back(document.nodes.at(position).id);
    return ids;
}

void writeNode(const PlanDocument & document, const PlanDocument::Node & node, WriteBuffer & out)
{
    FieldWriter writer(out);
    writer.required("id", node.id);
    writer.required("op", node.kind);

    if (hasListOfInputs(node.kind))
        writer.required("inputs", idsOf(document, node.inputs));
    else if (node.kind != PlanDocument::NodeKind::Read)
        writer.required("input", document.nodes[node.inputs.at(0)].id);

    visitFieldsOfKind(writer, node);

    if (node.runtime_filters_at)
        writer.required("runtime_filters_at", idsOf(document, *node.runtime_filters_at));
    writer.optional("sets", idsOf(document, node.sets));
    writer.optional("scalars", node.scalars);
    writeChar('}', out);
}

}

String PlanDocument::toJSON() const
{
    WriteBufferFromOwnString out;
    FormatSettings format_settings;

    writeString("{\"version\": ", out);
    writeIntText(plan_document_version, out);
    writeString(", \"result\": ", out);
    writeJSONString(nodes.at(result).id, out, format_settings);
    writeString(", \"nodes\": [", out);
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        writeString(i == 0 ? "\n  " : ",\n  ", out);
        writeNode(*this, nodes[i], out);
    }
    writeString("]}", out);
    return out.str();
}

bool PlanDocument::hasExchange() const
{
    for (const auto & node : nodes)
        if (node.kind == NodeKind::Exchange)
            return true;
    return false;
}

PlanDocument PlanDocument::planOf(const String & root_id) const
{
    const size_t root = std::ranges::find(nodes, root_id, &Node::id) - nodes.begin();
    if (root == nodes.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan document has no node '{}'", root_id);

    VectorWithMemoryTracking<UInt8> is_in_plan(nodes.size(), 0);
    VectorWithMemoryTracking<size_t> nodes_to_visit{root};
    is_in_plan[root] = 1;
    while (!nodes_to_visit.empty())
    {
        const size_t node = nodes_to_visit.back();
        nodes_to_visit.pop_back();
        for (const size_t source : sourcesOf(nodes[node]))
        {
            if (!is_in_plan[source])
            {
                is_in_plan[source] = 1;
                nodes_to_visit.push_back(source);
            }
        }
    }

    PlanDocument plan;
    VectorWithMemoryTracking<size_t> position_in_plan(nodes.size(), 0);
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        if (!is_in_plan[i])
            continue;
        position_in_plan[i] = plan.nodes.size();
        plan.nodes.push_back(nodes[i]);
    }
    for (auto & node : plan.nodes)
    {
        for (auto & input : node.inputs)
            input = position_in_plan[input];
        for (auto & set : node.sets)
            set = position_in_plan[set];
        if (node.runtime_filters_at)
            for (auto & place : *node.runtime_filters_at)
                place = position_in_plan[place];
    }
    plan.result = position_in_plan[root];

    return plan;
}

PlanDocument PlanDocument::parse(const String & json)
{
    JSONObjectPtr root;
    try
    {
        Poco::JSON::Parser parser;
        root = parser.parse(json).extract<JSONObjectPtr>();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: cannot parse the JSON text: {}", e.displayText());
    }
    if (!root)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the JSON text must be an object");

    FieldReader root_reader(root, "the document");
    const auto version = root_reader.getUInt64("version");
    if (version != plan_document_version)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown version {}, this server reads version {}",
            version, plan_document_version);
    const auto result_id = root_reader.getString("result");
    const auto nodes_array = root_reader.getArray("nodes");
    root_reader.checkNoOtherFields();

    if (nodes_array->size() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: no nodes");
    if (nodes_array->size() > max_plan_document_nodes)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: {} nodes, the maximum is {}", nodes_array->size(), max_plan_document_nodes);

    PlanDocument document;
    VectorWithMemoryTracking<NodeReferences> references_of_node;
    UnorderedMapWithMemoryTracking<String, size_t> index_of_id;
    for (size_t i = 0; i < nodes_array->size(); ++i)
    {
        const auto node_object = nodes_array->getObject(static_cast<unsigned>(i));
        if (!node_object)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node at position {} is not an object", i);

        const String what = node_object->has("id") && node_object->get("id").isString()
            ? fmt::format("the node '{}'", node_object->get("id").extract<String>())
            : fmt::format("the node at position {}", i);
        FieldReader reader(node_object, what);
        auto & node = document.nodes.emplace_back(parseNode(reader, what, references_of_node.emplace_back()));

        if (node.id.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node at position {} has an empty id", i);
        if (!index_of_id.emplace(node.id, i).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: two nodes have the id '{}'", node.id);
    }

    const auto position_of = [&](const String & id, const PlanDocument::Node & node, const char * what)
    {
        const auto it = index_of_id.find(id);
        if (it == index_of_id.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' has an unknown {} '{}'", node.id, what, id);
        return it->second;
    };

    ScalarsOfNodes scalars_of_nodes(document.nodes.size());
    for (size_t i = 0; i < document.nodes.size(); ++i)
    {
        auto & node = document.nodes[i];
        for (const auto & input_id : references_of_node[i].inputs)
            node.inputs.push_back(position_of(input_id, node, "input"));
        for (const auto & set_id : references_of_node[i].sets)
        {
            node.sets.push_back(position_of(set_id, node, "set"));
            checkIdOfPlanInExpressions(set_id, PLAN_DOCUMENT_SET_PREFIX, node, "set");
        }
        for (const auto & scalar_id : node.scalars)
        {
            scalars_of_nodes[i].push_back(position_of(scalar_id, node, "scalar"));
            checkIdOfPlanInExpressions(scalar_id, PLAN_DOCUMENT_SCALAR_PREFIX, node, "scalar");
        }
        if (const auto & places = references_of_node[i].runtime_filters_at)
        {
            node.runtime_filters_at.emplace();
            for (const auto & place : *places)
                node.runtime_filters_at->push_back(position_of(place, node, "place of its runtime filter"));
        }
        checkNodeFields(node);
    }

    const auto result_it = index_of_id.find(result_id);
    if (result_it == index_of_id.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown result node '{}'", result_id);
    document.result = result_it->second;

    checkTree(document, scalars_of_nodes);
    for (const auto & node : document.nodes)
        if (node.runtime_filters_at)
            checkPlacesOfRuntimeFilter(document, node);
    return document;
}

}
