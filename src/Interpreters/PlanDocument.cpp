#include <Interpreters/PlanDocument.h>

#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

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
}

namespace
{

constexpr UInt64 plan_document_version = 1;
constexpr size_t max_plan_document_nodes = 1000;

using JSONObjectPtr = Poco::JSON::Object::Ptr;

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

    [[nodiscard]] bool has(const String & name) const { return object->has(name); }

    String getString(const String & name)
    {
        const auto value = get(name);
        if (!value.isString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be a string", name, what);
        return value.extract<String>();
    }

    String getStringOr(const String & name, const String & default_value)
    {
        return has(name) ? getString(name) : default_value;
    }

    bool getBoolOr(const String & name, bool default_value)
    {
        if (!has(name))
            return default_value;
        const auto value = get(name);
        if (!value.isBoolean())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be `true` or `false`", name, what);
        return value.extract<bool>();
    }

    UInt64 getUInt64(const String & name)
    {
        const auto value = get(name);
        if (!value.isInteger() || value.convert<Int64>() < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be a non-negative integer", name, what);
        return value.convert<UInt64>();
    }

    Names getStrings(const String & name)
    {
        used.insert(name);
        if (!object->isArray(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be an array of strings", name, what);

        const auto array = object->getArray(name);
        Names result;
        for (size_t i = 0; i < array->size(); ++i)
        {
            const auto element = array->get(static_cast<unsigned>(i));
            if (!element.isString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be an array of strings", name, what);
            result.push_back(element.extract<String>());
        }
        return result;
    }

    Names getStringsOrEmpty(const String & name)
    {
        return has(name) ? getStrings(name) : Names{};
    }

    VectorWithMemoryTracking<Names> getListsOfStringsOrEmpty(const String & name)
    {
        VectorWithMemoryTracking<Names> result;
        if (!has(name))
            return result;

        const auto lists = getArray(name);
        for (size_t list_position = 0; list_position < lists->size(); ++list_position)
        {
            const auto list = lists->getArray(static_cast<unsigned>(list_position));
            if (!list)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the field '{}' of {} must be an array of arrays of strings", name, what);

            auto & strings = result.emplace_back();
            for (size_t i = 0; i < list->size(); ++i)
            {
                const auto element = list->get(static_cast<unsigned>(i));
                if (!element.isString())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Plan document: the field '{}' of {} must be an array of arrays of strings", name, what);
                strings.push_back(element.extract<String>());
            }
        }
        return result;
    }

    Poco::JSON::Array::Ptr getArray(const String & name)
    {
        used.insert(name);
        if (!object->isArray(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be an array", name, what);
        return object->getArray(name);
    }

    void checkNoOtherFields() const
    {
        for (const auto & [name, _] : *object)
            if (!used.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown field '{}' in {}", name, what);
    }

private:
    Poco::Dynamic::Var get(const String & name)
    {
        used.insert(name);
        if (!object->has(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: {} has no field '{}'", what, name);
        return object->get(name);
    }

    JSONObjectPtr object;
    String what;
    UnorderedSetWithMemoryTracking<String> used;
};

template <typename Enum>
Enum parseEnum(
    const String & value, const VectorWithMemoryTracking<std::pair<String, Enum>> & names, const String & field, const String & what)
{
    String known;
    for (const auto & [name, enum_value] : names)
    {
        if (name == value)
            return enum_value;
        known += (known.empty() ? "" : ", ") + name;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown value '{}' of the field '{}' of {}, expected one of: {}",
        value, field, what, known);
}

PlanDocument::Phase parsePhase(FieldReader & reader, const String & what)
{
    return parseEnum<PlanDocument::Phase>(reader.getStringOr("phase", "single"),
        {{"single", PlanDocument::Phase::Single}, {"partial", PlanDocument::Phase::Partial}, {"final", PlanDocument::Phase::Final}},
        "phase", what);
}

PlanDocument::RuntimeFilterUses parseRuntimeFilterUses(FieldReader & reader, const String & name, const String & what)
{
    PlanDocument::RuntimeFilterUses uses;
    if (!reader.has(name))
        return uses;

    const auto array = reader.getArray(name);
    for (size_t i = 0; i < array->size(); ++i)
    {
        const auto use_object = array->getObject(static_cast<unsigned>(i));
        if (!use_object)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the field '{}' of {} must be an array of objects", name, what);

        FieldReader use_reader(use_object, fmt::format("the field '{}' of {}", name, what));
        auto & use = uses.emplace_back();
        use.id = use_reader.getString("id");
        use.key = use_reader.getString("key");
        /// Each end of a filter has its own flag, see `PlanDocument::RuntimeFilterUse`.
        if (name == "build_runtime_filters")
            use.excludes = use_reader.getBoolOr("excludes", false);
        else
            use.keeps_null = use_reader.getBoolOr("keeps_null", false);
        use_reader.checkNoOtherFields();
        if (use.id.empty() || use.key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: a runtime filter in the field '{}' of {} has an empty id or an empty key", name, what);
    }
    return uses;
}

/// The ids of the nodes that a node names. They are resolved after all nodes are read.
struct NodeReferences
{
    Names inputs;
    Names sets;
};

/// The fields of a node that are not ids of other nodes.
PlanDocument::Node parseNode(FieldReader & reader, const String & what, NodeReferences & references)
{
    using NodeKind = PlanDocument::NodeKind;

    PlanDocument::Node node;
    node.id = reader.getString("id");
    node.kind = parseEnum<NodeKind>(reader.getString("op"),
        {{"read", NodeKind::Read}, {"filter", NodeKind::Filter}, {"project", NodeKind::Project}, {"join", NodeKind::Join},
         {"aggregate", NodeKind::Aggregate}, {"sort", NodeKind::Sort}, {"limit", NodeKind::Limit}, {"limit_by", NodeKind::LimitBy},
         {"array_join", NodeKind::ArrayJoin}, {"distinct", NodeKind::Distinct}, {"window", NodeKind::Window},
         {"fill", NodeKind::Fill}, {"union", NodeKind::Union}, {"intersect", NodeKind::Intersect}, {"except", NodeKind::Except},
         {"exchange", NodeKind::Exchange}},
        "op", what);

    const bool has_two_inputs = node.kind == NodeKind::Join || node.kind == NodeKind::Intersect || node.kind == NodeKind::Except;
    if (has_two_inputs || node.kind == NodeKind::Union)
        references.inputs = reader.getStrings("inputs");
    else if (node.kind != NodeKind::Read)
        references.inputs = {reader.getString("input")};

    if (node.kind == NodeKind::Read || node.kind == NodeKind::Filter || node.kind == NodeKind::Project)
    {
        references.sets = reader.getStringsOrEmpty("sets");
        node.scalars = reader.getStringsOrEmpty("scalars");
    }
    if (node.kind == NodeKind::Read || node.kind == NodeKind::Filter)
        node.apply_runtime_filters = parseRuntimeFilterUses(reader, "apply_runtime_filters", what);

    switch (node.kind)
    {
        case NodeKind::Read:
            node.table = reader.getString("table");
            node.columns = reader.getStrings("columns");
            node.condition = reader.getStringOr("filter", "");
            node.read_mode = parseEnum<PlanDocument::ReadMode>(reader.getStringOr("mode", "single"),
                {{"single", PlanDocument::ReadMode::Single}, {"parallel", PlanDocument::ReadMode::Parallel},
                 {"replicated", PlanDocument::ReadMode::Replicated}},
                "mode", what);
            node.is_final = reader.getBoolOr("final", false);
            node.sample = reader.getStringOr("sample", "");
            node.sample_offset = reader.getStringOr("sample_offset", "");
            if (node.sample.empty() && !node.sample_offset.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: {} has `sample_offset` but no `sample`", what);
            break;
        case NodeKind::Filter:
            node.condition = reader.getStringOr("condition", "");
            break;
        case NodeKind::Project:
            node.columns = reader.getStrings("columns");
            break;
        case NodeKind::Join:
            node.join_kind = reader.getStringOr("kind", "inner");
            node.join_strictness = reader.getStringOr("strictness", "all");
            node.join_algorithm = reader.getStringOr("algorithm", "");
            /// A cross join returns each pair of rows, so it has no condition.
            node.condition = node.join_kind == "cross" ? "" : reader.getString("on");
            node.build_runtime_filters = parseRuntimeFilterUses(reader, "build_runtime_filters", what);
            break;
        case NodeKind::Aggregate:
            node.keys = reader.getStringsOrEmpty("keys");
            node.aggregates = reader.getStringsOrEmpty("aggregates");
            node.phase = parsePhase(reader, what);
            node.grouping = reader.getStringOr("grouping", "");
            node.grouping_sets = reader.getListsOfStringsOrEmpty("grouping_sets");
            node.use_nulls = reader.getBoolOr("use_nulls", false);
            break;
        case NodeKind::Sort:
            node.sort_by = reader.getStrings("by");
            if (reader.has("limit"))
                node.limit = reader.getUInt64("limit");
            if (reader.has("offset"))
                node.offset = reader.getUInt64("offset");
            node.phase = parsePhase(reader, what);
            node.keys = reader.getStringsOrEmpty("partition_by");
            node.for_window = reader.getBoolOr("for_window", false);
            break;
        case NodeKind::Limit:
            if (reader.has("limit"))
                node.limit = reader.getUInt64("limit");
            if (reader.has("offset"))
                node.offset = reader.getUInt64("offset");
            node.with_ties = reader.getBoolOr("with_ties", false);
            node.sort_by = reader.getStringsOrEmpty("sorted_by");
            break;
        case NodeKind::LimitBy:
            node.keys = reader.getStrings("by");
            node.limit = reader.getUInt64("limit");
            if (reader.has("offset"))
                node.offset = reader.getUInt64("offset");
            node.sort_by = reader.getStringsOrEmpty("sorted_by");
            break;
        case NodeKind::ArrayJoin:
            node.columns = reader.getStrings("columns");
            node.is_left = reader.getBoolOr("left", false);
            break;
        case NodeKind::Distinct:
            node.phase = parsePhase(reader, what);
            node.keeps_order = reader.getBoolOr("keeps_order", false);
            break;
        case NodeKind::Window:
            node.keys = reader.getStringsOrEmpty("partition_by");
            node.sort_by = reader.getStringsOrEmpty("order_by");
            node.frame = reader.getStringOr("frame", "");
            node.aggregates = reader.getStrings("functions");
            node.fan_out = reader.getBoolOr("fan_out", false);
            break;
        case NodeKind::Fill:
            node.sort_by = reader.getStrings("by");
            break;
        case NodeKind::Union:
            break;
        case NodeKind::Intersect:
        case NodeKind::Except:
            node.is_distinct = reader.getBoolOr("distinct", false);
            break;
        case NodeKind::Exchange:
            node.exchange_kind = parseEnum<PlanDocument::ExchangeKind>(reader.getString("kind"),
                {{"gather", PlanDocument::ExchangeKind::Gather}, {"shuffle", PlanDocument::ExchangeKind::Shuffle},
                 {"broadcast", PlanDocument::ExchangeKind::Broadcast}, {"scatter", PlanDocument::ExchangeKind::Scatter}},
                "kind", what);
            node.keys = reader.getStringsOrEmpty("keys");
            node.sort_by = reader.getStringsOrEmpty("sorted_by");
            break;
    }

    reader.checkNoOtherFields();
    return node;
}

const char * nodeKindName(PlanDocument::NodeKind kind);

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

    const bool has_two_inputs = node.kind == NodeKind::Join || node.kind == NodeKind::Intersect || node.kind == NodeKind::Except;
    if (has_two_inputs && node.inputs.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the {} node '{}' must have two inputs, it has {}",
            nodeKindName(node.kind), node.id, node.inputs.size());
    /// The partial step removes equal rows in each stream on its own, so its result has no single order.
    if (node.keeps_order && node.phase == PlanDocument::Phase::Partial)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the partial distinct node '{}' cannot have the field 'keeps_order'", node.id);
    if (node.kind == NodeKind::Union && node.inputs.size() < 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the union node '{}' must have two inputs or more, it has {}",
            node.id, node.inputs.size());
    if (node.kind == NodeKind::Window && node.aggregates.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the window node '{}' has no functions", node.id);
    if (!node.sets.empty() && node.kind != NodeKind::Project && node.condition.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' has sets, so it must have a filter", node.id);
    if (node.kind == NodeKind::Filter && node.condition.empty() && node.apply_runtime_filters.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the filter node '{}' has no condition and applies no runtime filters", node.id);
    if (node.kind == NodeKind::Aggregate && node.keys.empty() && node.aggregates.empty())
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
    if ((node.kind == NodeKind::Sort || node.kind == NodeKind::Fill) && node.sort_by.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the {} node '{}' has no sort elements",
            nodeKindName(node.kind), node.id);
    /// The sort of a window returns all rows, and with `partition_by` in more than one stream.
    if (node.kind == NodeKind::Sort && (node.for_window || !node.keys.empty())
        && (node.limit || node.phase != PlanDocument::Phase::Single))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the sort node '{}' has the field 'partition_by' or 'for_window', so it cannot have a limit or a phase",
            node.id);
    /// Without a limit, each node of the cluster would send all its rows, and the two phases would save nothing.
    if (node.kind == NodeKind::Sort && node.phase != PlanDocument::Phase::Single && !node.limit)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the sort node '{}' has a phase, so it must have a limit", node.id);
    /// The first rows of each node of the cluster do not say which rows the sort of all rows skips.
    if (node.kind == NodeKind::Sort && node.offset != 0 && (!node.limit || node.phase != PlanDocument::Phase::Single))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the sort node '{}' has an offset, so it must have a limit and no phase", node.id);
    /// The rows that are equal to the last row are counted from a limit, and `sorted_by` has the columns to compare.
    if (node.kind == NodeKind::Limit && node.with_ties && (!node.limit || node.sort_by.empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the limit node '{}' has the field 'with_ties', so it must have the fields 'limit' and 'sorted_by'",
            node.id);
    if (node.kind == NodeKind::Limit && !node.with_ties && !node.sort_by.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the limit node '{}' has the field 'sorted_by', which only a limit with 'with_ties' can have", node.id);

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

/// Each runtime filter is made by one join and is applied in one place or more. A node applies a filter one time.
void checkRuntimeFilterIds(const PlanDocument & document)
{
    UnorderedMapWithMemoryTracking<String, String> node_that_builds;
    for (const auto & node : document.nodes)
        for (const auto & filter : node.build_runtime_filters)
            if (const auto [other, is_new] = node_that_builds.emplace(filter.id, node.id); !is_new)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the runtime filter '{}' is made two times, in the nodes '{}' and '{}'",
                    filter.id, other->second, node.id);

    UnorderedSetWithMemoryTracking<String> applied;
    for (const auto & node : document.nodes)
    {
        UnorderedSetWithMemoryTracking<String> applied_in_node;
        for (const auto & filter : node.apply_runtime_filters)
        {
            if (!node_that_builds.contains(filter.id))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the node '{}' applies the runtime filter '{}', but no join makes it", node.id, filter.id);
            if (!applied_in_node.insert(filter.id).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the node '{}' applies the runtime filter '{}' two times", node.id, filter.id);
            applied.insert(filter.id);
        }
    }

    for (const auto & [filter_id, node_id] : node_that_builds)
        if (!applied.contains(filter_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' makes the runtime filter '{}', but no node applies it", node_id, filter_id);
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

}

namespace
{

class NodeWriter
{
public:
    explicit NodeWriter(WriteBuffer & out_)
        : out(out_)
    {
        /// The texts of the expressions stay as they are written in SQL.
        format_settings.json.escape_forward_slashes = false;
    }

    void field(const char * name, const String & value)
    {
        fieldName(name);
        writeJSONString(value, out, format_settings);
    }

    void field(const char * name, UInt64 value)
    {
        fieldName(name);
        writeIntText(value, out);
    }

    /// A field that is `true`. A field that is `false` is not written.
    void flag(const char * name)
    {
        fieldName(name);
        writeString("true", out);
    }

    void field(const char * name, const Names & values)
    {
        fieldName(name);
        writeChar('[', out);
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (i != 0)
                writeString(", ", out);
            writeJSONString(values[i], out, format_settings);
        }
        writeChar(']', out);
    }

    void field(const char * name, const VectorWithMemoryTracking<Names> & lists)
    {
        fieldName(name);
        writeChar('[', out);
        for (size_t list_position = 0; list_position < lists.size(); ++list_position)
        {
            writeString(list_position == 0 ? "[" : ", [", out);
            for (size_t i = 0; i < lists[list_position].size(); ++i)
            {
                if (i != 0)
                    writeString(", ", out);
                writeJSONString(lists[list_position][i], out, format_settings);
            }
            writeChar(']', out);
        }
        writeChar(']', out);
    }

    void field(const char * name, const PlanDocument::RuntimeFilterUses & filters)
    {
        fieldName(name);
        writeChar('[', out);
        for (size_t i = 0; i < filters.size(); ++i)
        {
            writeString(i == 0 ? "{\"id\": " : ", {\"id\": ", out);
            writeJSONString(filters[i].id, out, format_settings);
            writeString(", \"key\": ", out);
            writeJSONString(filters[i].key, out, format_settings);
            if (filters[i].excludes)
                writeString(", \"excludes\": true", out);
            if (filters[i].keeps_null)
                writeString(", \"keeps_null\": true", out);
            writeChar('}', out);
        }
        writeChar(']', out);
    }

private:
    void fieldName(const char * name)
    {
        writeString(is_first_field ? "{" : ", ", out);
        is_first_field = false;
        writeJSONString(name, out, format_settings);
        writeString(": ", out);
    }

    WriteBuffer & out;
    FormatSettings format_settings;
    bool is_first_field = true;
};

const char * nodeKindName(PlanDocument::NodeKind kind)
{
    switch (kind)
    {
        case PlanDocument::NodeKind::Read: return "read";
        case PlanDocument::NodeKind::Filter: return "filter";
        case PlanDocument::NodeKind::Project: return "project";
        case PlanDocument::NodeKind::Join: return "join";
        case PlanDocument::NodeKind::Aggregate: return "aggregate";
        case PlanDocument::NodeKind::Sort: return "sort";
        case PlanDocument::NodeKind::Limit: return "limit";
        case PlanDocument::NodeKind::LimitBy: return "limit_by";
        case PlanDocument::NodeKind::ArrayJoin: return "array_join";
        case PlanDocument::NodeKind::Distinct: return "distinct";
        case PlanDocument::NodeKind::Window: return "window";
        case PlanDocument::NodeKind::Fill: return "fill";
        case PlanDocument::NodeKind::Union: return "union";
        case PlanDocument::NodeKind::Intersect: return "intersect";
        case PlanDocument::NodeKind::Except: return "except";
        case PlanDocument::NodeKind::Exchange: return "exchange";
    }
    UNREACHABLE();
}

void writePhase(NodeWriter & writer, PlanDocument::Phase phase)
{
    if (phase == PlanDocument::Phase::Partial)
        writer.field("phase", String("partial"));
    else if (phase == PlanDocument::Phase::Final)
        writer.field("phase", String("final"));
}

const char * exchangeKindName(PlanDocument::ExchangeKind kind)
{
    switch (kind)
    {
        case PlanDocument::ExchangeKind::Gather: return "gather";
        case PlanDocument::ExchangeKind::Shuffle: return "shuffle";
        case PlanDocument::ExchangeKind::Broadcast: return "broadcast";
        case PlanDocument::ExchangeKind::Scatter: return "scatter";
    }
    UNREACHABLE();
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
    using NodeKind = PlanDocument::NodeKind;

    NodeWriter writer(out);
    writer.field("id", node.id);
    writer.field("op", String(nodeKindName(node.kind)));

    const bool has_list_of_inputs = node.kind == NodeKind::Join || node.kind == NodeKind::Union
        || node.kind == NodeKind::Intersect || node.kind == NodeKind::Except;
    if (has_list_of_inputs)
        writer.field("inputs", idsOf(document, node.inputs));
    else if (node.kind != NodeKind::Read)
        writer.field("input", document.nodes[node.inputs.at(0)].id);

    switch (node.kind)
    {
        case NodeKind::Read:
            writer.field("table", node.table);
            writer.field("columns", node.columns);
            if (!node.condition.empty())
                writer.field("filter", node.condition);
            if (node.read_mode == PlanDocument::ReadMode::Parallel)
                writer.field("mode", String("parallel"));
            else if (node.read_mode == PlanDocument::ReadMode::Replicated)
                writer.field("mode", String("replicated"));
            if (node.is_final)
                writer.flag("final");
            if (!node.sample.empty())
                writer.field("sample", node.sample);
            if (!node.sample_offset.empty())
                writer.field("sample_offset", node.sample_offset);
            break;
        case NodeKind::Filter:
            if (!node.condition.empty())
                writer.field("condition", node.condition);
            break;
        case NodeKind::Project:
            writer.field("columns", node.columns);
            break;
        case NodeKind::Join:
            writer.field("kind", node.join_kind);
            if (node.join_strictness != "all")
                writer.field("strictness", node.join_strictness);
            if (!node.join_algorithm.empty())
                writer.field("algorithm", node.join_algorithm);
            if (node.join_kind != "cross")
                writer.field("on", node.condition);
            if (!node.build_runtime_filters.empty())
                writer.field("build_runtime_filters", node.build_runtime_filters);
            break;
        case NodeKind::Aggregate:
            writer.field("keys", node.keys);
            writer.field("aggregates", node.aggregates);
            writePhase(writer, node.phase);
            if (!node.grouping.empty())
                writer.field("grouping", node.grouping);
            if (!node.grouping_sets.empty())
                writer.field("grouping_sets", node.grouping_sets);
            if (node.use_nulls)
                writer.flag("use_nulls");
            break;
        case NodeKind::Sort:
            writer.field("by", node.sort_by);
            if (node.limit)
                writer.field("limit", *node.limit);
            if (node.offset != 0)
                writer.field("offset", node.offset);
            writePhase(writer, node.phase);
            if (!node.keys.empty())
                writer.field("partition_by", node.keys);
            if (node.for_window)
                writer.flag("for_window");
            break;
        case NodeKind::Limit:
            if (node.limit)
                writer.field("limit", *node.limit);
            if (node.offset != 0)
                writer.field("offset", node.offset);
            if (node.with_ties)
            {
                writer.flag("with_ties");
                writer.field("sorted_by", node.sort_by);
            }
            break;
        case NodeKind::LimitBy:
            writer.field("by", node.keys);
            writer.field("limit", node.limit.value_or(0));
            if (node.offset != 0)
                writer.field("offset", node.offset);
            if (!node.sort_by.empty())
                writer.field("sorted_by", node.sort_by);
            break;
        case NodeKind::ArrayJoin:
            writer.field("columns", node.columns);
            if (node.is_left)
                writer.flag("left");
            break;
        case NodeKind::Distinct:
            writePhase(writer, node.phase);
            if (node.keeps_order)
                writer.flag("keeps_order");
            break;
        case NodeKind::Window:
            if (!node.keys.empty())
                writer.field("partition_by", node.keys);
            if (!node.sort_by.empty())
                writer.field("order_by", node.sort_by);
            if (!node.frame.empty())
                writer.field("frame", node.frame);
            writer.field("functions", node.aggregates);
            if (node.fan_out)
                writer.flag("fan_out");
            break;
        case NodeKind::Fill:
            writer.field("by", node.sort_by);
            break;
        case NodeKind::Union:
            break;
        case NodeKind::Intersect:
        case NodeKind::Except:
            if (node.is_distinct)
                writer.flag("distinct");
            break;
        case NodeKind::Exchange:
            writer.field("kind", String(exchangeKindName(node.exchange_kind)));
            if (!node.keys.empty())
                writer.field("keys", node.keys);
            if (!node.sort_by.empty())
                writer.field("sorted_by", node.sort_by);
            break;
    }
    if (!node.sets.empty())
        writer.field("sets", idsOf(document, node.sets));
    if (!node.scalars.empty())
        writer.field("scalars", node.scalars);
    if (!node.apply_runtime_filters.empty())
        writer.field("apply_runtime_filters", node.apply_runtime_filters);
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

bool PlanDocument::hasRuntimeFilters() const
{
    for (const auto & node : nodes)
        if (!node.build_runtime_filters.empty())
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
    }
    plan.result = position_in_plan[root];

    try
    {
        checkRuntimeFilterIds(plan);
    }
    catch (Exception & exception)
    {
        /// The whole document passed this check, so the other end of the filter is in another plan.
        exception.addMessage("In the plan of the node '{}': a runtime filter is made and applied in one plan", root_id);
        throw;
    }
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
            node.sets.push_back(position_of(set_id, node, "set"));
        for (const auto & scalar_id : node.scalars)
            scalars_of_nodes[i].push_back(position_of(scalar_id, node, "scalar"));
        checkNodeFields(node);
    }

    const auto result_it = index_of_id.find(result_id);
    if (result_it == index_of_id.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown result node '{}'", result_id);
    document.result = result_it->second;

    checkTree(document, scalars_of_nodes);
    checkRuntimeFilterIds(document);
    return document;
}

}
