#include <Interpreters/PlanDocument.h>

#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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
    FieldReader(JSONObjectPtr object_, String what_)
        : object(std::move(object_))
        , what(std::move(what_))
    {
    }

    bool has(const String & name) const { return object->has(name); }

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

/// The fields of a node that are not ids of other nodes. The inputs are resolved after all nodes are read.
PlanDocument::Node parseNode(FieldReader & reader, const String & what, Names & input_ids)
{
    using NodeKind = PlanDocument::NodeKind;

    PlanDocument::Node node;
    node.id = reader.getString("id");
    node.kind = parseEnum<NodeKind>(reader.getString("op"),
        {{"read", NodeKind::Read}, {"filter", NodeKind::Filter}, {"project", NodeKind::Project}, {"join", NodeKind::Join},
         {"aggregate", NodeKind::Aggregate}, {"sort", NodeKind::Sort}, {"limit", NodeKind::Limit}, {"exchange", NodeKind::Exchange}},
        "op", what);

    if (node.kind == NodeKind::Join)
        input_ids = reader.getStrings("inputs");
    else if (node.kind != NodeKind::Read)
        input_ids = {reader.getString("input")};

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
            break;
        case NodeKind::Filter:
            node.condition = reader.getString("condition");
            break;
        case NodeKind::Project:
            node.columns = reader.getStrings("columns");
            break;
        case NodeKind::Join:
            node.join_kind = reader.getStringOr("kind", "inner");
            node.join_strictness = reader.getStringOr("strictness", "all");
            node.join_algorithm = reader.getStringOr("algorithm", "");
            node.condition = reader.getString("on");
            break;
        case NodeKind::Aggregate:
            node.keys = reader.getStringsOrEmpty("keys");
            node.aggregates = reader.getStringsOrEmpty("aggregates");
            node.phase = parseEnum<PlanDocument::AggregatePhase>(reader.getStringOr("phase", "single"),
                {{"single", PlanDocument::AggregatePhase::Single}, {"partial", PlanDocument::AggregatePhase::Partial},
                 {"final", PlanDocument::AggregatePhase::Final}},
                "phase", what);
            break;
        case NodeKind::Sort:
            node.sort_by = reader.getStrings("by");
            if (reader.has("limit"))
                node.limit = reader.getUInt64("limit");
            break;
        case NodeKind::Limit:
            node.limit = reader.getUInt64("limit");
            if (reader.has("offset"))
                node.offset = reader.getUInt64("offset");
            break;
        case NodeKind::Exchange:
            node.exchange_kind = parseEnum<PlanDocument::ExchangeKind>(reader.getString("kind"),
                {{"gather", PlanDocument::ExchangeKind::Gather}, {"shuffle", PlanDocument::ExchangeKind::Shuffle},
                 {"broadcast", PlanDocument::ExchangeKind::Broadcast}, {"scatter", PlanDocument::ExchangeKind::Scatter}},
                "kind", what);
            node.keys = reader.getStringsOrEmpty("keys");
            break;
    }

    reader.checkNoOtherFields();
    return node;
}

void checkNodeFields(const PlanDocument::Node & node)
{
    using NodeKind = PlanDocument::NodeKind;

    if (node.kind == NodeKind::Join && node.inputs.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the join node '{}' must have two inputs, it has {}",
            node.id, node.inputs.size());
    if ((node.kind == NodeKind::Read || node.kind == NodeKind::Project) && node.columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' has no columns", node.id);
    if (node.kind == NodeKind::Aggregate && node.keys.empty() && node.aggregates.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the aggregate node '{}' has no keys and no aggregates", node.id);
    if (node.kind == NodeKind::Sort && node.sort_by.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the sort node '{}' has no sort elements", node.id);

    if (node.kind == NodeKind::Exchange)
    {
        const bool has_keys = !node.keys.empty();
        if (node.exchange_kind == PlanDocument::ExchangeKind::Shuffle && !has_keys)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the shuffle exchange '{}' has no keys", node.id);
        bool is_kind_without_keys
            = node.exchange_kind == PlanDocument::ExchangeKind::Gather || node.exchange_kind == PlanDocument::ExchangeKind::Broadcast;
        if (is_kind_without_keys && has_keys)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the exchange '{}' of this kind cannot have keys", node.id);
    }
}

/// Every node except the result must be the input of exactly one node, and the result of none. Together with the
/// node count this means that the nodes form one tree: a cycle would leave the result without a path to it.
void checkTree(const PlanDocument & document)
{
    VectorWithMemoryTracking<size_t> consumers(document.nodes.size(), 0);
    for (const auto & node : document.nodes)
        for (const auto input : node.inputs)
            ++consumers[input];

    for (size_t i = 0; i < document.nodes.size(); ++i)
    {
        const auto & id = document.nodes[i].id;
        if (i == document.result && consumers[i] != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the result node '{}' is an input of another node", id);
        if (i != document.result && consumers[i] == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' is not used", id);
        if (consumers[i] > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' is an input of {} nodes, a node can be an input of one node only", id, consumers[i]);
    }

    VectorWithMemoryTracking<bool> reached(document.nodes.size(), false);
    VectorWithMemoryTracking<size_t> stack{document.result};
    size_t reached_count = 0;
    while (!stack.empty())
    {
        const auto index = stack.back();
        stack.pop_back();
        reached[index] = true;
        ++reached_count;
        for (const auto input : document.nodes[index].inputs)
            stack.push_back(input);
    }
    if (reached_count != document.nodes.size())
        for (size_t i = 0; i < document.nodes.size(); ++i)
            if (!reached[i])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' is in a cycle", document.nodes[i].id);
}

}

bool PlanDocument::hasExchange() const
{
    for (const auto & node : nodes)
        if (node.kind == NodeKind::Exchange)
            return true;
    return false;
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
    VectorWithMemoryTracking<Names> input_ids_of_node;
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
        auto & node = document.nodes.emplace_back(parseNode(reader, what, input_ids_of_node.emplace_back()));

        if (node.id.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node at position {} has an empty id", i);
        if (!index_of_id.emplace(node.id, i).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: two nodes have the id '{}'", node.id);
    }

    for (size_t i = 0; i < document.nodes.size(); ++i)
    {
        auto & node = document.nodes[i];
        for (const auto & input_id : input_ids_of_node[i])
        {
            const auto it = index_of_id.find(input_id);
            if (it == index_of_id.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: the node '{}' has an unknown input '{}'", node.id, input_id);
            node.inputs.push_back(it->second);
        }
        checkNodeFields(node);
    }

    const auto result_it = index_of_id.find(result_id);
    if (result_it == index_of_id.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Plan document: unknown result node '{}'", result_id);
    document.result = result_it->second;

    checkTree(document);
    return document;
}

}
