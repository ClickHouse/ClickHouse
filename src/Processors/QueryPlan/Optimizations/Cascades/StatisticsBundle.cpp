#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsBundle.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/RelationEstimateInfo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>
#include <Common/Exception.h>
#include <Common/config_version.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/EnumReflection.h>
#include <re2/re2.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <algorithm>
#include <charconv>
#include <limits>
#include <sstream>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

constexpr int BUNDLE_VERSION = 1;

template <typename Enum>
Enum enumFromJSON(const Poco::JSON::Object & object, const String & key)
{
    const auto value = object.getValue<UInt32>(key);
    using Underlying = std::underlying_type_t<Enum>;
    const auto result = value <= std::numeric_limits<Underlying>::max()
        ? magic_enum::enum_cast<Enum>(static_cast<Underlying>(value)) : std::nullopt;
    if (!result)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown value {} of \"{}\"", value, key);
    return *result;
}

Poco::JSON::Object::Ptr columnToJSON(const ColumnStats & column)
{
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
    object->set("ndv", column.num_distinct_values);
    object->set("ndv_origin", static_cast<UInt32>(column.ndv_provenance.origin));
    object->set("ndv_transformations", static_cast<UInt32>(column.ndv_provenance.transformations));
    object->set("avg_bytes", column.avg_bytes);
    if (column.min_value)
        object->set("min", column.min_value->dump());
    if (column.max_value)
        object->set("max", column.max_value->dump());
    if (column.null_fraction)
        object->set("null_fraction", *column.null_fraction);
    object->set("range_origin", static_cast<UInt32>(column.range_provenance.origin));
    object->set("range_transformations", static_cast<UInt32>(column.range_provenance.transformations));
    return object;
}

ColumnStats columnFromJSON(const Poco::JSON::Object & object)
{
    ColumnStats column;
    column.num_distinct_values = object.getValue<UInt64>("ndv");
    column.ndv_provenance.origin = enumFromJSON<ColumnStatsOrigin>(object, "ndv_origin");
    column.ndv_provenance.transformations = static_cast<UInt16>(object.getValue<UInt32>("ndv_transformations"));
    column.avg_bytes = object.getValue<Float64>("avg_bytes");
    if (object.has("min"))
        column.min_value = Field::restoreFromDump(object.getValue<String>("min"));
    if (object.has("max"))
        column.max_value = Field::restoreFromDump(object.getValue<String>("max"));
    if (object.has("null_fraction"))
        column.null_fraction = object.getValue<Float64>("null_fraction");
    column.range_provenance.origin = enumFromJSON<ColumnStatsOrigin>(object, "range_origin");
    column.range_provenance.transformations = static_cast<UInt16>(object.getValue<UInt32>("range_transformations"));
    return column;
}

/// The conditions of the PREWHERE of the read, the arguments of its `and` or the one condition, in their order.
Poco::JSON::Object::Ptr prewhereOrderToJSON(const ReadFromMergeTree & read)
{
    const auto & prewhere_info = read.getPrewhereInfo();
    if (!prewhere_info)
        return nullptr;
    const auto * filter = prewhere_info->prewhere_actions.tryFindInOutputs(prewhere_info->prewhere_column_name);
    if (!filter)
        return nullptr;
    /// The plan renames the inputs of the PREWHERE to the identifiers of the query (`__table1.l_discount`) after the
    /// PREWHERE optimizer named the conditions by the columns of the read (`l_discount`), which is what the import needs.
    auto condition_name = [](const String & name)
    {
        static const re2::RE2 qualifier(R"(__table\d+\.)");
        String result = name;
        re2::RE2::GlobalReplace(&result, qualifier, "");
        return result;
    };
    Poco::JSON::Array::Ptr conditions = new Poco::JSON::Array;
    if (filter->type == ActionsDAG::ActionType::FUNCTION && filter->function_base && filter->function_base->getName() == "and")
        for (const auto * child : filter->children)
            conditions->add(condition_name(child->result_name));
    else
        conditions->add(condition_name(filter->result_name));
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    object->set("table", read.getStorageID().getFullTableName());
    object->set("prewhere", conditions);
    return object;
}

Poco::JSON::Object::Ptr relationToJSON(const RelationEstimateInfo & relation, const String & order)
{
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    object->set("order", order);
    object->set("name", relation.name);
    object->set("hash", fmt::format("{:016x}", relation.content_hash));
    if (relation.estimated_rows)
        object->set("rows", *relation.estimated_rows);
    object->set("source", static_cast<UInt32>(relation.source));
    object->set("imprecise", relation.imprecise_estimate);
    object->set("rows_exact", relation.rows_exact);
    object->set("unique_key", relation.estimate_assumes_unique_key);
    Poco::JSON::Object::Ptr columns = new Poco::JSON::Object;
    for (const auto & [name, column] : relation.column_stats)
        columns->set(name, columnToJSON(column));
    object->set("columns", columns);
    return object;
}

RelationStats relationFromJSON(const Poco::JSON::Object & object)
{
    RelationStats stats;
    stats.table_name = object.getValue<String>("name");
    if (object.has("rows"))
        stats.estimated_rows = object.getValue<UInt64>("rows");
    stats.source = enumFromJSON<RowEstimateSource>(object, "source");
    stats.imprecise_estimate = object.getValue<bool>("imprecise");
    stats.rows_exact = object.getValue<bool>("rows_exact");
    stats.estimate_assumes_unique_key = object.getValue<bool>("unique_key");
    if (auto columns = object.getObject("columns"))
        for (const auto & name : columns->getNames())
            stats.column_stats[name] = columnFromJSON(*columns->getObject(name));
    return stats;
}

Poco::JSON::Object::Ptr statisticsToJSON(const ExpressionStatistics & statistics)
{
    Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
    object->set("rows", statistics.estimated_row_count);
    object->set("min_rows", statistics.min_row_count);
    object->set("max_rows", statistics.max_row_count);
    object->set("distinct_bound", statistics.estimated_distinct_bound);
    object->set("bytes_per_row", statistics.estimated_bytes_per_row);
    object->set("read_bytes", statistics.physical_read_bytes);
    object->set("filter_read_bytes", statistics.physical_filter_read_bytes);

    /// Sorted, so the same statistics always give the same text.
    VectorWithMemoryTracking<const String *> column_names;
    for (const auto & [name, _] : statistics.column_statistics)
        column_names.push_back(&name);
    std::ranges::sort(column_names, [](const String * left, const String * right) { return *left < *right; });
    Poco::JSON::Object::Ptr columns = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    for (const auto * name : column_names)
        columns->set(*name, columnToJSON(statistics.column_statistics.at(*name)));
    object->set("columns", columns);

    VectorWithMemoryTracking<VectorWithMemoryTracking<String>> classes;
    UnorderedSetWithMemoryTracking<const void *> seen_classes;
    for (const auto & [member, equivalence_class] : statistics.equivalences.getMemberToClassMap())
    {
        if (!equivalence_class || equivalence_class->size() < 2 || !seen_classes.insert(equivalence_class.get()).second)
            continue;
        VectorWithMemoryTracking<String> members(equivalence_class->begin(), equivalence_class->end());
        std::ranges::sort(members);
        classes.push_back(std::move(members));
    }
    std::ranges::sort(classes);
    Poco::JSON::Array::Ptr equivalences = new Poco::JSON::Array;
    for (const auto & members : classes)
    {
        Poco::JSON::Array::Ptr array = new Poco::JSON::Array;
        for (const auto & member : members)
            array->add(member);
        equivalences->add(array);
    }
    object->set("equivalences", equivalences);
    return object;
}

ExpressionStatistics statisticsFromJSON(const Poco::JSON::Object & object)
{
    ExpressionStatistics statistics;
    statistics.estimated_row_count = object.getValue<Float64>("rows");
    statistics.min_row_count = object.getValue<Float64>("min_rows");
    statistics.max_row_count = object.getValue<Float64>("max_rows");
    statistics.estimated_distinct_bound = object.getValue<Float64>("distinct_bound");
    statistics.estimated_bytes_per_row = object.getValue<Float64>("bytes_per_row");
    statistics.physical_read_bytes = object.getValue<Float64>("read_bytes");
    statistics.physical_filter_read_bytes = object.getValue<Float64>("filter_read_bytes");
    if (auto columns = object.getObject("columns"))
        for (const auto & name : columns->getNames())
            statistics.column_statistics[name] = columnFromJSON(*columns->getObject(name));
    if (auto equivalences = object.getArray("equivalences"))
    {
        for (size_t i = 0; i < equivalences->size(); ++i)
        {
            auto members = equivalences->getArray(static_cast<unsigned>(i));
            for (size_t j = 1; members && j < members->size(); ++j)
                statistics.equivalences.add(members->getElement<String>(0), members->getElement<String>(static_cast<unsigned>(j)));
        }
    }
    return statistics;
}

String stringify(const Poco::JSON::Object & object)
{
    std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    object.stringify(out);
    return out.str();
}

}

String formatStatisticsBundle(
    const Memo & memo, Fingerprints & fingerprints, const String & plan_label, size_t node_count, const CostConfig & cost_config,
    const UnorderedSetWithMemoryTracking<GroupId> & imported_groups)
{
    Poco::JSON::Object bundle(Poco::JSON_PRESERVE_KEY_ORDER);
    bundle.set("version", BUNDLE_VERSION);
    /// The identities and the estimates depend on the code, so a bundle replays exactly only on the same build.
    bundle.set("server_version", VERSION_STRING);
    bundle.set("git_hash", VERSION_GITHASH);
    bundle.set("plan", plan_label);
    bundle.set("node_count", node_count);
    Poco::JSON::Parser parser;
    bundle.set("cost_config", parser.parse(cost_config.dump()).extract<Poco::JSON::Object::Ptr>());

    Poco::JSON::Array::Ptr groups = new Poco::JSON::Array;
    /// The first logical expression of a group is the step of the plan that the optimizer got, so a join there is in
    /// the order the join order search chose; `_internal_join_order` takes its name to force that order.
    Poco::JSON::Array::Ptr join_orders = new Poco::JSON::Array;
    Poco::JSON::Array::Ptr relations = new Poco::JSON::Array;
    /// The conditions that the PREWHERE optimizer moved, in their order, for `_internal_prewhere_order`.
    Poco::JSON::Array::Ptr prewhere_orders = new Poco::JSON::Array;
    UnorderedMapWithMemoryTracking<String, String> statistics_of_id;
    for (GroupId group_id = 0; group_id < memo.getGroupCount(); ++group_id)
    {
        const auto group = memo.getGroup(group_id);
        if (group->logical_expressions.empty())
            continue;
        if (const auto * join = typeid_cast<const JoinStepLogical *>(group->logical_expressions.front()->getQueryPlanStep()))
        {
            const auto order = join->getReadableRelationName();
            if (!order.empty())
                join_orders->add(order);
            /// Without a hash (the join order search did not plan this join) the import could not find the relation.
            for (const auto * relation : {&join->getLeftRelation(), &join->getRightRelation()})
                if (!relation->composite && relation->content_hash)
                    relations->add(relationToJSON(*relation, order));
        }
        if (const auto * read = typeid_cast<const ReadFromMergeTree *>(group->logical_expressions.front()->getQueryPlanStep()))
            if (auto order = prewhereOrderToJSON(*read))
                prewhere_orders->add(order);
        if (!group->statistics)
            continue;
        const String id = fingerprints.ofGroup(group_id);
        const auto statistics = statisticsToJSON(*group->statistics);
        const String statistics_text = stringify(*statistics);
        if (auto [it, inserted] = statistics_of_id.emplace(id, statistics_text); !inserted && it->second != statistics_text)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Two memo groups with the identity {} have different statistics, so a bundle cannot name them apart", id);
        Poco::JSON::Object::Ptr entry = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
        entry->set("id", id);
        entry->set("step", group->logical_expressions.front()->getQueryPlanStep()->getName());
        entry->set("imported", imported_groups.contains(group_id));
        entry->set("statistics", statistics);
        groups->add(entry);
    }
    bundle.set("join_orders", join_orders);
    bundle.set("relations", relations);
    bundle.set("prewhere_orders", prewhere_orders);
    bundle.set("groups", groups);
    return stringify(bundle);
}

bool importsOnlyLeaves(std::string_view scope)
{
    if (scope != "all" && scope != "leaves")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown value '{}' of `{}`, expected 'all' or 'leaves'", scope,
            CascadesParams::STATISTICS_SCOPE);
    return scope == "leaves";
}

ImportedStatistics parseImportedStatistics(const String & bundle)
{
    ImportedStatistics result;
    try
    {
        UnorderedMapWithMemoryTracking<String, String> text_of_group;
        std::string_view rest = bundle;
        while (!rest.empty())
        {
            const size_t end = rest.find('\n');
            const std::string_view line = rest.substr(0, end);
            rest = end == std::string_view::npos ? std::string_view{} : rest.substr(end + 1);
            if (line.find_first_not_of(" \t\r") == std::string_view::npos)
                continue;

            Poco::JSON::Parser parser;
            auto root = parser.parse(String(line)).extract<Poco::JSON::Object::Ptr>();
            if (!root || !root->has("version") || root->getValue<int>("version") != BUNDLE_VERSION)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected \"version\": {} in each line", BUNDLE_VERSION);
            auto groups = root->getArray("groups");
            for (size_t i = 0; groups && i < groups->size(); ++i)
            {
                auto group = groups->getObject(static_cast<unsigned>(i));
                const auto id = group->getValue<String>("id");
                auto statistics = statisticsFromJSON(*group->getObject("statistics"));
                /// The plans of a query share groups; two lines with other statistics for one group are not one export.
                const String text = stringify(*statisticsToJSON(statistics));
                if (auto [it, inserted] = text_of_group.emplace(id, text); !inserted && it->second != text)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The group {} has different statistics in two lines", id);
                result.statistics_of_group[id] = std::move(statistics);
            }
            auto relations = root->getArray("relations");
            for (size_t i = 0; relations && i < relations->size(); ++i)
            {
                auto relation = relations->getObject(static_cast<unsigned>(i));
                auto & imported = result.relations.emplace_back();
                imported.stats = relationFromJSON(*relation);
                const auto hash = relation->getValue<String>("hash");
                const auto [parsed_end, error] = std::from_chars(hash.data(), hash.data() + hash.size(), imported.hash, 16);
                if (hash.empty() || error != std::errc{} || parsed_end != hash.data() + hash.size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the relation hash '{}'", hash);
            }
        }
        return result;
    }
    catch (Exception & e)
    {
        e.addMessage("While parsing the query parameter `{}`", CascadesParams::STATISTICS);
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the query parameter `{}`: {}", CascadesParams::STATISTICS, e.displayText());
    }
}

}
