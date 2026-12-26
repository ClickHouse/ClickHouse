#include <Interpreters/PlanDocumentRuntimeFilters.h>

#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace
{

using Node = PlanDocument::Node;
using NodeKind = PlanDocument::NodeKind;
using RuntimeFilterUse = PlanDocument::RuntimeFilterUse;
using ColumnNames = SetWithMemoryTracking<String>;

/// The name of the column, if the expression is only a column.
std::optional<String> tryGetColumnName(const ASTPtr & expression)
{
    const auto * identifier = expression->as<ASTIdentifier>();
    if (!identifier || !identifier->isShort())
        return {};
    return identifier->name();
}

void collectConjuncts(const ASTPtr & condition, ASTs & conjuncts)
{
    const auto * function = condition->as<ASTFunction>();
    if (!function || function->name != "and" || !function->arguments)
    {
        conjuncts.push_back(condition);
        return;
    }
    for (const auto & argument : function->arguments->children)
        collectConjuncts(argument, conjuncts);
}

/// Whether the join, with rows of its input `side` dropped, returns the same rows without the ones that it made from
/// the dropped rows. A join that returns a row for each row of the other input does not: that row gets default
/// values, or the values of another match.
bool returnsSameRowsWithoutDropped(const Node & join, size_t side)
{
    const bool returns_rows_of_side = (join.join_kind == "left" && side == 0) || (join.join_kind == "right" && side == 1);
    if (join.join_strictness == "all")
        return join.join_kind == "inner" || returns_rows_of_side;
    /// An `asof` join makes at most one row for each row of its input 0. The rows of its input 1 are different:
    /// without one of them, a row of the input 0 can get another match.
    if (join.join_strictness == "asof")
        return side == 0;
    return returns_rows_of_side;
}

/// Whether the join returns nothing for a row of its input `side` that has no match in the other input.
bool returnsNothingWithoutMatch(const Node & join, size_t side)
{
    const bool returns_all_rows_of_other_side = (join.join_kind == "left" && side == 1) || (join.join_kind == "right" && side == 0);
    if (join.join_strictness == "semi")
        return join.join_kind == "left" || join.join_kind == "right";
    if (join.join_strictness == "anti")
        return returns_all_rows_of_other_side;
    return join.join_kind == "inner" || returns_all_rows_of_other_side;
}

class RuntimeFilterPlaceChecker
{
public:
    RuntimeFilterPlaceChecker(const PlanDocument & document_, const ContextPtr & context_)
        : document(document_)
        , context(context_)
        , consumers(document_.nodes.size())
    {
        for (size_t index = 0; index < document.nodes.size(); ++index)
        {
            const auto & node = document.nodes[index];
            for (const size_t input : node.inputs)
                consumers[input].push_back(index);
            for (const auto & filter : node.build_runtime_filters)
            {
                build_places.emplace(filter.id, BuildPlace{.join = index, .key = filter.key, .excludes = filter.excludes});
                if (filter.excludes)
                    places.filters_that_exclude.insert(filter.id);
            }
        }
    }

    PlanDocumentRuntimeFilterPlaces run()
    {
        for (size_t index = 0; index < document.nodes.size(); ++index)
            for (const auto & filter : document.nodes[index].apply_runtime_filters)
                checkPlace(index, filter);
        return std::move(places);
    }

private:
    struct BuildPlace
    {
        size_t join = 0;
        String key;
        bool excludes = false;
    };

    /// One node applies one filter: `apply_node` and `filter`. `join` is the join that makes the filter.
    struct Place
    {
        const Node & apply_node;
        const RuntimeFilterUse & filter;
        const Node & join;
    };

    void checkPlace(size_t apply_index, const RuntimeFilterUse & filter)
    {
        const auto & build = build_places.at(filter.id);
        const Place place{.apply_node = document.nodes[apply_index], .filter = filter, .join = document.nodes[build.join]};

        const auto & columns = place.apply_node.columns;
        if (place.apply_node.kind == NodeKind::Read && std::ranges::find(columns, filter.key) == columns.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the key '{}' of the runtime filter '{}' is not a column of the read node '{}'",
                filter.key, filter.id, place.apply_node.id);

        /// The columns of `current` that have the key values of the rows of the node that applies the filter.
        ColumnNames names{filter.key};
        size_t current = apply_index;
        while (true)
        {
            const size_t consumer = consumerOf(current, place);
            const auto & consumer_node = document.nodes[consumer];
            const size_t input_position = consumer_node.inputs.front() == current ? 0 : 1;
            places.nodes_above_apply_places.insert(consumer);

            if (consumer == build.join)
            {
                checkJoinThatMakesFilter(place, input_position, names, build);
                setBuildInput(place, 1 - input_position);
                return;
            }

            names = namesAbove(consumer, input_position, names, place);
            current = consumer;
        }
    }

    /// The one node that has `node_index` as an input.
    [[nodiscard]] size_t consumerOf(size_t node_index, const Place & place) const
    {
        const auto & consumers_of_node = consumers[node_index];
        if (consumers_of_node.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' applies the runtime filter '{}', but its rows do not go to an input of the "
                "join node '{}', which makes the filter",
                place.apply_node.id, place.filter.id, place.join.id);

        /// The filter would drop rows that another consumer of the node needs.
        if (consumers_of_node.size() > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' applies the runtime filter '{}', and the node '{}', which gets its rows, is an "
                "input of more than one node. A runtime filter cannot be applied in such a node or below it",
                place.apply_node.id, place.filter.id, document.nodes[node_index].id);
        return consumers_of_node.front();
    }

    [[noreturn]] static void throwCannotPass(const Node & node, const Place & place, const char * reason)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the node '{}' applies the runtime filter '{}', which the join node '{}' makes, and the node '{}' "
            "is between them. {}",
            place.apply_node.id, place.filter.id, place.join.id, node.id, reason);
    }

    /// The columns of `node` that have the key values, when the columns `names` of its input `input_position` have them.
    ColumnNames namesAbove(size_t node_index, size_t input_position, const ColumnNames & names, const Place & place)
    {
        const auto & node = document.nodes[node_index];
        switch (node.kind)
        {
            case NodeKind::Filter:
            case NodeKind::Exchange:
            case NodeKind::Distinct:
                return names;
            case NodeKind::Sort:
                if (node.limit)
                    throwCannotPass(node, place, "A sort with a limit returns other rows when rows of its input are dropped");
                return names;
            case NodeKind::Limit:
            case NodeKind::LimitBy:
                throwCannotPass(node, place, "A limit returns other rows when rows of its input are dropped");
            case NodeKind::ArrayJoin:
                return namesAboveArrayJoin(node, names, place);
            case NodeKind::Window:
                throwCannotPass(node, place, "A window function returns other values when rows of its input are dropped");
            case NodeKind::Fill:
                throwCannotPass(node, place, "A node that adds rows returns other rows when rows of its input are dropped");
            case NodeKind::Union:
                throwCannotPass(node, place, "A runtime filter below a union has no form in a plan document");
            case NodeKind::Intersect:
            case NodeKind::Except:
                throwCannotPass(node, place, "Such a node returns other rows when rows of one input are dropped");
            case NodeKind::Project:
                return namesAboveProject(node, names, place);
            case NodeKind::Aggregate:
                return namesAboveAggregate(node, names, place);
            case NodeKind::Join:
                if (!returnsSameRowsWithoutDropped(node, input_position))
                    throwCannotPass(node, place,
                        "With rows of this input dropped, a join of this kind returns rows with other values");
                return namesAboveJoin(node_index, names);
            case NodeKind::Read:
                break;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The read node '{}' of a plan document has an input", node.id);
    }

    [[nodiscard]] ColumnNames namesAboveProject(const Node & node, const ColumnNames & names, const Place & place) const
    {
        ColumnNames result;
        for (const auto & text : node.columns)
        {
            ParserExpressionWithOptionalAlias parser(/*allow_alias_without_as_keyword=*/ false);
            const auto expression = parse(parser, text, node, "a column");
            const auto column = tryGetColumnName(expression);
            if (!column || !names.contains(*column))
                continue;
            const auto alias = expression->tryGetAlias();
            result.insert(alias.empty() ? *column : alias);
        }

        if (result.empty())
            throwCannotPass(node, place, "This node does not return the key column of the filter as it is");
        return result;
    }

    /// The node makes the rows of each row of its input on their own, so without a row of the input the result only
    /// lacks the rows made from it. A column with arrays gets their elements, so it no longer has the key values.
    [[nodiscard]] static ColumnNames namesAboveArrayJoin(const Node & node, ColumnNames names, const Place & place)
    {
        for (const auto & column : node.columns)
            names.erase(column);

        if (names.empty())
            throwCannotPass(node, place, "This node replaces the key column of the filter with the elements of its arrays");
        return names;
    }

    /// The rows of a group have one value of each key. With the key column of the filter among the keys, the filter
    /// drops all rows of a group or none of them, so the other groups keep their values. A subtotal is made from the
    /// rows of several groups, so it would get another value.
    [[nodiscard]] ColumnNames namesAboveAggregate(const Node & node, const ColumnNames & names, const Place & place) const
    {
        if (!node.grouping.empty() || !node.grouping_sets.empty())
            throwCannotPass(node, place,
                "This aggregation also returns subtotals, and a subtotal gets another value when the rows of a group are dropped");

        ColumnNames result;
        for (const auto & text : node.keys)
        {
            ParserExpression parser;
            const auto column = tryGetColumnName(parse(parser, text, node, "a key"));
            if (column && names.contains(*column))
                result.insert(*column);
        }

        if (result.empty())
            throwCannotPass(node, place,
                "The key column of the filter is not a key of this aggregation, so with rows dropped a group gets other values");
        return result;
    }

    /// The conditions that `AND` joins in the `on` expression of the join.
    [[nodiscard]] ASTs conditionsOfOn(const Node & join) const
    {
        ParserExpression parser;
        ASTs conjuncts;
        collectConjuncts(parse(parser, join.condition, join, "the `on` expression"), conjuncts);
        return conjuncts;
    }

    /// The pairs of columns that the `on` expression of the join compares with an equality, which `AND` joins to the
    /// other conditions.
    [[nodiscard]] VectorWithMemoryTracking<std::pair<String, String>> equalColumnsOf(const Node & join) const
    {
        VectorWithMemoryTracking<std::pair<String, String>> equal_columns;
        for (const auto & conjunct : conditionsOfOn(join))
        {
            const auto * function = conjunct->as<ASTFunction>();
            if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
                continue;

            const auto left = tryGetColumnName(function->arguments->children[0]);
            const auto right = tryGetColumnName(function->arguments->children[1]);
            if (left && right)
                equal_columns.emplace_back(*left, *right);
        }
        return equal_columns;
    }

    /// An inner join returns only rows in which each equality of its `on` expression holds. So a column that such an
    /// equality compares with a column that has the key values has them too.
    ColumnNames namesAboveJoin(size_t join_index, ColumnNames names)
    {
        const auto & join = document.nodes[join_index];
        if (join.join_kind != "inner")
            return names;

        const auto equal_columns = equalColumnsOf(join);
        /// An equality can give a column that another equality passes on, so repeat until nothing is added.
        for (bool added = true; added;)
        {
            added = false;
            for (const auto & [left, right] : equal_columns)
            {
                if (names.contains(left) == names.contains(right))
                    continue;
                names.insert(left);
                names.insert(right);
                places.equal_key_columns_of_join[join_index].emplace(left, right);
                added = true;
            }
        }
        return names;
    }

    void checkJoinThatMakesFilter(const Place & place, size_t input_position, const ColumnNames & names, const BuildPlace & build) const
    {
        const auto & join = place.join;
        const auto & build_key = build.key;
        if (build.excludes)
            checkJoinDropsRowsWithMatch(place, input_position);
        else if (!returnsNothingWithoutMatch(join, input_position))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the node '{}' applies the runtime filter '{}' below the input {} of the join node '{}'. A "
                "join of this kind returns the rows of this input that have no match, so the filter cannot drop them",
                place.apply_node.id, place.filter.id, input_position, join.id);

        for (const auto & [left, right] : equalColumnsOf(join))
            if ((left == build_key && names.contains(right)) || (right == build_key && names.contains(left)))
                return;

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the join node '{}' makes the runtime filter '{}' from the column '{}', and the node '{}' applies "
            "it to the column '{}', which comes to the join as: {}. The `on` expression of the join must have an equality "
            "of these two columns, joined to its other conditions with `AND`",
            join.id, place.filter.id, build_key, place.apply_node.id, place.filter.key, fmt::join(names, ", "));
    }

    /// A filter with `excludes` drops the rows that have a match in the other input. Only an anti join returns nothing
    /// for such a row, and only for a row of the input whose rows it returns: the left input of a `left anti` join, the
    /// right input of a `right anti` join. With one more condition in `on`, a row with an equal key could be a row
    /// without a match, which the join returns.
    void checkJoinDropsRowsWithMatch(const Place & place, size_t input_position) const
    {
        const auto & join = place.join;
        const bool returns_rows_of_input
            = (join.join_kind == "left" && input_position == 0) || (join.join_kind == "right" && input_position == 1);
        if (join.join_strictness != "anti" || !returns_rows_of_input)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' makes the runtime filter '{}' with `excludes`, and the node '{}' applies "
                "it below the input {} of the join. Such a filter drops the rows that have a match, so the join must have "
                "the strictness anti, and the filter must be applied below the input whose rows the join returns: the "
                "input 0 of a left join, the input 1 of a right join",
                join.id, place.filter.id, place.apply_node.id, input_position);

        if (conditionsOfOn(join).size() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' makes the runtime filter '{}' with `excludes`, so its `on` expression "
                "must be only the equality of the two key columns. With one more condition, a row with an equal key "
                "can be a row without a match, which the join returns",
                join.id, place.filter.id);
    }

    void setBuildInput(const Place & place, size_t build_input)
    {
        const auto [position, is_new] = places.build_input_of_filter.emplace(place.filter.id, build_input);
        if (!is_new && position->second != build_input)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the runtime filter '{}' is applied below both inputs of the join node '{}', which makes it "
                "from the rows of one of them",
                place.filter.id, place.join.id);
    }

    ASTPtr parse(IParser & parser, const String & text, const Node & node, const char * what) const
    {
        const auto & settings = context->getSettingsRef();
        return parseQuery(
            parser, text, fmt::format("{} of the plan node '{}'", what, node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    }

    const PlanDocument & document;
    ContextPtr context;
    /// For each node, the nodes that have it as an input.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> consumers;
    MapWithMemoryTracking<String, BuildPlace> build_places;
    PlanDocumentRuntimeFilterPlaces places;
};

}

PlanDocumentRuntimeFilterPlaces checkPlanDocumentRuntimeFilters(const PlanDocument & document, const ContextPtr & context)
{
    return RuntimeFilterPlaceChecker(document, context).run();
}

}
