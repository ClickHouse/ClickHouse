#include <Storages/TimeSeries/PrometheusQueryToSQL/applyLabelManipulationFunction.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/stepsInTimeSeriesRange.h>
#include <Common/isValidUTF8.h>
#include <Common/quoteString.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/makeNoDuplicateSeriesPerStepCheck.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>

#include <algorithm>
#include <unordered_map>


namespace DB::ErrorCodes
{
    extern const int CANNOT_EXECUTE_PROMQL_QUERY;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    struct ImplInfo
    {
        std::string_view ch_function_name;

        /// The allowed number of PromQL arguments, both included.
        /// If `max_arguments` isn't set then any number of arguments starting from `min_arguments` is allowed.
        size_t min_arguments;
        size_t max_arguments = static_cast<size_t>(-1);

        /// The index of the PromQL argument which is the destination label. It must be a valid label name.
        size_t dest_label_index;

        /// If set, PromQL arguments from this index onward are source labels, which must be valid label names.
        size_t src_labels_index = static_cast<size_t>(-1);

        /// If set, the PromQL argument at this index is a source label.
        size_t src_label_index = static_cast<size_t>(-1);
        size_t regex_index = static_cast<size_t>(-1);
    };

    const ImplInfo * getImplInfo(std::string_view function_name)
    {
        static const std::unordered_map<std::string_view, ImplInfo> impl_map = {
            {
                "label_replace",
                {
                    .ch_function_name = "timeSeriesReplaceTag",
                    .min_arguments = 5,
                    .max_arguments = 5,
                    .dest_label_index = 1,
                    .src_label_index = 3,
                    .regex_index = 4,
                },
            },
            {
                "label_join",
                {
                    .ch_function_name = "timeSeriesJoinTags",
                    .min_arguments = 3,
                    .dest_label_index = 1,
                    .src_labels_index = 3,
                },
            },
        };

        auto it = impl_map.find(function_name);
        if (it == impl_map.end())
            return nullptr;

        return &it->second;
    }

    /// Checks that a label name argument is a valid label name.
    /// Reads the text from the string literal node, because `SQLQueryPiece::string_value` isn't set
    /// if the evaluation range of the literal is empty (see `fromLiteral`).
    void checkLabelName(const PrometheusQueryTree::Function * function_node, size_t argument_index)
    {
        const auto * argument_node = function_node->getArguments().at(argument_index);
        if (argument_node->node_type != PrometheusQueryTree::NodeType::StringLiteral)
        {
            throw Exception(
                ErrorCodes::CANNOT_EXECUTE_PROMQL_QUERY,
                "{} expects a string literal in argument #{}",
                function_node->getTypeAndName(),
                argument_index + 1);
        }

        const auto & label_name = static_cast<const PrometheusQueryTree::StringLiteral *>(argument_node)->string;
        if (label_name.empty() || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(label_name.data()), label_name.size()))
        {
            throw Exception(
                ErrorCodes::CANNOT_EXECUTE_PROMQL_QUERY,
                "{} received invalid label name {} in argument #{}",
                function_node->getTypeAndName(),
                quoteString(label_name),
                argument_index + 1);
        }
    }

    /// Checks if the types of the specified arguments are valid for a chain of nested label manipulation functions.
    /// See `applyLabelManipulationFunction` for `function_nodes` and `arguments`.
    void checkArgumentTypes(
        const std::vector<const PrometheusQueryTree::Function *> & function_nodes,
        const std::vector<SQLQueryPiece> & arguments,
        const ConverterContext & context)
    {
        size_t argument_pos = 0;

        for (size_t i = 0; i != function_nodes.size(); ++i)
        {
            const auto * function_node = function_nodes[i];
            const auto * impl_info = getImplInfo(function_node->function_name);
            chassert(impl_info);

            size_t num_arguments = function_node->getArguments().size();

            if (impl_info->min_arguments == impl_info->max_arguments)
            {
                checkNumberOfArguments(function_node, num_arguments, impl_info->min_arguments);
            }
            else
            {
                chassert(impl_info->max_arguments == static_cast<size_t>(-1));
                checkNumberOfArgumentsAtLeast(function_node, num_arguments, impl_info->min_arguments);
            }

            /// The first argument of each function except the innermost one is the previous function.
            /// It always returns an instant vector, and it isn't in `arguments`.
            for (size_t j = (i ? 1 : 0); j < num_arguments; ++j)
            {
                checkArgumentType(
                    function_node, arguments.at(argument_pos), j, j ? ResultType::STRING : ResultType::INSTANT_VECTOR, context);
                ++argument_pos;
            }

            checkLabelName(function_node, impl_info->dest_label_index);

            for (size_t j = impl_info->src_labels_index; j < num_arguments; ++j)
                checkLabelName(function_node, j);
        }

        chassert(argument_pos == arguments.size());
    }

    /// Collects the string arguments of a chain of nested label manipulation functions:
    /// all the arguments except the first argument of the innermost function.
    /// See `applyLabelManipulationFunction` for `function_nodes` and `arguments`.
    Strings collectStringArguments(
        const std::vector<const PrometheusQueryTree::Function *> & function_nodes, const std::vector<SQLQueryPiece> & arguments)
    {
        Strings string_arguments;
        string_arguments.reserve(arguments.size() - 1);

        /// The first argument of the innermost function is skipped.
        size_t argument_pos = 1;

        for (const auto * function_node : function_nodes)
        {
            const auto * impl_info = getImplInfo(function_node->function_name);
            chassert(impl_info);

            for (size_t i = 1; i < function_node->getArguments().size(); ++i)
            {
                String string_argument = arguments.at(argument_pos).string_value;
                ++argument_pos;

                /// Prometheus doesn't validate the source label of `label_replace`, and a label with an empty or invalid UTF-8 name
                /// can't exist there, so such a source label always behaves like a missing label. The tags stored in a `TimeSeries`
                /// table can have invalid UTF-8 names, so we replace such a source label with the empty name, which can't be stored.
                /// TODO: This check should belong to `checkArgumentTypes`, consider moving it there.
                if ((i == impl_info->src_label_index)
                    && !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(string_argument.data()), string_argument.size()))
                    string_argument.clear();

                /// Prometheus lets `.` match newlines by default in `label_replace`.
                if (i == impl_info->regex_index)
                    string_argument.insert(0, "(?s)");

                string_arguments.push_back(std::move(string_argument));
            }
        }

        return string_arguments;
    }

    /// Returns whether one of the functions can change the metric name, i.e. its destination label is `__name__`.
    bool canChangeMetricName(const std::vector<const PrometheusQueryTree::Function *> & function_nodes, const Strings & string_arguments)
    {
        /// The position of the first string argument of the current function.
        size_t string_argument_pos = 0;

        for (const auto * function_node : function_nodes)
        {
            const auto * impl_info = getImplInfo(function_node->function_name);
            chassert(impl_info);

            /// `dest_label_index` counts the first argument of the function too, which isn't in `string_arguments`.
            if (string_arguments.at(string_argument_pos + impl_info->dest_label_index - 1) == kMetricName)
                return true;

            string_argument_pos += function_node->getArguments().size() - 1;
        }

        return false;
    }

    /// Applies the functions to `group` one by one: returns fN(...f2(f1(group, 'arg2', 'arg3', ...), ...)...)
    ASTPtr transformGroupASTForLabelManipulationFunction(
        ASTPtr group, const std::vector<const PrometheusQueryTree::Function *> & function_nodes, const Strings & string_arguments)
    {
        size_t string_argument_pos = 0;

        for (const auto * function_node : function_nodes)
        {
            const auto * impl_info = getImplInfo(function_node->function_name);
            chassert(impl_info);

            auto function = makeASTFunction(impl_info->ch_function_name);
            auto & function_arguments = function->arguments->children;
            function_arguments.push_back(std::move(group));

            /// The source labels passed as an array.
            Array src_labels;

            for (size_t i = 1; i < function_node->getArguments().size(); ++i)
            {
                const String & string_argument = string_arguments.at(string_argument_pos);
                ++string_argument_pos;

                if (i < impl_info->src_labels_index)
                    function_arguments.push_back(make_intrusive<ASTLiteral>(string_argument));
                else
                    src_labels.emplace_back(string_argument);
            }

            if (impl_info->src_labels_index != static_cast<size_t>(-1))
                function_arguments.push_back(make_intrusive<ASTLiteral>(std::move(src_labels)));

            group = std::move(function);
        }

        return group;
    }
}


bool isLabelManipulationFunction(std::string_view function_name)
{
    return getImplInfo(function_name) != nullptr;
}


LabelManipulationFunctionChain getLabelManipulationFunctionChain(const PrometheusQueryTree::Function * function_node)
{
    chassert(isLabelManipulationFunction(function_node->function_name));

    LabelManipulationFunctionChain chain;
    auto & function_nodes = chain.function_nodes;

    function_nodes.push_back(function_node);
    while (true)
    {
        const auto & argument_nodes = function_nodes.back()->getArguments();
        if (argument_nodes.empty() || (argument_nodes[0]->node_type != NodeType::Function))
            break;

        const auto * nested_function = static_cast<const PrometheusQueryTree::Function *>(argument_nodes[0]);
        if (!isLabelManipulationFunction(nested_function->function_name))
            break;

        function_nodes.push_back(nested_function);
    }

    std::reverse(function_nodes.begin(), function_nodes.end());

    for (size_t i = 0; i != function_nodes.size(); ++i)
    {
        const auto & argument_nodes = function_nodes[i]->getArguments();
        for (size_t j = (i ? 1 : 0); j < argument_nodes.size(); ++j)
            chain.argument_nodes.push_back(argument_nodes[j]);
    }

    return chain;
}


SQLQueryPiece applyLabelManipulationFunction(
    const std::vector<const PrometheusQueryTree::Function *> & function_nodes,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context)
{
    chassert(!function_nodes.empty());

    checkArgumentTypes(function_nodes, arguments, context);

    Strings string_arguments = collectStringArguments(function_nodes, arguments);
    bool can_change_metric_name = canChangeMetricName(function_nodes, string_arguments);

    auto & first_argument = arguments[0];

    auto res = first_argument;
    res.node = function_nodes.back();

    /// In the comments below `f(group)` means all the functions applied to `group` one by one:
    /// fN(...f2(f1(group, 'arg2', 'arg3', ...), ...)...)
    switch (first_argument.store_method)
    {
        case StoreMethod::EMPTY:
        {
            return res;
        }

        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        case StoreMethod::SCALAR_GRID:
        {
            /// For const scalar:
            /// SELECT f(0) AS group, arrayResize([], <count_of_time_steps>, <scalar_value>) AS values
            ///
            /// For single scalar:
            /// SELECT f(0) AS group, arrayResize([], <count_of_time_steps>, value) AS values FROM <subquery>
            ///
            /// For scalar grid:
            /// SELECT f(0) AS group, values
            /// FROM <scalar_grid>
            SelectQueryBuilder builder;

            builder.select_list.push_back(
                transformGroupASTForLabelManipulationFunction(timeSeriesNoTagsGroupToAST(), function_nodes, string_arguments));
            builder.select_list.back()->setAlias(ColumnNames::Group);

            ASTPtr values;
            if (first_argument.store_method == StoreMethod::SCALAR_GRID)
            {
                values = make_intrusive<ASTIdentifier>(ColumnNames::Values);
            }
            else
            {
                ASTPtr value = (first_argument.store_method == StoreMethod::CONST_SCALAR)
                    ? timeSeriesScalarToAST(first_argument.scalar_value)
                    : make_intrusive<ASTIdentifier>(ColumnNames::Value);

                values = makeASTFunction(
                    "arrayResize",
                    make_intrusive<ASTLiteral>(Array{}),
                    make_intrusive<ASTLiteral>(
                        stepsInTimeSeriesRange(first_argument.start_time, first_argument.end_time, first_argument.step)),
                    value);

                values->setAlias(ColumnNames::Values);
            }

            builder.select_list.push_back(std::move(values));

            if (first_argument.select_query)
            {
                context.subqueries.emplace_back(
                    SQLSubquery{context.subqueries.size(), std::move(first_argument.select_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;
            }

            res.select_query = builder.getSelectQuery();
            res.store_method = StoreMethod::VECTOR_GRID;
            res.scalar_value = {};
            res.metric_name_count = can_change_metric_name ? MetricNameCount::UNKNOWN : MetricNameCount::ZERO;

            return res;
        }

        case StoreMethod::VECTOR_GRID:
        {
            /// Step 1:
            /// SELECT f(group) AS new_group, anyForEach(values) AS values
            /// FROM <vector_grid>
            /// GROUP BY new_group
            /// HAVING timeSeriesThrowDuplicateSeriesIf(arrayExists(c -> c > 1, countForEach(<vector_grid>.values)), new_group) = 0
            ///
            /// Series which get the same `new_group` are merged step by step; an exception is thrown only if two of them
            /// have values at the same step, that's how Prometheus evaluates it.
            /// Prometheus checks that after each function, and here one check after the last function is enough:
            /// series which get the same group after some function keep the same group after the next functions.
            ASTPtr label_replacing_query;
            {
                SelectQueryBuilder builder;

                builder.select_list.push_back(transformGroupASTForLabelManipulationFunction(
                    make_intrusive<ASTIdentifier>(ColumnNames::Group), function_nodes, string_arguments));
                builder.select_list.back()->setAlias(ColumnNames::NewGroup);

                builder.select_list.push_back(makeNoDuplicateSeriesPerStepValues(make_intrusive<ASTIdentifier>(ColumnNames::Values)));
                builder.select_list.back()->setAlias(ColumnNames::Values);

                context.subqueries.emplace_back(
                    SQLSubquery{context.subqueries.size(), std::move(first_argument.select_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;

                builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

                builder.having = makeNoDuplicateSeriesPerStepCheck(
                    make_intrusive<ASTIdentifier>(Strings{builder.from_table, ColumnNames::Values}),
                    make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

                label_replacing_query = builder.getSelectQuery();
            }

            /// Step 2:
            /// SELECT new_group AS group, values
            /// FROM step1
            ASTPtr column_renaming_query;
            {
                SelectQueryBuilder builder;

                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
                builder.select_list.back()->setAlias(ColumnNames::Group);

                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

                context.subqueries.emplace_back(
                    SQLSubquery{context.subqueries.size(), std::move(label_replacing_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;

                column_renaming_query = builder.getSelectQuery();
            }

            res.select_query = std::move(column_renaming_query);

            if (can_change_metric_name)
                res.metric_name_count = MetricNameCount::UNKNOWN;

            return res;
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::SAMPLES:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here because these store methods are incompatible with the allowed argument types
            /// (see checkArgumentTypes()).
            throwUnexpectedStoreMethod(first_argument, context);
        }
    }

    UNREACHABLE();
}

}
