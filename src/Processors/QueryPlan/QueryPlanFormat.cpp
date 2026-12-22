#include <Formats/FormatSettings.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSet.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Functions/IFunction.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/PreparedSets.h>
#include <Functions/FunctionHelpers.h>
#include <Parsers/ExpressionOperatorPrettyLookup.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ReadFromDictionaryStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/WindowStep.h>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <variant>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB
{

namespace QueryPlanFormat
{
    constexpr std::string_view TABLE_PREFIX = "__table";

    /// Matches `__table<digits>.` at position pos, returns the position after the dot or 0 on mismatch.
    static size_t matchTablePrefix(std::string_view name, size_t pos)
    {
        if (!name.substr(pos).starts_with(TABLE_PREFIX))
            return 0;
        size_t j = pos + TABLE_PREFIX.size();
        while (j < name.size() && std::isdigit(static_cast<unsigned char>(name[j])))
            ++j;
        if (j > pos + TABLE_PREFIX.size() && j < name.size() && name[j] == '.')
            return j + 1;
        return 0;
    }

    String trimColumnIdentifier(std::string_view name)
    {
        if (!name.contains(TABLE_PREFIX))
            return String(name);

        String result;
        result.reserve(name.size());
        size_t seg_start = 0;
        for (size_t i = 0; i < name.size();)
        {
            if (size_t after = matchTablePrefix(name, i))
            {
                result.append(name, seg_start, i - seg_start);
                i = after;
                seg_start = after;
            }
            else
            {
                ++i;
            }
        }
        result.append(name, seg_start, name.size() - seg_start);
        return result;
    }

    VectorWithMemoryTracking<MetricGroup> collectJoinInputColumns(const JoinStep & step)
    {
        const auto & input_headers = step.getInputHeaders();
        if (input_headers.size() != 2 || !input_headers[0] || !input_headers[1])
            return {};

        auto side_group = [](MetricGroupKey key, const Block & input_header) -> MetricGroup
        {
            VectorWithMemoryTracking<String> columns;
            columns.reserve(input_header.columns());
            for (const auto & column : input_header)
                columns.push_back(trimColumnIdentifier(column.name));

            String joined = columns.empty() ? String("Empty") : fmt::format("{}", fmt::join(columns, ", "));

            MetricGroup group;
            group.key = key;
            group.metrics.emplace_back(MetricKey::Unnamed, std::move(joined));
            return group;
        };

        VectorWithMemoryTracking<MetricGroup> groups;
        groups.emplace_back(side_group(MetricGroupKey::InputLeft, *input_headers[0]));
        groups.emplace_back(side_group(MetricGroupKey::InputRight, *input_headers[1]));
        return groups;
    }

    void formatJoinInputColumns(WriteBuffer & out, const JoinStep & step, const String & prefix)
    {
        for (const auto & group : collectJoinInputColumns(step))
        {
            out << prefix << toString(group.key) << ": ";
            for (const auto & metric : group.metrics)
                if (const auto * text = std::get_if<String>(&metric.value))
                    out << *text;
            out << '\n';
        }
    }

    void formatOutputColumns(const UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names, WriteBuffer & out, const IQueryPlanStep & step, const String & prefix)
    {
        /// A sink, such as the send step at the root of a query fragment, has no output header: its output is the
        /// data it sends, which is its input.
        SharedHeader header;
        if (step.hasOutputHeader())
            header = step.getOutputHeader();
        else if (step.getInputHeaders().size() == 1)
            header = step.getInputHeaders().front();

        if (!header || header->empty())
        {
            out << prefix << "Output: Empty\n";
            return;
        }

        out << prefix << "Output: ";
        bool first = true;
        for (const auto & elem : *header)
        {
            if (!first)
                out << ", ";
            first = false;
            auto it = pretty_names.find(elem.name);
            String pretty_name = it != pretty_names.end() ? it->second.expression : trimColumnIdentifier(elem.name);

            out << pretty_name;
        }
        out << '\n';
    }

    static PrettyColumnName formatFilterPretty(
        const ActionsDAG & dag,
        const String & column_name,
        const UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names,
        const UnorderedMapWithMemoryTracking<String, RuntimeFilterInfo> & runtime_filter_names,
        UnorderedMapWithMemoryTracking<FutureSet::Hash, String, PreparedSets::Hashing> & subquery_set_names,
        CancellationBudget & budget)
    {
        const auto * root = dag.tryFindInOutputs(column_name);
        if (!root)
            return PrettyColumnName(trimColumnIdentifier(column_name));

        auto atoms = ActionsDAG::extractConjunctionAtoms(root);
        PrettyNodeCache cache;

        VectorWithMemoryTracking<String> user_parts;
        VectorWithMemoryTracking<String> rf_parts;
        for (const auto * atom : atoms)
        {
            if (atom->type == ActionsDAG::ActionType::FUNCTION
                && atom->function_base
                && atom->function_base->getName() == "__applyFilter")
                rf_parts.push_back(formatNodePretty(atom, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, MAX_PRETTY_EXPRESSION_LENGTH, 4));
            else
                user_parts.push_back(formatNodePretty(atom, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, MAX_PRETTY_EXPRESSION_LENGTH, 4));
        }

        String expression;
        if (!user_parts.empty())
            expression = fmt::format(" {}", fmt::join(user_parts, " AND "));
        if (expression.empty() && rf_parts.empty())
            expression = fmt::format(" {}", trimColumnIdentifier(column_name));

        String annotation;
        if (!rf_parts.empty())
            annotation = fmt::format("Runtime filters: {}", fmt::join(rf_parts, " AND "));

        return {std::move(expression), std::move(annotation)};
    }

    namespace
    {
        struct OperatorInfo
        {
            std::string_view symbol;
            int precedence;
        };

        std::optional<OperatorInfo> getOperatorInfo(const std::string & func_name)
        {
            if (auto info = tryGetExpressionOperatorPrettyInfo(func_name))
                return OperatorInfo{info->symbol, info->precedence};
            return std::nullopt;
        }

        /// Whether `IColumn::get` would reach a `Nothing` value in `column`, which has no `Field`.
        bool hasNothingValue(const IColumn & column)
        {
            if (column.isDummy())
                return !column.empty();
            if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
            {
                /// `ColumnNullable::get` reads nothing of a NULL row.
                auto null_map = nullable->tryGetNullMapData();
                const bool has_non_null = null_map ? std::ranges::find(*null_map, 0) != null_map->end() : !nullable->empty();
                return has_non_null && hasNothingValue(nullable->getNestedColumn());
            }
            bool found = false;
            column.forEachSubcolumn([&](const IColumn::WrappedPtr & subcolumn) { found = found || hasNothingValue(*subcolumn); });
            return found;
        }

        String formatConstant(const ActionsDAG::Node * node, size_t max_length)
        {
            /// A masked secret constant must render as `[HIDDEN]`, never as the value held in its
            /// column (kept only so the query can still execute). `is_masked_secret` is the reliable
            /// signal; the name check is a fallback for a masked constant whose name is its `[HIDDEN...]`
            /// placeholder but which was reached without the flag (e.g. an aliased column keeps its own
            /// name, so the flag is what catches it there).
            if (node->is_masked_secret)
                return String(HIDDEN_SECRET);
            if (node->result_name.contains("[HIDDEN"))
                return node->result_name;

            if (!node->column)
                return node->result_name;

            if (node->result_type && WhichDataType(node->result_type).isSet())
                return node->result_name;

            /// node->column is a size-0 ColumnConst; read the value from its data column.
            const auto & data_col = node->column->getDataColumnPtr();
            if (hasNothingValue(*data_col))
                return node->result_name;

            if (data_col->byteSize() > max_length)
                return "...";

            WhichDataType data_type(node->result_type);

            if (data_type.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64())
            {
                WriteBufferFromOwnString buf;
                writeChar('\'', buf);
                node->result_type->getDefaultSerialization()->serializeText(*data_col, 0, buf, getDefaultFormatSettings());
                writeChar('\'', buf);
                return buf.str();
            }

            Field value;
            data_col->get(0, value);
            return applyVisitor(FieldVisitorToString(), value);
        }

        String getRuntimeFilterId(const ActionsDAG::Node * node)
        {
            /// The first `__applyFilter` argument is a const whose DAG result NAME is the stable
            /// structural id (`_runtime_filter_<hash>`), under which `runtime_filter_names` is keyed
            /// (`BuildRuntimeFilterStep::getFilterName`). Its VALUE is the volatile per-plan-build
            /// rendezvous key, which must never surface in EXPLAIN — so key on the result name.
            return node->children[0]->result_name;
        }

        String formatSetPretty(
            const ActionsDAG::Node * set_node,
            UnorderedMapWithMemoryTracking<FutureSet::Hash, String, PreparedSets::Hashing> & subquery_set_names,
            size_t max_length)
        {
            static constexpr size_t MAX_SET_ELEMENTS_TO_SHOW = 10;

            if (!set_node->column)
                return trimColumnIdentifier(set_node->result_name);

            const ColumnSet * column_set = typeid_cast<const ColumnSet *>(&set_node->column->getDataColumn());

            if (!column_set || !column_set->getData())
                return trimColumnIdentifier(set_node->result_name);

            FutureSetPtr future_set = column_set->getData();

            if (const auto * from_storage = typeid_cast<const FutureSetFromStorage *>(future_set.get()))
            {
                if (auto storage_id = from_storage->getStorageID())
                    return storage_id->getFullNameNotQuoted();
                return trimColumnIdentifier(set_node->result_name);
            }

            if (typeid_cast<const FutureSetFromSubquery *>(future_set.get()))
            {
                auto [it, inserted] = subquery_set_names.try_emplace(
                    future_set->getHash(),
                    fmt::format("subquery{}", subquery_set_names.size() + 1));
                return it->second;
            }

            if (auto * from_tuple = typeid_cast<FutureSetFromTuple *>(future_set.get()))
            {
                Columns key_columns = from_tuple->getKeyColumns();
                if (key_columns.empty())
                    return trimColumnIdentifier(set_node->result_name);

                size_t num_rows = key_columns[0]->size();
                size_t num_keys = key_columns.size();
                size_t to_show = std::min(num_rows, MAX_SET_ELEMENTS_TO_SHOW);

                String result = "(";
                for (size_t row = 0; row < to_show; ++row)
                {
                    if (row > 0)
                        result += ", ";
                    if (std::ranges::any_of(key_columns, [&](const ColumnPtr & column) { return column->byteSizeAt(row) > max_length; }))
                        return result + "...)";
                    if (num_keys > 1)
                        result += "(";
                    for (size_t col = 0; col < num_keys; ++col)
                    {
                        if (col > 0)
                            result += ", ";
                        Field value;
                        key_columns[col]->get(row, value);
                        result += applyVisitor(FieldVisitorToString(), value);
                    }
                    if (num_keys > 1)
                        result += ")";
                }
                if (num_rows > to_show)
                    result += fmt::format(", ... {} more", num_rows - to_show);
                result += ")";
                return result;
            }

            return trimColumnIdentifier(set_node->result_name);
        }
    }

    String formatNodePretty(
        const ActionsDAG::Node * node,
        const UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names,
        const UnorderedMapWithMemoryTracking<String, RuntimeFilterInfo> & runtime_filter_names,
        UnorderedMapWithMemoryTracking<FutureSet::Hash, String, PreparedSets::Hashing> & subquery_set_names,
        PrettyNodeCache & cache,
        CancellationBudget & budget,
        size_t max_length,
        int parent_precedence)
    {
        using ActionType = ActionsDAG::ActionType;

        /// A masked secret carrier (a folded constant, which may be a FUNCTION node with a constant
        /// column, not only a COLUMN node) must render as `[HIDDEN]` regardless of its node type,
        /// before we dispatch into formatting its value or its child expression.
        if (node->is_masked_secret)
            return String(HIDDEN_SECRET);

        auto key = std::make_pair(node, parent_precedence);
        if (auto it = cache.find(key); it != cache.end())
            return it->second;

        String formatted = [&]() -> String
        {
            switch (node->type)
            {
                case ActionType::INPUT:
                {
                    if (auto it = pretty_names.find(node->result_name); it != pretty_names.end())
                        return it->second.expression;
                    return trimColumnIdentifier(node->result_name);
                }

                case ActionType::COLUMN:
                    return formatConstant(node, max_length);
                case ActionType::ALIAS:
                {
                    String inner = formatNodePretty(node->children.front(), pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, parent_precedence);
                    if (inner != "...")
                        return inner;
                    String name = trimColumnIdentifier(node->result_name);
                    return name.size() <= max_length ? name : inner;
                }

                case ActionType::ARRAY_JOIN:
                    return "arrayJoin(" + formatNodePretty(node->children.front(), pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length) + ")";

                case ActionType::FUNCTION:
                {
                    auto func_name = node->function_base->getName();

                    if (func_name == "__applyFilter")
                    {
                        String filter_id = getRuntimeFilterId(node);
                        const auto * probe_node = node->children[1];
                        String probe_column;
                        if (auto pit = pretty_names.find(probe_node->result_name); pit != pretty_names.end())
                            probe_column = pit->second.expression;
                        else
                            probe_column = trimColumnIdentifier(probe_node->result_name);

                        if (auto it = runtime_filter_names.find(filter_id); it != runtime_filter_names.end())
                        {
                            const auto & pretty_filter_name = it->second.pretty_name;
                            const auto & build_column = it->second.build_column_name;
                            const auto & build_table = it->second.build_table_name;
                            if (build_table.empty())
                                return fmt::format("{}({}, {})", pretty_filter_name, probe_column, build_column);
                            return fmt::format("{}({}, {} from {})", pretty_filter_name, probe_column, build_column, build_table);
                        }
                        return fmt::format("{}({})", filter_id, probe_column);
                    }

                    if ((func_name == "_CAST" || func_name == "CAST") && node->children.size() == 2)
                    {
                        auto inner = formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length);
                        Field type_field;
                        node->children[1]->column->get(0, type_field);
                        return "CAST(" + inner + " AS " + type_field.safeGet<String>() + ")";
                    }

                    auto op_info = getOperatorInfo(func_name);

                    if (func_name == "not" && node->children.size() == 1)
                    {
                        String result = "NOT " + formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence);
                        if (op_info->precedence < parent_precedence)
                            result = "(" + std::move(result) + ")";
                        return result;
                    }

                    if (func_name == "negate" && node->children.size() == 1)
                    {
                        String result = "-" + formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence);
                        if (op_info->precedence < parent_precedence)
                            result = "(" + std::move(result) + ")";
                        return result;
                    }

                    if (func_name == "isNull" && node->children.size() == 1)
                        return formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence) + " IS NULL";

                    if (func_name == "isNotNull" && node->children.size() == 1)
                        return formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence) + " IS NOT NULL";

                    if ((func_name == "and" || func_name == "or") && node->children.size() >= 2)
                    {
                        String separator = fmt::format(" {} ", op_info->symbol);
                        VectorWithMemoryTracking<String> parts;
                        parts.reserve(node->children.size());
                        for (const auto * child : node->children)
                            parts.push_back(formatNodePretty(child, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence));

                        String result = fmt::format("{}", fmt::join(parts, separator));
                        if (op_info->precedence < parent_precedence)
                            result = "(" + std::move(result) + ")";
                        return result;
                    }

                    if (func_name == "arrayElement" && node->children.size() == 2)
                    {
                        auto arr = formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence);
                        auto idx = formatNodePretty(node->children[1], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length);
                        return arr + "[" + idx + "]";
                    }

                    if (func_name == "tupleElement" && node->children.size() == 2)
                    {
                        auto tup = formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence);
                        auto elem = formatNodePretty(node->children[1], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length);
                        return tup + "." + elem;
                    }

                    if (op_info && (op_info->symbol == "IN" || op_info->symbol == "NOT IN")
                        && node->children.size() == 2)
                    {
                        auto lhs = formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence);
                        auto rhs = formatSetPretty(node->children[1], subquery_set_names, max_length);
                        String result = fmt::format("{} {} {}", lhs, op_info->symbol, rhs);
                        if (op_info->precedence < parent_precedence)
                            result = "(" + std::move(result) + ")";
                        return result;
                    }

                    if (op_info && !op_info->symbol.empty() && node->children.size() == 2)
                    {
                        String result = fmt::format("{} {} {}",
                            formatNodePretty(node->children[0], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence),
                            op_info->symbol,
                            formatNodePretty(node->children[1], pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length, op_info->precedence));
                        if (op_info->precedence < parent_precedence)
                            result = "(" + std::move(result) + ")";
                        return result;
                    }

                    VectorWithMemoryTracking<String> args;
                    args.reserve(node->children.size());
                    for (const auto * child : node->children)
                        args.push_back(formatNodePretty(child, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, max_length));

                    return func_name + "(" + fmt::format("{}", fmt::join(args, ", ")) + ")";
                }

                default:
                    return node->result_name;
            }
        }();

        budget.chargeUnits(1 + node->children.size() + formatted.size() / CancellationBudget::bytes_per_unit);

        if (formatted.size() > max_length)
        {
            String name = trimColumnIdentifier(node->result_name);
            if (node->type == ActionType::INPUT && name.size() <= max_length)
                formatted = std::move(name);
            else
                formatted = String("...");
        }

        cache.emplace(key, formatted);
        return formatted;
    }

    String formatColumnPretty(const String & column_name, const UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names)
    {
        if (auto it = pretty_names.find(column_name); it != pretty_names.end())
            return it->second.expression;
        return trimColumnIdentifier(column_name);
    }

    std::string_view getColumnAnnotation(const String & column_name, const ExplainFormatSettings & settings)
    {
        if (auto it = settings.pretty_names.find(column_name); it != settings.pretty_names.end())
            return it->second.annotation;
        return {};
    }

    static void addAggregatesPrettyNames(const Aggregator::Params & params, UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names)
    {
        for (const auto & agg : params.aggregates)
        {
            String pretty;
            if (agg.function)
                pretty += agg.function->getName();

            const Array & aggregate_parameters = agg.function ? agg.function->getParameters() : agg.parameters;
            bool first_param = true;
            for (const auto & param : aggregate_parameters)
            {
                pretty += first_param ? "(" : ", ";
                first_param = false;
                pretty += applyVisitor(FieldVisitorToString(), param);
            }
            if (!aggregate_parameters.empty())
                pretty += ')';

            pretty += '(';
            bool first = true;
            for (const auto & arg : agg.argument_names)
            {
                if (!first)
                    pretty += ", ";
                first = false;
                if (auto it = pretty_names.find(arg); it != pretty_names.end())
                    pretty += it->second.expression;
                else
                    pretty += trimColumnIdentifier(arg);
            }
            pretty += ')';
            pretty_names.try_emplace(agg.column_name, PrettyColumnName(std::move(pretty)));
        }
    }

    static void addWindowFunctionPrettyNames(const WindowDescription & window_description, UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names)
    {
        String spec = "(";

        if (!window_description.partition_by.empty())
        {
            spec += "PARTITION BY ";
            for (size_t i = 0; i < window_description.partition_by.size(); ++i)
            {
                if (i > 0)
                    spec += ", ";
                spec += formatColumnPretty(window_description.partition_by[i].column_name, pretty_names);
            }
        }

        if (!window_description.partition_by.empty() && !window_description.order_by.empty())
            spec += ' ';

        if (!window_description.order_by.empty())
        {
            spec += "ORDER BY ";
            for (size_t i = 0; i < window_description.order_by.size(); ++i)
            {
                if (i > 0)
                    spec += ", ";
                const auto & desc = window_description.order_by[i];
                spec += formatColumnPretty(desc.column_name, pretty_names);
                spec += desc.direction > 0 ? " ASC" : " DESC";
                if (desc.with_fill)
                    spec += " WITH FILL";
            }
        }

        if (!window_description.frame.is_default)
        {
            if (!window_description.partition_by.empty() || !window_description.order_by.empty())
                spec += ' ';
            spec += window_description.frame.toString();
        }

        spec += ')';

        for (const auto & func : window_description.window_functions)
        {
            String pretty = func.getFunctionName();

            pretty += '(';
            for (size_t i = 0; i < func.argument_names.size(); ++i)
            {
                if (i > 0)
                    pretty += ", ";
                pretty += formatColumnPretty(func.argument_names[i], pretty_names);
            }
            pretty += ") OVER ";
            pretty += spec;

            pretty_names[func.column_name] = PrettyColumnName(std::move(pretty));
        }
    }

    /// The fragments of a cut plan that are reached from a receive step while the names are built.
    struct FragmentWalk
    {
        const FragmentInputs & inputs;
        UnorderedSetWithMemoryTracking<const QueryPlan *> visited;
    };

    /// The root of the fragment that sends to `node`, if `node` is a receive step of a cut plan.
    static const QueryPlan::Node * findSendingFragmentRoot(const QueryPlan::Node * node, const FragmentInputs * fragment_inputs)
    {
        if (!fragment_inputs || !node->children.empty())
            return nullptr;
        auto it = fragment_inputs->find(node->step.get());
        return it == fragment_inputs->end() ? nullptr : it->second->getRootNode();
    }

    static String findSourceTableName(const QueryPlan::Node * node, const FragmentInputs * fragment_inputs)
    {
        while (node)
        {
            const auto & step_name = node->step->getName();
            if (step_name == "ReadFromMergeTree")
                return static_cast<const ReadFromMergeTree *>(node->step.get())->getStorageID().getFullNameNotQuoted();
            if (step_name == "ReadFromRemoteParallelReplicas")
                return static_cast<const ReadFromParallelRemoteReplicasStep *>(node->step.get())->getStorageID().getFullNameNotQuoted();
            if (step_name == "ReadFromStorage")
                return static_cast<const ReadFromStorageStep *>(node->step.get())->getStorage()->getStorageID().getFullNameNotQuoted();
            if (step_name == "ReadFromDictionary")
                return static_cast<const ReadFromDictionaryStep *>(node->step.get())->getStorage()->getStorageID().getFullNameNotQuoted();
            if (step_name == "ReadFromMemoryStorage")
                return static_cast<const ReadFromMemoryStorageStep *>(node->step.get())->getStorage()->getStorageID().getFullNameNotQuoted();
            if (step_name == "ReadFromTable")
                return static_cast<const ReadFromTableStep *>(node->step.get())->getTable();
            if (node->children.size() == 1)
                node = node->children[0];
            else if (const auto * sending_root = findSendingFragmentRoot(node, fragment_inputs))
                node = sending_root;
            else
                break;
        }
        return {};
    }

    using PerPlanColumnMaps = UnorderedMapWithMemoryTracking<const QueryPlan *, PrettyColumnNameMap>;

    static void buildPrettyNamesForOneNode(
        const QueryPlan::Node * node,
        PrettyColumnNameMap & pretty_names,
        PrettyRuntimeFilterNameMap & runtime_filter_names,
        PrettySetNameMap & subquery_set_names,
        CancellationBudget & budget,
        const FragmentWalk * fragment_walk)
    {
        const auto & step = node->step;
        const auto & step_name = step->getName();

        if (step_name == "Expression")
        {
            const auto & dag = static_cast<const ExpressionStep *>(step.get())->getExpression();
            PrettyNodeCache cache;
            for (const auto * output : dag.getOutputs())
                if (output->type != ActionsDAG::ActionType::INPUT)
                    pretty_names[output->result_name] = PrettyColumnName(formatNodePretty(output, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, MAX_PRETTY_EXPRESSION_LENGTH));
        }
        else if (step_name == "Filter")
        {
            const auto & dag = static_cast<const FilterStep *>(step.get())->getExpression();
            PrettyNodeCache cache;
            for (const auto * output : dag.getOutputs())
                if (output->type != ActionsDAG::ActionType::INPUT)
                    pretty_names[output->result_name] = PrettyColumnName(formatNodePretty(output, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, MAX_PRETTY_EXPRESSION_LENGTH));
        }
        else if (step_name == "Aggregating")
        {
            addAggregatesPrettyNames(static_cast<const AggregatingStep *>(step.get())->getParams(), pretty_names);
        }
        else if (step_name == "AggregatingProjection")
        {
            addAggregatesPrettyNames(static_cast<const AggregatingProjectionStep *>(step.get())->getParams(), pretty_names);
        }
        else if (step_name == "MergingAggregated")
        {
            addAggregatesPrettyNames(static_cast<const MergingAggregatedStep *>(step.get())->getParams(), pretty_names);
        }
        else if (step_name == "TotalsHaving")
        {
            const auto * having_step = static_cast<const TotalsHavingStep *>(step.get());
            if (const auto * dag = having_step->getActions())
            {
                PrettyNodeCache cache;
                for (const auto * output : dag->getOutputs())
                    if (output->type != ActionsDAG::ActionType::INPUT)
                        pretty_names[output->result_name] = PrettyColumnName(formatNodePretty(output, pretty_names, runtime_filter_names, subquery_set_names, cache, budget, MAX_PRETTY_EXPRESSION_LENGTH));
            }
        }
        else if (step_name == "Window")
        {
            const auto * window_step = static_cast<const WindowStep *>(step.get());
            addWindowFunctionPrettyNames(window_step->getWindowDescription(), pretty_names);
        }
        else if (step_name == "BuildRuntimeFilter")
        {
            const auto * rf_step = static_cast<const BuildRuntimeFilterStep *>(step.get());
            String pretty_name = fmt::format("RF{}", runtime_filter_names.size() + 1);

            const auto & filter_col = rf_step->getFilterColumnName();
            String build_column;
            if (auto it = pretty_names.find(filter_col); it != pretty_names.end())
                build_column = it->second.expression;
            else
                build_column = trimColumnIdentifier(filter_col);

            String build_table = findSourceTableName(node, fragment_walk ? &fragment_walk->inputs : nullptr);
            runtime_filter_names.try_emplace(rf_step->getFilterName(),
                RuntimeFilterInfo{std::move(pretty_name), std::move(build_column), std::move(build_table)});
        }

        if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(step.get()))
        {
            if (auto prewhere = source->getPrewhereInfo())
            {
                pretty_names[prewhere->prewhere_column_name] = formatFilterPretty(
                    prewhere->prewhere_actions,
                    prewhere->prewhere_column_name,
                    pretty_names,
                    runtime_filter_names,
                    subquery_set_names,
                    budget);
            }
            if (auto row_level = source->getRowLevelFilter())
            {
                pretty_names[row_level->column_name] = formatFilterPretty(
                    row_level->actions,
                    row_level->column_name,
                    pretty_names,
                    runtime_filter_names,
                    subquery_set_names,
                    budget);
            }

            if (step_name == "ReadFromMergeTree")
            {
                const auto * read_from_merge_tree_step = static_cast<const ReadFromMergeTree *>(step.get());
                if (auto deferred_row_level_filter = read_from_merge_tree_step->getDeferredRowLevelFilter())
                {
                    pretty_names[deferred_row_level_filter->column_name] = formatFilterPretty(
                        deferred_row_level_filter->actions,
                        deferred_row_level_filter->column_name,
                        pretty_names,
                        runtime_filter_names,
                        subquery_set_names,
                        budget);
                }
                if (auto deferred_prewhere = read_from_merge_tree_step->getDeferredPrewhereInfo())
                {
                    pretty_names[deferred_prewhere->prewhere_column_name] = formatFilterPretty(
                        deferred_prewhere->prewhere_actions,
                        deferred_prewhere->prewhere_column_name,
                        pretty_names,
                        runtime_filter_names,
                        subquery_set_names,
                        budget);
                }
            }
        }
    }

    /// Names children and child plans before the node itself, so every node sees its inputs as
    /// already-rendered names. Iterative, because plan depth is not bounded by the query text.
    static void buildPrettyNamesForNode(
        const QueryPlan::Node * root,
        PrettyColumnNameMap & root_columns,
        PrettyRuntimeFilterNameMap & runtime_filter_names,
        PrettySetNameMap & subquery_set_names,
        PerPlanColumnMaps & per_plan_columns,
        bool only_built_child_plans,
        CancellationBudget & budget,
        FragmentWalk * fragment_walk = nullptr)
    {
        struct Frame
        {
            const QueryPlan::Node * node;
            PrettyColumnNameMap * columns;
            size_t children_taken = 0;
            bool sending_fragment_taken = false;
            bool child_plans_taken = false;
        };

        VectorWithMemoryTracking<Frame> stack;
        stack.push_back({root, &root_columns});

        while (!stack.empty())
        {
            const auto * node = stack.back().node;
            auto * columns = stack.back().columns;

            /// One child per iteration, last to first, matching the order each name is first defined in.
            if (stack.back().children_taken < node->children.size())
            {
                const auto * child = node->children[node->children.size() - 1 - stack.back().children_taken];
                ++stack.back().children_taken;
                stack.push_back({child, columns});
                continue;
            }

            /// Continue into the fragment that sends to a receive step, so that the fragments are walked in the order of the
            /// plan before the cut, as plain `EXPLAIN` walks it, and in the same naming scope.
            if (!stack.back().sending_fragment_taken)
            {
                stack.back().sending_fragment_taken = true;
                if (fragment_walk)
                {
                    if (auto it = fragment_walk->inputs.find(node->step.get()); it != fragment_walk->inputs.end())
                    {
                        const auto * sending_plan = it->second;
                        if (fragment_walk->visited.insert(sending_plan).second && sending_plan->getRootNode())
                        {
                            stack.push_back({sending_plan->getRootNode(), columns});
                            continue;
                        }
                    }
                }
            }

            if (!stack.back().child_plans_taken)
            {
                stack.back().child_plans_taken = true;
                /// A child plan is a separate naming scope. Build its column names into their own map so
                /// the parent sees the child's output columns as leaves (trimmed identifiers) rather than
                /// the child's internal expressions; otherwise nested plans compound the rendering, e.g.
                /// `materialize(materialize(...))`. Runtime-filter and subquery-set names are global ids,
                /// so they stay shared across the whole tree.
                auto child_plans
                    = only_built_child_plans ? node->step->getBuiltChildPlans() : node->step->getChildPlans(/*for_explain=*/ true);
                /// Pushed back to front so they come off the stack front to back.
                for (auto it = child_plans.rbegin(); it != child_plans.rend(); ++it)
                    if (*it && (*it)->getRootNode())
                        stack.push_back({(*it)->getRootNode(), &per_plan_columns[*it]});
                continue;
            }

            stack.pop_back();
            buildPrettyNamesForOneNode(node, *columns, runtime_filter_names, subquery_set_names, budget, fragment_walk);
        }
    }

    static PrettyNamesPerPlan makePrettyNamesPerPlan(
        PerPlanColumnMaps per_plan_columns,
        const PrettyRuntimeFilterNameMap & runtime_filter_names,
        const PrettySetNameMap & subquery_set_names)
    {
        PrettyNamesPerPlan result;
        for (auto & [plan_ptr, columns] : per_plan_columns)
        {
            /// Subquery-set names are global; expose them in every plan's map so set references resolve.
            for (const auto & [hash, name] : subquery_set_names)
                columns[PreparedSets::toString(hash, {})] = PrettyColumnName(name);
            result.names.emplace(plan_ptr, PrettyNames{std::move(columns), runtime_filter_names});
        }
        return result;
    }

    PrettyNamesPerPlan buildPrettyNamesPerPlan(const QueryPlan & plan, bool only_built_child_plans)
    {
        /// Runtime-filter and subquery-set names are global ids; keep them shared across the whole tree
        /// so their numbering stays consistent regardless of plan boundaries. Only column names are scoped.
        PrettyRuntimeFilterNameMap runtime_filter_names;
        PrettySetNameMap subquery_set_names;
        PerPlanColumnMaps per_plan_columns;

        /// Reserve the top plan's slot first so it is keyed even if it has no expression columns.
        auto & top_columns = per_plan_columns[&plan];
        auto * root = plan.getRootNode();
        auto check = makeCancellationCheck("EXPLAIN");
        CancellationBudget budget(check);
        if (root)
            buildPrettyNamesForNode(root, top_columns, runtime_filter_names, subquery_set_names, per_plan_columns, only_built_child_plans, budget);

        return makePrettyNamesPerPlan(std::move(per_plan_columns), runtime_filter_names, subquery_set_names);
    }

    PrettyNamesPerPlan buildPrettyNamesForFragments(const VectorWithMemoryTracking<const QueryPlan *> & fragment_plans, const FragmentInputs & fragment_inputs)
    {
        PrettyRuntimeFilterNameMap runtime_filter_names;
        PrettySetNameMap subquery_set_names;
        PerPlanColumnMaps per_plan_columns;
        /// The fragments were one plan before the cut, so they share one column naming scope.
        PrettyColumnNameMap fragment_columns;

        FragmentWalk fragment_walk{.inputs = fragment_inputs, .visited = {}};
        auto check = makeCancellationCheck("EXPLAIN");
        CancellationBudget budget(check);
        for (const auto * plan : fragment_plans)
            if (fragment_walk.visited.insert(plan).second && plan->getRootNode())
                buildPrettyNamesForNode(
                    plan->getRootNode(), fragment_columns, runtime_filter_names, subquery_set_names, per_plan_columns,
                    /*only_built_child_plans=*/ false, budget, &fragment_walk);

        for (const auto * plan : fragment_plans)
            per_plan_columns[plan] = fragment_columns;

        return makePrettyNamesPerPlan(std::move(per_plan_columns), runtime_filter_names, subquery_set_names);
    }

}

}
