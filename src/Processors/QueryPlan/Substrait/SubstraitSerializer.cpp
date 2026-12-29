#include <Processors/QueryPlan/Substrait/SubstraitSerializer.h>

#if USE_SUBSTRAIT

#include <array>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Block.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/AggregateDescription.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinUtils.h>
#include <Parsers/StorageID.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/Substrait/SubstraitExpressions.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Storages/StorageFile.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <google/protobuf/util/json_util.h>
#include <substrait/plan.pb.h>
#include <substrait/version_vendored.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>

namespace DB
{

namespace Setting
{
extern const SettingsBool apply_mutations_on_fly;
extern const SettingsBool apply_patch_parts;
extern const SettingsBool engine_file_skip_empty_files;
extern const SettingsUInt64 max_expanded_ast_elements;
}

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
}

namespace
{

using Kind = SubstraitType::Kind;

SubstraitResult<SubstraitSchema> convertHeaderToSchema(const Block & header)
{
    SubstraitSchema schema;
    for (const auto & column : header)
    {
        auto type = convertTypeToSubstrait(column.type);
        if (!type)
            return blocked(fmt::format("column {}: {}", column.name, type.error().text));
        schema.append(column.name, std::move(*type));
    }
    return schema;
}

substrait::Expression makeI64Literal(Int64 value)
{
    substrait::Expression expression;
    expression.mutable_literal()->set_i64(value);
    return expression;
}

/// FetchRel (Substrait equivalent of LIMIT/OFFSET) over `input`. An unset count means ALL. A zero offset is omitted, Substrait defaults to 0.
substrait::Rel makeFetchRel(substrait::Rel && input, std::optional<Int64> count, Int64 offset)
{
    substrait::Rel rel;
    auto * fetch = rel.mutable_fetch();
    fetch->mutable_common()->mutable_direct();
    *fetch->mutable_input() = std::move(input);
    if (count)
        *fetch->mutable_count_expr() = makeI64Literal(*count);
    if (offset > 0)
        *fetch->mutable_offset_expr() = makeI64Literal(offset);
    return rel;
}

struct ResolvedAggregate
{
    std::string_view urn;
    String signature;
    SubstraitType output_type;
    substrait::AggregateFunction::AggregationInvocation invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL;
    FunctionOptions options;
};

/// Substrait function to emit and the result type its definition fixes.
/// Substrait defines each function together with its result type, nullable or not and the type we write must repeat that definition.
struct AggregateEmission
{
    std::string_view name;
    Kind return_type;
    bool return_nullable;
};

/// One argument list the aggregate accepts and what to emit for a call with it.
struct AggregateOverload
{
    SubstraitDeclaredArguments arg_types;
    std::string_view urn;

    /// Over empty input ClickHouse returns a default (sum of nothing is 0) where most Substrait functions return NULL.
    /// `keyed` is emitted where that cannot show with GROUP BY or a Nullable argument. `keyless` returns the default, as `sum0` does.
    AggregateEmission keyed;
    std::optional<AggregateEmission> keyless;

    FunctionOptions options;
};

/// One translatable aggregate, its overloads and the ALL or DISTINCT flag of the emitted call. DISTINCT drops duplicate values first.
struct MappedAggregate
{
    substrait::AggregateFunction::AggregationInvocation invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL;
    VectorWithMemoryTracking<AggregateOverload> overloads;
};

/// The aggregates we can translate, keyed by ClickHouse name. New aggregates go here. Only call via aggregateTable.
UnorderedMapWithMemoryTracking<std::string_view, MappedAggregate> buildAggregateTable()
{
    const FunctionOptions overflow_silent = {{"overflow", "SILENT"}};
    UnorderedMapWithMemoryTracking<std::string_view, MappedAggregate> table;

    /// An argument of any type.
    const auto any = std::nullopt;

    /// count of nothing is zero on both sides, so keyless count is the same function.
    /// count takes one argument of any type or none. With none its compound signature is "count:".
    const AggregateEmission count_emission{.name = "count", .return_type = Kind::I64, .return_nullable = false};
    const auto count_overload = [&](SubstraitDeclaredArguments arg_types)
    {
        return AggregateOverload{
            .arg_types = std::move(arg_types),
            .urn = SubstraitExtensionURN::aggregate_generic,
            .keyed = count_emission,
            .keyless = count_emission,
            .options = overflow_silent};
    };
    table["count"] = {
        .invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL, .overloads = {count_overload({any}), count_overload({})}};
    table["uniqExact"]
        = {.invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_DISTINCT, .overloads = {count_overload({any})}};

    MappedAggregate sum{.invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL, .overloads = {}};
    for (const auto t : SubstraitType::signed_integer_kinds)
        sum.overloads.push_back(
            {.arg_types = {t},
             .urn = SubstraitExtensionURN::arithmetic,
             .keyed = {.name = "sum", .return_type = Kind::I64, .return_nullable = true},
             .keyless = AggregateEmission{.name = "sum0", .return_type = Kind::I64, .return_nullable = false},
             .options = overflow_silent});
    for (const auto t : SubstraitType::float_kinds)
        sum.overloads.push_back(
            {.arg_types = {t},
             .urn = SubstraitExtensionURN::arithmetic,
             .keyed = {.name = "sum", .return_type = Kind::Fp64, .return_nullable = true},
             .keyless = AggregateEmission{.name = "sum0", .return_type = Kind::Fp64, .return_nullable = false},
             .options = overflow_silent});
    /// The unsigned extension declares no sum0.
    for (const auto t : SubstraitType::unsigned_integer_kinds)
        sum.overloads.push_back(
            {.arg_types = {t},
             .urn = SubstraitExtensionURN::unsigned_integers,
             .keyed = {.name = "sum", .return_type = Kind::U64, .return_nullable = true},
             .keyless = std::nullopt,
             .options = overflow_silent});
    table["sum"] = std::move(sum);

    for (std::string_view name : {"min", "max"})
    {
        MappedAggregate entry{.invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL, .overloads = {}};
        for (const auto t : {Kind::I8, Kind::I16, Kind::I32, Kind::I64, Kind::Fp32, Kind::Fp64})
            entry.overloads.push_back(
                {.arg_types = {t},
                 .urn = SubstraitExtensionURN::arithmetic,
                 .keyed = {.name = name, .return_type = t, .return_nullable = true},
                 .keyless = std::nullopt,
                 .options = {}});
        for (const auto t : SubstraitType::unsigned_integer_kinds)
            entry.overloads.push_back(
                {.arg_types = {t},
                 .urn = SubstraitExtensionURN::unsigned_integers,
                 .keyed = {.name = name, .return_type = t, .return_nullable = true},
                 .keyless = std::nullopt,
                 .options = {}});
        table[name] = std::move(entry);
    }

    table["avg"]
        = {.invocation = substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL,
           .overloads
           = {{.arg_types = {Kind::Fp64},
               .urn = SubstraitExtensionURN::arithmetic,
               .keyed = {.name = "avg", .return_type = Kind::Fp64, .return_nullable = true},
               .keyless = std::nullopt,
               .options = overflow_silent}}};

    return table;
}

const UnorderedMapWithMemoryTracking<std::string_view, MappedAggregate> & aggregateTable()
{
    static const auto table = buildAggregateTable();
    return table;
}

SubstraitResult<ResolvedAggregate> mapAggregateFunction(
    const AggregateDescription & description, const VectorWithMemoryTracking<SubstraitType> & argument_types, bool has_grouping_keys)
{
    const String & name = description.function->getName();

    if (!description.parameters.empty())
        return blocked(fmt::format("parametric aggregate function {} is not mapped to Substrait", name));

    const auto & table = aggregateTable();
    const auto it = table.find(name);
    if (it == table.end())
        return blocked(fmt::format("aggregate function {} is not mapped to Substrait", name));
    const MappedAggregate & mapping = it->second;

    /// ClickHouse counts 0 and -0 as two distinct values.
    const bool is_distinct = mapping.invocation == substrait::AggregateFunction::AGGREGATION_INVOCATION_DISTINCT;
    if (is_distinct && std::ranges::any_of(argument_types, &SubstraitType::containsFloat))
        return blocked(fmt::format("aggregate function {} does not count distinct floats the same in every engine", name));

    const auto matches
        = [&](const AggregateOverload & overload) { return std::ranges::equal(overload.arg_types, argument_types, substraitArgumentFits); };
    const auto overload_it = std::ranges::find_if(mapping.overloads, matches);
    if (overload_it == mapping.overloads.end())
    {
        const auto arg_names = argument_types | std::views::transform([](const auto & type) { return type.signatureName(); });
        return blocked(fmt::format("aggregate function {} has no Substrait overload for {}", name, fmt::join(arg_names, ", ")));
    }
    const AggregateOverload & overload = *overload_it;

    /// A ClickHouse aggregate returns NULL over empty input when its result type is Nullable.
    const bool empty_input_agrees = has_grouping_keys || description.function->getResultType()->isNullable();
    if (!empty_input_agrees && !overload.keyless)
        return blocked(
            fmt::format(
                "aggregate function {} returns a default value over empty input in ClickHouse "
                "but NULL in Substrait, so it is not supported without grouping keys",
                name));
    const AggregateEmission & emission = empty_input_agrees ? overload.keyed : *overload.keyless;

    return ResolvedAggregate{
        .urn = overload.urn,
        .signature = substraitFunctionSignature(emission.name, overload.arg_types),
        .output_type = SubstraitType(emission.return_type, emission.return_nullable),
        .invocation = mapping.invocation,
        .options = overload.options,
    };
}

/// ClickHouse join keys match NaN with NaN and tell -0 from 0. Substrait `equal` does neither.
bool hasFloatKey(const ActionsDAG::Node & node)
{
    const bool is_equality = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "equals";
    if (is_equality && std::ranges::any_of(node.children, JoinCommon::keyMatchesValuesEqualsRejects, &ActionsDAG::Node::result_type))
        return true;
    return std::ranges::any_of(node.children, [](const auto * child) { return hasFloatKey(*child); });
}

VectorWithMemoryTracking<const ActionsDAG::Node *> nodesOf(const VectorWithMemoryTracking<JoinActionRef> & conjuncts)
{
    return std::ranges::to<VectorWithMemoryTracking<const ActionsDAG::Node *>>(conjuncts | std::views::transform(&JoinActionRef::getNode));
}

/// True when rows leave the step in an order a sort below established.
/// A sorting step starts it, the steps that destroy row order end it and every other step is assumed to keep it.
bool sortReachesOutput(const IQueryPlanStep & step, bool any_child_sorted)
{
    if (typeid_cast<const SortingStep *>(&step))
        return true;
    if (typeid_cast<const AggregatingStep *>(&step) || typeid_cast<const JoinStepLogical *>(&step) || typeid_cast<const UnionStep *>(&step))
        return false;
    return any_child_sorted;
}

/// The header is ClickHouse's list of the step's output columns, the schema is the list we wrote for Substrait. They must agree.
void checkSchemaMirrorsHeader(const SubstraitSchema & schema, const IQueryPlanStep & step)
{
    const auto & header = *step.getOutputHeader();
    if (!std::ranges::equal(schema, header, {}, &SubstraitColumn::name, &ColumnWithTypeAndName::name))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Step {} converted to Substrait with columns {}, but its header has {}",
            step.getName(),
            fmt::join(schema | std::views::transform(&SubstraitColumn::name), ", "),
            header.dumpNames());

    for (size_t i = 0; i < schema.size(); ++i)
        if (isNullableOrLowCardinalityNullable(header.getByPosition(i).type) && !schema[i].type.isNullable())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Step {} converted to Substrait with a required column {}, but it is Nullable in ClickHouse",
                step.getName(),
                schema[i].name);
}

/// Converts a QueryPlan subtree to a Substrait plan, bottom-up. A step is attempted only after all its children converted.
/// A converter returns a blocking reason instead of throwing. "No Substrait representation" is an expected answer, not an error.
class SubstraitPlanSerializer
{
public:
    SubstraitPlanSerializer(size_t max_expression_nodes, bool backend_runs_plan_)
        : expression_nodes_left(max_expression_nodes)
        , backend_runs_plan(backend_runs_plan_)
    {
    }

    /// The plan of the subtree under `root`, or the lowest blocking step of each branch.
    std::expected<substrait::Plan, SubstraitBlockingSteps> convert(const QueryPlan::Node & root);

private:
    SubstraitResult<ConvertedRelation>
    convertStep(const QueryPlan::Node & node, VectorWithMemoryTracking<ConvertedRelation> children, bool any_child_sorted);
    SubstraitResult<ConvertedRelation> convertRead(const SourceStepWithFilter & read);
    SubstraitResult<ConvertedRelation> convertReadFromMergeTree(const ReadFromMergeTree & read);
    SubstraitResult<ConvertedRelation> convertReadFromFile(const ReadFromFile & read);
    SubstraitResult<ConvertedRelation> convertExpression(const ExpressionStep & expression, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertFilter(const FilterStep & filter, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertAggregation(const AggregatingStep & aggregating, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertSorting(const SortingStep & sorting, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertLimit(const LimitStep & limit, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertOffset(const OffsetStep & offset, ConvertedRelation child);
    SubstraitResult<ConvertedRelation> convertUnion(VectorWithMemoryTracking<ConvertedRelation> children);
    SubstraitResult<ConvertedRelation> convertDistinct(const DistinctStep & distinct, ConvertedRelation child, bool input_is_sorted);
    SubstraitResult<ConvertedRelation> convertJoin(const JoinStepLogical & join, ConvertedRelation left, ConvertedRelation right);

    /// A backend does not check the limits of ClickHouse, so every limit is blocking in a plan that a backend runs.
    /// In a plan that is only shown, only an overflow mode that cuts the result is, because no Substrait relation cuts at the same place.
    [[nodiscard]] bool hasUnsupportedLimits(const SizeLimits & limits) const
    {
        return limits.hasLimits() && (backend_runs_plan || limits.overflow_mode != OverflowMode::THROW);
    }

    SubstraitPlanExtensions extensions;
    size_t expression_nodes_left;
    const bool backend_runs_plan;
};

std::expected<substrait::Plan, SubstraitBlockingSteps> SubstraitPlanSerializer::convert(const QueryPlan::Node & root)
{
    /// A step and its children converted so far.
    struct Frame
    {
        const QueryPlan::Node * node;
        size_t next_child = 0;
        VectorWithMemoryTracking<ConvertedRelation> children = {};
        bool any_child_sorted = false; /// Some ClickHouse steps preserve input order while the Substrait equivalents may not.
    };

    std::optional<ConvertedRelation> root_relation;
    SubstraitBlockingSteps blocking_steps;

    VectorWithMemoryTracking<Frame> stack;
    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        if (auto & top = stack.back(); top.next_child < top.node->children.size())
        {
            const auto * child = top.node->children[top.next_child++];
            stack.push_back({.node = child});
            continue;
        }

        auto frame = std::move(stack.back());
        stack.pop_back();
        const auto & node = *frame.node;

        /// A step above a blocked one is not attempted.
        if (frame.children.size() != node.children.size())
            continue;

        auto relation = convertStep(node, std::move(frame.children), frame.any_child_sorted);
        if (!relation)
        {
            blocking_steps.push_back({.node = &node, .reason = std::move(relation.error())});
            continue;
        }

        checkSchemaMirrorsHeader(relation->schema, *node.step);

        if (stack.empty())
        {
            root_relation = std::move(*relation);
            break;
        }
        auto & parent = stack.back();
        const auto & parent_step = *parent.node->step;
        const auto & input_header = *parent_step.getInputHeaders().at(parent.next_child - 1);
        if (!std::ranges::equal(relation->schema, input_header, {}, &SubstraitColumn::name, &ColumnWithTypeAndName::name))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Step {} returns columns {}, but step {} above it reads {}",
                node.step->getName(),
                fmt::join(relation->schema | std::views::transform(&SubstraitColumn::name), ", "),
                parent_step.getName(),
                input_header.dumpNames());
        parent.children.push_back(std::move(*relation));
        parent.any_child_sorted |= sortReachesOutput(*node.step, frame.any_child_sorted);
    }

    if (!root_relation)
        return std::unexpected(std::move(blocking_steps));
    auto & [rel, schema] = *root_relation;

    substrait::Plan plan;
    auto * version = plan.mutable_version();

    version->set_major_number(SUBSTRAIT_VERSION_MAJOR);
    version->set_minor_number(SUBSTRAIT_VERSION_MINOR);
    version->set_patch_number(SUBSTRAIT_VERSION_PATCH);
    version->set_producer("ClickHouse");

    auto * root_rel = plan.add_relations()->mutable_root();
    root_rel->mutable_input()->Swap(&rel);
    for (const auto & column : schema)
        root_rel->add_names(column.name);

    extensions.declareIn(plan);

    return plan;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertStep(
    const QueryPlan::Node & node, VectorWithMemoryTracking<ConvertedRelation> children, bool any_child_sorted)
{
    const IQueryPlanStep * step = node.step.get();

    if (const auto * read = typeid_cast<const ReadFromMergeTree *>(step))
        return convertReadFromMergeTree(*read);
    if (const auto * read = typeid_cast<const ReadFromFile *>(step))
        return convertReadFromFile(*read);

    if (const auto * filter = typeid_cast<const FilterStep *>(step))
        return convertFilter(*filter, std::move(children.at(0)));

    if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
        return convertExpression(*expression, std::move(children.at(0)));

    if (const auto * aggregating = typeid_cast<const AggregatingStep *>(step))
        return convertAggregation(*aggregating, std::move(children.at(0)));

    if (const auto * sorting = typeid_cast<const SortingStep *>(step))
        return convertSorting(*sorting, std::move(children.at(0)));

    if (const auto * limit = typeid_cast<const LimitStep *>(step))
        return convertLimit(*limit, std::move(children.at(0)));

    if (const auto * offset = typeid_cast<const OffsetStep *>(step))
        return convertOffset(*offset, std::move(children.at(0)));

    if (typeid_cast<const UnionStep *>(step))
        return convertUnion(std::move(children));

    if (const auto * distinct = typeid_cast<const DistinctStep *>(step))
        return convertDistinct(*distinct, std::move(children.at(0)), any_child_sorted);

    if (const auto * join = typeid_cast<const JoinStepLogical *>(step))
        return convertJoin(*join, std::move(children.at(0)), std::move(children.at(1)));

    return blocked("the step has no Substrait representation");
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertRead(const SourceStepWithFilter & read)
{
    ConvertedRelation out;

    if (read.getPrewhereInfo())
        return blocked("PREWHERE is not supported yet");
    if (read.getRowLevelFilter())
        return blocked("row-level filters are not supported");

    if (const auto & storage_limits = read.getQueryInfo().storage_limits)
    {
        for (const auto & limits : *storage_limits)
        {
            const auto & local_limits = limits.local_limits;
            if (hasUnsupportedLimits(local_limits.size_limits))
                return blocked("max_rows_to_read or max_bytes_to_read with read_overflow_mode = 'break' is not supported");
            if (hasUnsupportedLimits(limits.leaf_limits))
                return blocked("max_rows_to_read_leaf or max_bytes_to_read_leaf with read_overflow_mode_leaf = 'break' is not supported");
            if (local_limits.speed_limits.max_execution_time != 0 && local_limits.timeout_overflow_mode != OverflowMode::THROW)
                return blocked("max_execution_time with timeout_overflow_mode = 'break' is not supported");
        }
    }

    const auto & header = *read.getOutputHeader();
    const auto & table_columns = read.getStorageSnapshot()->metadata->getColumns();
    for (const auto & column : header)
        if (!table_columns.hasPhysical(column.name))
            return blocked(fmt::format("column {} is not a physical column of the table", column.name));

    auto schema = convertHeaderToSchema(header);
    if (!schema)
        return std::unexpected(std::move(schema.error()));
    out.schema = std::move(*schema);

    auto * read_rel = out.rel.mutable_read();
    read_rel->mutable_common()->mutable_direct();

    auto * base_schema = read_rel->mutable_base_schema();
    auto * struct_type = base_schema->mutable_struct_();
    struct_type->set_nullability(substrait::Type_Nullability_NULLABILITY_REQUIRED);
    for (const auto & column : out.schema)
    {
        base_schema->add_names(column.name);
        *struct_type->add_types() = column.type.toProto(extensions);
    }

    return out;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertReadFromMergeTree(const ReadFromMergeTree & read)
{
    if (&read.getStorageSnapshot()->storage != &read.getMergeTreeData())
        return blocked("reading from a projection is not supported");
    if (read.isQueryWithFinal())
        return blocked("FINAL is not supported");
    if (read.getQueryInfo().isStream())
        return blocked("STREAM is not supported");
    if (read.isQueryWithSampling())
        return blocked("SAMPLE is not supported");
    if (!read.getReaderSettings().apply_deleted_mask)
        return blocked("apply_deleted_mask = 0 is not supported");
    const auto & settings = read.getContext()->getSettingsRef();
    if (settings[Setting::apply_mutations_on_fly])
        return blocked("apply_mutations_on_fly is not supported");
    if (!settings[Setting::apply_patch_parts])
        return blocked("apply_patch_parts = 0 is not supported");
    if (read.getDeferredPrewhereInfo())
        return blocked("PREWHERE is not supported yet");
    if (read.getDeferredRowLevelFilter())
        return blocked("row-level filters are not supported");

    auto out = convertRead(read);
    if (!out)
        return out;

    const auto storage_id = read.getStorageID();
    auto * named_table = out->rel.mutable_read()->mutable_named_table();
    named_table->add_names(storage_id.database_name);
    named_table->add_names(storage_id.table_name);
    return out;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertReadFromFile(const ReadFromFile & read)
{
    const auto & format = typeid_cast<const StorageFile &>(read.getStorageSnapshot()->storage).getFormatName();
    if (!equalsCaseInsensitive(format, "Parquet"))
        return blocked(fmt::format("reading a {} file is not supported, only Parquet", format));

    const auto path = read.getSinglePlainFilePath();
    if (!path)
        return blocked("only a read of one plain file is supported, not of several files, an archive or a compressed file");

    if (read.getContext()->getSettingsRef()[Setting::engine_file_skip_empty_files])
        return blocked("engine_file_skip_empty_files is not supported");

    auto out = convertRead(read);
    if (!out)
        return out;

    /// ClickHouse casts what the file stores to the table types, another engine does not. So the two must already match.
    const auto file_columns = read.getColumnsReadFromFile();
    for (const auto & column : *read.getOutputHeader())
    {
        const auto stored = file_columns.tryGetPhysical(column.name);
        if (!stored)
            return blocked(fmt::format("column {} does not come from the file", column.name));
        if (!recursiveRemoveLowCardinality(stored->type)->equals(*recursiveRemoveLowCardinality(column.type)))
            return blocked(
                fmt::format(
                    "the file stores column {} as {}, the read returns {}", column.name, stored->type->getName(), column.type->getName()));
    }

    String escaped_path;
    Poco::URI::encode(*path, "?#", escaped_path);

    auto * file = out->rel.mutable_read()->mutable_local_files()->add_items();
    file->set_uri_file("file://" + escaped_path);
    file->mutable_parquet();
    return out;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertExpression(const ExpressionStep & expression, ConvertedRelation child)
{
    const auto & dag = expression.getExpression();
    if (dag.hasArrayJoin())
        return blocked("ARRAY JOIN has no Substrait representation");

    /// The step returns the DAG outputs and then the input columns that no input reads.
    SubstraitExpressionConverter converter(child.schema, extensions, expression_nodes_left);
    const auto passing_by = converter.bindInputs(dag.getInputs(), *expression.getInputHeaders().front());
    return converter.convertProjection(dag.getOutputs(), passing_by, std::move(child.rel));
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertFilter(const FilterStep & filter, ConvertedRelation child)
{
    const auto & dag = filter.getExpression();
    if (dag.hasArrayJoin())
        return blocked("ARRAY JOIN has no Substrait representation");

    SubstraitExpressionConverter converter(child.schema, extensions, expression_nodes_left);
    const auto passing_by = converter.bindInputs(dag.getInputs(), *filter.getInputHeaders().front());

    const auto * condition_node = dag.tryFindInOutputs(filter.getFilterColumnName());
    if (!condition_node)
        return blocked(fmt::format("filter column {} is not among the expression outputs", filter.getFilterColumnName()));

    auto condition = converter.convertConjunction({condition_node});
    if (!condition)
        return std::unexpected(std::move(condition.error()));

    /// The child nests into a FilterRel and the projection wraps the result.
    substrait::Rel filter_rel;
    auto * filter_body = filter_rel.mutable_filter();
    filter_body->mutable_common()->mutable_direct();
    *filter_body->mutable_condition() = std::move(*condition);
    filter_body->mutable_input()->Swap(&child.rel);

    auto outputs = dag.getOutputs();
    if (filter.removesFilterColumn())
        outputs.erase(std::ranges::find(outputs, condition_node));
    return converter.convertProjection(outputs, passing_by, std::move(filter_rel));
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertAggregation(const AggregatingStep & aggregating, ConvertedRelation child)
{
    ConvertedRelation out;

    const auto & params = aggregating.getParams();
    const auto & input_header = *aggregating.getInputHeaders().front();

    if (!aggregating.isFinal())
        return blocked("partial aggregation states have no Substrait representation");
    if (aggregating.isGroupingSets())
        return blocked("GROUPING SETS are not supported yet");
    if (params.overflow_row)
        return blocked("aggregation with overflow row is not supported");
    if (params.top_k.has_value())
        return blocked("top-K aggregation is not supported");
    if (params.only_merge)
        return blocked("merging pre-aggregated states is not supported");
    if (params.keys.empty() && params.empty_result_for_aggregation_by_empty_set)
        return blocked("aggregation without keys that returns no rows over empty input is not supported");
    if (hasUnsupportedLimits({params.max_rows_to_group_by, 0, params.group_by_overflow_mode}))
        return blocked("max_rows_to_group_by with group_by_overflow_mode = 'any' or 'break' is not supported");

    substrait::Rel aggregate_rel;
    auto * aggregate = aggregate_rel.mutable_aggregate();

    auto * grouping = aggregate->add_groupings();
    for (size_t i = 0; i < params.keys.size(); ++i)
    {
        const auto position = input_header.findPositionByName(params.keys[i]);
        if (!position)
            return blocked(fmt::format("grouping key {} is not present in the child schema", params.keys[i]));
        *aggregate->add_grouping_expressions() = makeColumnReference(*position);
        grouping->add_expression_references(static_cast<UInt32>(i));
        out.schema.append(params.keys[i], child.schema[*position].type);
    }

    for (const auto & description : params.aggregates)
    {
        VectorWithMemoryTracking<size_t> argument_positions;
        VectorWithMemoryTracking<SubstraitType> argument_types;
        for (const auto & argument : description.argument_names)
        {
            const auto position = input_header.findPositionByName(argument);
            if (!position)
                return blocked(fmt::format("aggregate argument {} is not present in the child schema", argument));
            argument_positions.push_back(*position);
            argument_types.push_back(child.schema[*position].type);
        }

        auto mapping = mapAggregateFunction(description, argument_types, !params.keys.empty());
        if (!mapping)
        {
            mapping.error().expression = description.column_name;
            return std::unexpected(std::move(mapping.error()));
        }

        auto * measure = aggregate->add_measures()->mutable_measure();
        measure->set_function_reference(extensions.internFunction(mapping->urn, mapping->signature));
        for (const auto position : argument_positions)
            *measure->add_arguments()->mutable_value() = makeColumnReference(position);
        addFunctionOptions(mapping->options, *measure);
        measure->set_phase(substrait::AGGREGATION_PHASE_INITIAL_TO_RESULT);
        measure->set_invocation(mapping->invocation);
        *measure->mutable_output_type() = mapping->output_type.toProto(extensions);
        out.schema.append(description.column_name, std::move(mapping->output_type));
    }

    aggregate->mutable_common()->mutable_direct();
    aggregate->mutable_input()->Swap(&child.rel);
    out.rel = std::move(aggregate_rel);
    return out;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertSorting(const SortingStep & sorting, ConvertedRelation child)
{
    /// Full, FinishSorting and MergingSorted produce the same fully sorted output and differ only in algorithm.
    /// PartitionedFinishSorting sorts each partition separately and never merges.
    /// SortRel describes the result, not the algorithm, so first three serialize, while the latter does not.
    if (sorting.getType() == SortingStep::Type::PartitionedFinishSorting)
        return blocked("partitioned sorting produces separately sorted partitions, not one sorted stream");
    if (hasUnsupportedLimits(sorting.getSettings().size_limits))
        return blocked("max_rows_to_sort or max_bytes_to_sort with sort_overflow_mode = 'break' is not supported");
    if (!std::in_range<Int64>(sorting.getLimit()))
        return blocked("LIMIT or OFFSET does not fit a Substrait i64");

    substrait::Rel sort_rel;
    auto * sort = sort_rel.mutable_sort();
    sort->mutable_common()->mutable_direct();

    const auto & input_header = *sorting.getInputHeaders().front();
    for (const auto & column : sorting.getSortDescription())
    {
        if (column.collator)
            return blocked("sorting with a collation is not supported");
        if (column.with_fill)
            return blocked("WITH FILL is not supported");

        const auto position = input_header.findPositionByName(column.column_name);
        if (!position)
            return blocked(fmt::format("sort column {} is not present in the child schema", column.column_name));

        const auto & key_type = child.schema[*position].type;
        if (!key_type.hasPortableOrder())
            return blocked(fmt::format("the order of sort column {} is not the same in every engine", column.column_name));

        const bool nulls_last = column.nulls_direction == column.direction;

        /// Substrait leaves NaN placement to the consumer. A leading `is_nan` key puts it between the values and NULL, as in ClickHouse.
        if (key_type.isFloat())
        {
            auto * nan_field = sort->add_sorts();
            *nan_field->mutable_expr() = makeIsNan(*position, key_type, extensions);
            nan_field->set_direction(
                nulls_last ? substrait::SortField_SortDirection_SORT_DIRECTION_ASC_NULLS_LAST
                           : substrait::SortField_SortDirection_SORT_DIRECTION_DESC_NULLS_FIRST);
        }

        auto * field = sort->add_sorts();
        *field->mutable_expr() = makeColumnReference(*position);
        if (column.direction == 1)
            field->set_direction(
                nulls_last ? substrait::SortField_SortDirection_SORT_DIRECTION_ASC_NULLS_LAST
                           : substrait::SortField_SortDirection_SORT_DIRECTION_ASC_NULLS_FIRST);
        else
            field->set_direction(
                nulls_last ? substrait::SortField_SortDirection_SORT_DIRECTION_DESC_NULLS_LAST
                           : substrait::SortField_SortDirection_SORT_DIRECTION_DESC_NULLS_FIRST);
    }

    sort->mutable_input()->Swap(&child.rel);

    /// A sort with a limit produces at most `limit` rows, which SortRel cannot express. An explicit FetchRel on top represents this.
    if (sorting.getLimit() > 0)
        child.rel = makeFetchRel(std::move(sort_rel), static_cast<Int64>(sorting.getLimit()), 0);
    else
        child.rel = std::move(sort_rel);
    return child;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertLimit(const LimitStep & limit, ConvertedRelation child)
{
    if (limit.withTies())
        return blocked("LIMIT WITH TIES is not supported");
    if (!std::in_range<Int64>(limit.getLimit()) || !std::in_range<Int64>(limit.getOffset()))
        return blocked("LIMIT or OFFSET does not fit a Substrait i64");

    child.rel = makeFetchRel(std::move(child.rel), static_cast<Int64>(limit.getLimit()), static_cast<Int64>(limit.getOffset()));
    return child;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertOffset(const OffsetStep & offset, ConvertedRelation child)
{
    if (!std::in_range<Int64>(offset.getOffset()))
        return blocked("LIMIT or OFFSET does not fit a Substrait i64");

    child.rel = makeFetchRel(std::move(child.rel), {}, static_cast<Int64>(offset.getOffset()));
    return child;
}

SubstraitResult<ConvertedRelation> SubstraitPlanSerializer::convertUnion(VectorWithMemoryTracking<ConvertedRelation> children)
{
    ConvertedRelation out;

    const auto & first_schema = children.at(0).schema;
    for (size_t i = 1; i < children.size(); ++i)
    {
        const auto & schema = children[i].schema;
        if (schema.size() != first_schema.size())
            return blocked("UNION inputs have different widths");
        for (size_t j = 0; j < schema.size(); ++j)
            if (schema[j].type != first_schema[j].type)
                return blocked(fmt::format("UNION input types differ in column {}", first_schema[j].name));
    }

    auto * set = out.rel.mutable_set();
    set->mutable_common()->mutable_direct();
    set->set_op(substrait::SetRel_SetOp_SET_OP_UNION_ALL);
    for (auto & child : children)
        set->add_inputs()->Swap(&child.rel);

    out.schema = std::move(children.at(0).schema);
    return out;
}

SubstraitResult<ConvertedRelation>
SubstraitPlanSerializer::convertDistinct(const DistinctStep & distinct, ConvertedRelation child, bool input_is_sorted)
{
    ConvertedRelation out;

    if (hasUnsupportedLimits(distinct.getSettings().set_size_limits))
        return blocked("max_rows_in_distinct or max_bytes_in_distinct with distinct_overflow_mode = 'break' is not supported");

    /// TODO: ClickHouse DISTINCT preserves the input order but Substrait AggregateRel does not.
    if (input_is_sorted)
        return blocked("DISTINCT over sorted input preserves the order in ClickHouse, which AggregateRel cannot express");

    /// DISTINCT over a subset of columns keeps arbitrary values of the others, which has no Substrait equivalent.
    /// TODO: come up with semantically honest translation.
    VectorWithMemoryTracking<bool> is_covered(child.schema.size(), false);
    const auto & input_header = *distinct.getInputHeaders().front();
    for (const auto & name : distinct.getColumnNames())
        if (const auto position = input_header.findPositionByName(name))
            is_covered[*position] = true;
    for (size_t i = 0; i < child.schema.size(); ++i)
        if (!is_covered[i])
            return blocked(fmt::format("DISTINCT does not cover column {}", child.schema[i].name));

    /// ClickHouse may split DISTINCT in two, a preliminary step deduplicating each stream and a final one above it finishing the job.
    /// Our AggregateRel fully deduplicates even as the preliminary step. Harmless as the final step then just finds nothing left to remove.
    auto * aggregate = out.rel.mutable_aggregate();
    aggregate->mutable_common()->mutable_direct();
    auto * grouping = aggregate->add_groupings();
    for (size_t i = 0; i < child.schema.size(); ++i)
    {
        *aggregate->add_grouping_expressions() = makeColumnReference(i);
        grouping->add_expression_references(static_cast<UInt32>(i));
    }
    aggregate->mutable_input()->Swap(&child.rel);

    out.schema = std::move(child.schema);
    return out;
}

SubstraitResult<ConvertedRelation>
SubstraitPlanSerializer::convertJoin(const JoinStepLogical & join, ConvertedRelation left, ConvertedRelation right)
{
    const auto & join_operator = join.getJoinOperator();

    if (join_operator.locality == JoinLocality::Global)
        return blocked("GLOBAL JOIN is not supported");
    if (!join_operator.shared_runtime_filter_descriptors.empty())
        return blocked("joins with runtime filters are not supported");
    const auto & join_settings = join.getSettings();
    if (hasUnsupportedLimits({join_settings.max_rows_in_join, join_settings.max_bytes_in_join, join_settings.join_overflow_mode}))
        return blocked("max_rows_in_join or max_bytes_in_join with join_overflow_mode = 'break' is not supported");
    if (hasUnsupportedLimits(join.getSortingSettings().size_limits))
        return blocked("max_rows_to_sort or max_bytes_to_sort with sort_overflow_mode = 'break' is not supported");

    /// JoinRel direct output is all left fields then all right fields.
    SubstraitSchema combined = left.schema;
    combined.appendAll(right.schema);

    /// The schema the output projection resolves against. The SEMI and ANTI cases below narrow it to the kept side.
    const SubstraitSchema * post_join_schema = &combined;

    std::optional<substrait::JoinRel_JoinType> join_type;
    switch (join_operator.strictness)
    {
        case JoinStrictness::All:
        case JoinStrictness::Unspecified:
            if (join_operator.kind == JoinKind::Inner)
                join_type = substrait::JoinRel_JoinType_JOIN_TYPE_INNER;
            else if (join_operator.kind == JoinKind::Cross || join_operator.kind == JoinKind::Comma)
                join_type = std::nullopt; /// No JoinRel type (cross join) built below in the branch without a join type.
            else
                /// The remaining kinds are the outer joins. For a non-matched row ClickHouse fills the other side with type defaults.
                /// Unless join_use_nulls is set, Substrait always fills it with NULL.
                /// TODO: come up with semantically honest translation.
                return blocked(fmt::format("{} JOIN is not supported yet", toString(join_operator.kind)));
            break;
        case JoinStrictness::Semi:
        case JoinStrictness::Anti: {
            const bool semi = join_operator.strictness == JoinStrictness::Semi;
            if (join_operator.kind == JoinKind::Left)
            {
                join_type = semi ? substrait::JoinRel_JoinType_JOIN_TYPE_LEFT_SEMI : substrait::JoinRel_JoinType_JOIN_TYPE_LEFT_ANTI;
                post_join_schema = &left.schema;
            }
            else if (join_operator.kind == JoinKind::Right)
            {
                join_type = semi ? substrait::JoinRel_JoinType_JOIN_TYPE_RIGHT_SEMI : substrait::JoinRel_JoinType_JOIN_TYPE_RIGHT_ANTI;
                post_join_schema = &right.schema;
            }
            else
                return blocked(
                    fmt::format("{} {} JOIN is not supported", toString(join_operator.strictness), toString(join_operator.kind)));
            break;
        }
        default:
            /// ANY picks one matching row (Substrait SINGLE errors on duplicates instead) and ASOF picks the closest row. Neither maps exactly.
            return blocked(fmt::format("{} JOIN is not supported", toString(join_operator.strictness)));
    }

    const auto & dag = join.getActionsDAG();
    if (dag.hasArrayJoin())
        return blocked("ARRAY JOIN has no Substrait representation");

    std::array<ActionsDAG::NodeRawConstPtrs, 2> side_inputs;
    for (const auto & input : join.getInputActions())
    {
        if (!input.fromLeft() && !input.fromRight())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join input {} belongs to no side", input.getNode()->result_name);
        side_inputs[input.fromLeft() ? 0 : 1].push_back(input.getNode());
    }

    SubstraitExpressionConverter converter(combined, extensions, expression_nodes_left);
    converter.bindInputs(side_inputs[0], *join.getInputHeaders().at(0));
    converter.bindInputs(side_inputs[1], *join.getInputHeaders().at(1), left.schema.size());

    substrait::Rel join_rel;
    if (!join_type)
    {
        if (!join_operator.expression.empty() || !join_operator.residual_filter.empty())
            return blocked("CROSS JOIN with a condition is not supported");
        auto * cross = join_rel.mutable_cross();
        cross->mutable_common()->mutable_direct();
        cross->mutable_left()->Swap(&left.rel);
        cross->mutable_right()->Swap(&right.rel);
    }
    else
    {
        if (join_operator.expression.empty())
            return blocked("JOIN without a condition is not supported");
        if (std::ranges::any_of(join_operator.expression, [](const auto & conjunct) { return hasFloatKey(*conjunct.getNode()); }))
            return blocked("JOIN on a floating-point key is not supported");
        auto * join_body = join_rel.mutable_join();
        join_body->mutable_common()->mutable_direct();
        join_body->set_type(*join_type);
        auto condition = converter.convertConjunction(nodesOf(join_operator.expression));
        if (!condition)
            return std::unexpected(std::move(condition.error()));
        *join_body->mutable_expression() = std::move(*condition);
        if (!join_operator.residual_filter.empty())
        {
            if (post_join_schema != &combined)
                return blocked(fmt::format("{} JOIN with a post-join filter is not supported", toString(join_operator.strictness)));
            auto residual = converter.convertConjunction(nodesOf(join_operator.residual_filter));
            if (!residual)
                return std::unexpected(std::move(residual.error()));
            *join_body->mutable_post_join_filter() = std::move(*residual);
        }
        join_body->mutable_left()->Swap(&left.rel);
        join_body->mutable_right()->Swap(&right.rel);
    }

    /// A SEMI/ANTI join outputs only the kept side, so the projection on top resolves inputs against that side's schema alone.
    /// An input of the dropped side then fails to resolve. ClickHouse SEMI joins may project the dropped side but Substrait ones cannot.
    /// For INNER/CROSS the output is both sides, the schema the condition converter already works over, so it is reused.
    std::optional<SubstraitExpressionConverter> side_converter;
    if (post_join_schema != &combined)
    {
        const size_t kept_side = post_join_schema == &left.schema ? 0 : 1;
        side_converter.emplace(*post_join_schema, extensions, expression_nodes_left);
        side_converter->bindInputs(side_inputs[kept_side], *join.getInputHeaders().at(kept_side));
    }
    auto & output_converter = side_converter ? *side_converter : converter;

    return output_converter.convertProjection(dag.getOutputs(), {}, std::move(join_rel));
}

/// The optimizations whose plans the serializer can express.

/// Optimizations left out that we can add later. TODO:
/// * `optimize_prewhere` moves a filter into the read step. The serializer has to write PREWHERE as `ReadRel.filter`.
/// * `enable_group_by_top_k_optimization` drops the groups that the limit above would drop. It needs a check for that limit and PREWHERE.
/// * `convert_join_to_in` replaces a join by `in` over a `CreatingSet` step. The serializer has to map `in` together with its set.

/// Optimizations left out that we can't add as there is no Substrait form.
/// * `enable_join_runtime_filters`.
/// * `min_columns_for_join_lazy_indexing`.

constexpr bool QueryPlanOptimizationSettings::* substrait_compatible_optimizations[] = {
    &QueryPlanOptimizationSettings::remove_redundant_sorting,
    &QueryPlanOptimizationSettings::lift_up_array_join,
    &QueryPlanOptimizationSettings::push_down_limit,
    &QueryPlanOptimizationSettings::aggregation_bucket_top_k,
    &QueryPlanOptimizationSettings::split_filter,
    &QueryPlanOptimizationSettings::merge_expressions,
    &QueryPlanOptimizationSettings::merge_filters,
    &QueryPlanOptimizationSettings::filter_push_down,
    &QueryPlanOptimizationSettings::propagate_predicate_across_join,
    &QueryPlanOptimizationSettings::fuse_filter_into_array_join,
    &QueryPlanOptimizationSettings::lower_array_join_function,
    &QueryPlanOptimizationSettings::push_down_volume_reducing_functions,
    &QueryPlanOptimizationSettings::convert_outer_join_to_inner_join,
    &QueryPlanOptimizationSettings::convert_outer_join_to_inner_join_transitively,
    &QueryPlanOptimizationSettings::short_circuit_constant_false_join,
    &QueryPlanOptimizationSettings::execute_functions_after_sorting,
    &QueryPlanOptimizationSettings::reuse_storage_ordering_for_window_functions,
    &QueryPlanOptimizationSettings::lift_up_union,
    &QueryPlanOptimizationSettings::aggregate_partitions_independently,
    &QueryPlanOptimizationSettings::limit_by_partitions_independently,
    &QueryPlanOptimizationSettings::distinct_partitions_independently,
    &QueryPlanOptimizationSettings::window_partitions_independently,
    &QueryPlanOptimizationSettings::creating_set_partitions_independently,
    &QueryPlanOptimizationSettings::remove_redundant_distinct,
    &QueryPlanOptimizationSettings::try_use_vector_search,
    &QueryPlanOptimizationSettings::merge_filter_into_join_condition,
    &QueryPlanOptimizationSettings::merge_expression_into_join,
    &QueryPlanOptimizationSettings::convert_any_join_to_semi_or_anti_join,
    &QueryPlanOptimizationSettings::top_k_through_join,
    &QueryPlanOptimizationSettings::remove_unused_columns,
    &QueryPlanOptimizationSettings::aggregation_having_prefilter,
    &QueryPlanOptimizationSettings::read_in_order,
    &QueryPlanOptimizationSettings::distinct_in_order,
    &QueryPlanOptimizationSettings::limit_by_in_order,
    &QueryPlanOptimizationSettings::optimize_sorting_by_input_stream_properties,
    &QueryPlanOptimizationSettings::aggregation_in_order,
    &QueryPlanOptimizationSettings::optimize_aggregation_in_order_limit,
    &QueryPlanOptimizationSettings::push_limit_by_into_sort,
};

}

void disableSubstraitIncompatiblePlanning(const ContextMutablePtr & context)
{
    context->setSetting("optimize_functions_to_subcolumns", false); /// Should be possible in future.
    context->setSetting("optimize_trivial_count_query", false); /// I don't see how to serialize this right now.
    context->setSetting("correlated_subqueries_use_in_memory_buffer", false); /// No Substrait form for this.
    context->setSetting("optimize_trivial_group_by_limit_query", false); /// Should be possible in future.
    context->setSetting("enable_parallel_replicas", Field(0)); /// A read split among replicas has no Substrait form.
    context->setSetting("make_distributed_plan", false); /// The exchange steps of a distributed plan have no Substrait form.
}

QueryPlanOptimizationSettings makeSubstraitCompatibleOptimizationSettings(const ContextPtr & context)
{
    auto context_without_optimizations = Context::createCopy(context);
    context_without_optimizations->setSetting("query_plan_enable_optimizations", false);
    context_without_optimizations->setSetting("optimize_use_projections", false);
    QueryPlanOptimizationSettings settings(context_without_optimizations);

    settings.optimize_lazy_materialization = false; /// No Substrait form for `LazilyReadFromMergeTree`.
    settings.try_use_top_k_optimization = false; /// Substrait can only express fixed conditions.

    const QueryPlanOptimizationSettings from_query_settings(context);
    settings.optimize_plan = from_query_settings.optimize_plan;
    for (const auto optimization : substrait_compatible_optimizations)
        settings.*optimization = from_query_settings.*optimization;

    settings.keep_logical_steps = true;
    return settings;
}

std::expected<substrait::Plan, SubstraitBlockingSteps>
convertQueryPlanToSubstrait(const QueryPlan::Node & root, size_t max_expression_nodes)
{
    return SubstraitPlanSerializer(max_expression_nodes, /*backend_runs_plan=*/true).convert(root);
}

String serializeQueryPlanToSubstraitJSON(const QueryPlan & plan, const ContextPtr & context)
{
    const auto * root = plan.getRootNode();
    if (!root)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize an uninitialized query plan");

    /// The analyzer limits an expanded expression by the same setting, but subqueries merged into one step get around it.
    const size_t max_expression_nodes = context->getSettingsRef()[Setting::max_expanded_ast_elements];
    const auto substrait_plan = SubstraitPlanSerializer(max_expression_nodes, /*backend_runs_plan=*/false).convert(*root);
    if (!substrait_plan)
    {
        String blocking_steps;
        for (const auto & [node, reason] : substrait_plan.error())
        {
            blocking_steps += fmt::format("\n  {}", node->step->getName());
            if (const auto description = node->step->getStepDescription(); !description.empty())
                blocking_steps += fmt::format(" ({})", description);
            blocking_steps += fmt::format(": {}", reason.text);
            if (!reason.expression.empty())
                blocking_steps += fmt::format(", in {}", reason.expression);
        }
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The query plan cannot be serialized to Substrait. Blocking steps:{}", blocking_steps);
    }

    String json;
    google::protobuf::util::JsonPrintOptions print_options;
    print_options.add_whitespace = true;
    const auto status = google::protobuf::util::MessageToJsonString(*substrait_plan, &json, print_options);
    if (!status.ok())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot render a Substrait plan as JSON: {}", status.ToString());
    return json;
}

}

#endif
