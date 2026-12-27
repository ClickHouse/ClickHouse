#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/Set.h>
#include <Planner/ActionsChain.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/RowMaskActionsBatchStep.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <span>

namespace DB
{
namespace Setting
{
    extern const SettingsBool make_distributed_plan;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsUInt64 max_rows_in_set;
}

namespace
{

bool isDAGFunction(const ActionsDAG::Node * node, std::string_view name, size_t arguments)
{
    return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base
        && node->function_base->getName() == name && node->children.size() == arguments;
}

bool isIdentityInputOutput(const ActionsDAG::Node * output)
{
    const auto * value = output->getWithoutAlias();
    return value->type == ActionsDAG::ActionType::INPUT && Set::sameExactKeyType(output->result_type, value->result_type);
}

bool isMaskInput(const ActionsDAG::Node * node)
{
    return node->type == ActionsDAG::ActionType::INPUT && node->result_name == RowExistsColumn::name
        && Set::sameExactKeyType(node->result_type, RowExistsColumn::type);
}

/// The counter may share the predicate node or an equivalent flattened AND.
bool matchesRowMaskCounter(
    const ActionsDAG::Node * idx_cond, const ActionsDAG::Node * mask_cond,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & mask_leaf_ptrs)
{
    using Node = ActionsDAG::Node;
    if (!isDAGFunction(idx_cond, "and", idx_cond->children.size()) || idx_cond->children.size() < 2 || !Set::sameExactKeyType(idx_cond->result_type, RowExistsColumn::type))
        return false;
    bool saw_mask_input = false;
    UnorderedSetWithMemoryTracking<const Node *> matched_leaves;
    VectorWithMemoryTracking<const Node *> idx_stack{idx_cond};
    size_t visited_idx_nodes = 0;
    while (!idx_stack.empty())
    {
        const auto * node = idx_stack.back()->getWithoutAlias();
        idx_stack.pop_back();
        if (++visited_idx_nodes > 32)
            return false;
        if (node == mask_cond)
            matched_leaves = mask_leaf_ptrs;
        else if (isDAGFunction(node, "and", node->children.size()) && node->children.size() >= 2)
        {
            if (!Set::sameExactKeyType(node->result_type, RowExistsColumn::type))
                return false;
            idx_stack.insert(idx_stack.end(), node->children.begin(), node->children.end());
        }
        else if (isMaskInput(node))
            saw_mask_input = true;
        else if (mask_leaf_ptrs.contains(node))
            matched_leaves.insert(node);
        else
            return false;
    }
    return saw_mask_input && matched_leaves.size() == mask_leaf_ptrs.size();
}

bool allNonInputNodesCovered(const ActionsDAG & dag, const ActionsDAG::Node * allowed_nondeterministic, size_t max_edges)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> covered;
    VectorWithMemoryTracking<const ActionsDAG::Node *> pending(dag.getOutputs().begin(), dag.getOutputs().end());
    size_t edges = pending.size();
    while (!pending.empty())
    {
        const auto * node = pending.back();
        pending.pop_back();
        if (!covered.insert(node).second)
            continue;
        if (node->children.size() > max_edges - edges)
            return false;
        edges += node->children.size();
        pending.insert(pending.end(), node->children.begin(), node->children.end());
    }
    for (const auto & node : dag.getNodes())
        if ((!node.isDeterministic() && &node != allowed_nondeterministic)
            || (node.type != ActionsDAG::ActionType::INPUT && !covered.contains(&node)))
            return false;
    return true;
}

struct RowMaskGuard
{
    String column_name;
    DataTypePtr column_type, const_type;
    ColumnConstPtr const_column;
    Field const_value;
    FunctionBasePtr equals_function;
    bool const_on_left = false;
};

struct ParsedRowMaskStage
{
    DataTypePtr lhs_type;
    VectorWithMemoryTracking<RowMaskGuard> guards;
    VectorWithMemoryTracking<NameAndTypePair> keys;
    size_t key_bytes = 0;
    size_t dag_nodes = 0;
    FunctionBasePtr tuple_function;
    FunctionBasePtr in_function;
    FutureSetPtr future_set;
    std::optional<size_t> known_rows;
};

struct RowMaskReadySetGroup
{
    DataTypePtr lhs_type;
    VectorWithMemoryTracking<RowMaskGuard> guards;
    ColumnsWithTypeAndName key_header;
    size_t key_bytes = 0;
    FunctionBasePtr tuple_function;
    FunctionBasePtr in_function;
    VectorWithMemoryTracking<FutureSetPtr> futures;
};

bool sameRowMaskGroup(const ParsedRowMaskStage & parsed, const ParsedRowMaskStage & group)
{
    if (static_cast<bool>(parsed.tuple_function) != static_cast<bool>(group.tuple_function)
        || !Set::sameExactKeyType(parsed.lhs_type, group.lhs_type)
        || parsed.in_function->getName() != group.in_function->getName()
        || parsed.keys.size() != group.keys.size() || parsed.guards.size() != group.guards.size())
        return false;
    for (size_t i = 0; i < parsed.keys.size(); ++i)
        if (parsed.keys[i].name != group.keys[i].name || !Set::sameExactKeyType(parsed.keys[i].type, group.keys[i].type))
            return false;
    for (size_t i = 0; i < parsed.guards.size(); ++i)
        if (parsed.guards[i].column_name != group.guards[i].column_name
            || !Set::sameExactKeyType(parsed.guards[i].column_type, group.guards[i].column_type)
            || !Set::sameExactKeyType(parsed.guards[i].const_type, group.guards[i].const_type)
            || parsed.guards[i].equals_function->getName() != group.guards[i].equals_function->getName()
            || parsed.guards[i].const_value != group.guards[i].const_value)
            return false;
    return true;
}

UInt64 hashRowMaskGroup(const ParsedRowMaskStage & parsed)
{
    SipHash hash;
    const auto add_str = [&hash](std::string_view value)
    {
        hash.update(static_cast<UInt64>(value.size()));
        hash.update(value);
    };
    hash.update(static_cast<UInt8>(static_cast<bool>(parsed.tuple_function)));
    add_str(parsed.lhs_type->getName());
    add_str(parsed.in_function->getName());
    hash.update(static_cast<UInt64>(parsed.keys.size()));
    hash.update(static_cast<UInt64>(parsed.guards.size()));
    for (const auto & key : parsed.keys)
    {
        add_str(key.name);
        add_str(key.type->getName());
    }
    for (const auto & guard : parsed.guards)
    {
        add_str(guard.column_name);
        add_str(guard.column_type->getName());
        add_str(guard.const_type->getName());
        add_str(guard.equals_function->getName());
        guard.const_column->getDataColumn().updateHashWithValue(0, hash);
    }
    return hash.get64();
}

bool hasExactNonConstColumn(const Block & header, std::string_view name, const DataTypePtr & type)
{
    const auto * col = header.findByName(String(name));
    return col && Set::sameExactKeyType(col->type, type) && (!col->column || !isColumnConst(*col->column));
}

/// A one-column `Tuple` set casts the whole probe, matching named fields by name.
/// Positional type equality alone does not rule out a throwing cast. Moving `IN`
/// behind a guard or into a branch of `if` could then suppress the exception.
bool canReorderRowMaskTupleProbe(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    const auto * from = typeid_cast<const DataTypeTuple *>(lhs.get());
    const auto * to = typeid_cast<const DataTypeTuple *>(rhs.get());
    if (!from || !to || from->getElements().size() != to->getElements().size())
        return false;

    const auto positions = getTupleCastElementPositions(*from, *to);
    for (size_t i = 0; i < positions.size(); ++i)
        if (!positions[i] || !Set::sameExactKeyType(from->getElements()[*positions[i]], to->getElements()[i]))
            return false;
    return true;
}

std::optional<ActionsDAG> buildRowMaskWindowUnionPlan(
    const Block & input_header, const Block & output_header, const VectorWithMemoryTracking<RowMaskReadySetGroup> & groups,
    const FunctionOverloadResolverPtr & and_resolver, const FunctionOverloadResolverPtr & if_resolver,
    size_t max_rows, size_t max_bytes, size_t max_set_rows, size_t max_set_bytes,
    size_t max_temp_cols, size_t max_temp_non_const_cols)
{
    using Node = ActionsDAG::Node;
    if (!hasExactNonConstColumn(input_header, RowExistsColumn::name, RowExistsColumn::type) || !output_header.has(RowExistsColumn::name))
        return {};
    for (const auto & col : output_header)
    {
        const auto * in_col = input_header.findByName(col.name);
        if (!in_col || !Set::sameExactKeyType(in_col->type, col.type))
            return {};
    }
    for (const auto & group : groups)
    {
        for (const auto & k : group.key_header)
            if (!hasExactNonConstColumn(input_header, k.name, k.type))
                return {};
        for (const auto & g : group.guards)
            if (!hasExactNonConstColumn(input_header, g.column_name, g.column_type))
                return {};
    }

    struct BucketPlan
    {
        size_t group_index = 0;
        VectorWithMemoryTracking<SetPtr> sets;
        size_t rows = 0;
    };
    VectorWithMemoryTracking<BucketPlan> buckets;
    size_t remaining_rows = max_rows;
    size_t remaining_bytes = max_bytes;
    bool united_any_multiple = false;
    for (size_t group_idx = 0; group_idx < groups.size(); ++group_idx)
    {
        const auto & group = groups[group_idx];
        std::array<BucketPlan, 2> split{{{group_idx, {}, 0}, {group_idx, {}, 0}}};
        for (const auto & future : group.futures)
        {
            auto set = (future && !future->isMutableDuringQuery()) ? future->get() : nullptr;
            if (!set || set->getTotalRowCount() > remaining_rows || set->getTotalRowCount() > remaining_bytes / group.key_bytes)
                return {};
            const size_t rows = set->getTotalRowCount();
            remaining_rows -= rows;
            remaining_bytes -= rows * group.key_bytes;
            const bool tuple_set = group.key_header.size() >= 2 && set->getDataTypes().size() == 1;
            if (tuple_set && !canReorderRowMaskTupleProbe(group.lhs_type, set->getDataTypes().front()))
                return {};
            auto & dst = split[tuple_set ? 1 : 0];
            dst.rows += rows;
            dst.sets.push_back(std::move(set));
        }
        for (auto & b : split)
        {
            if (!b.sets.empty())
            {
                united_any_multiple |= b.sets.size() >= 2;
                buckets.push_back(std::move(b));
            }
        }
    }
    if (!united_any_multiple || buckets.empty())
        return {};

    VectorWithMemoryTracking<SetPtr> union_sets;
    union_sets.reserve(buckets.size());
    remaining_rows = max_rows;
    for (const auto & bucket : buckets)
    {
        const auto & group = groups[bucket.group_index];
        auto united = Set::tryUniteReadyFixedWidthSets(bucket.sets, group.key_header, std::max<size_t>(remaining_rows, 1), max_set_rows, max_set_bytes);
        if (!united || (max_set_rows && united->getTotalRowCount() > max_set_rows) || (max_set_bytes && united->getTotalByteCount() > max_set_bytes))
            return {};
        union_sets.push_back(std::move(united));
        remaining_rows -= bucket.rows;
    }

    ActionsDAG united;
    UnorderedMapWithMemoryTracking<std::string_view, const Node *> united_inputs;
    for (const auto & column : input_header)
        if (!united_inputs.emplace(column.name, &united.addInput(column)).second)
            return {};
    size_t name_index = 0;
    const auto new_name = [&]
    {
        String name;
        do
        {
            name = "__row_mask_typed_union_" + std::to_string(name_index++);
        } while (united_inputs.contains(name));
        return name;
    };
    ColumnConstPtr zero_col = ColumnConst::create(RowExistsColumn::type->createColumnConst(1, UInt64(0))->convertToFullColumnIfConst(), 0);
    const Node * mask = united_inputs.at(RowExistsColumn::name);

    for (size_t i = 0; i < buckets.size(); ++i)
    {
        const auto & group = groups[buckets[i].group_index];
        ActionsDAG::NodeRawConstPtrs united_keys;
        for (const auto & key : group.key_header)
            united_keys.push_back(united_inputs.at(key.name));
        const Node * lhs = group.tuple_function ? &united.addFunction(group.tuple_function, united_keys, new_name()) : united_keys.front();
        const auto uuid = UUIDHelpers::generateV4();
        auto future = std::make_shared<FutureSetFromStorage>(
            FutureSet::Hash(UUIDHelpers::getLowBytes(uuid), UUIDHelpers::getHighBytes(uuid)), nullptr, std::move(union_sets[i]), std::nullopt, false);
        const auto & rhs = united.addColumn(ColumnConst::create(ColumnSet::create(1, std::move(future)), 0), make_intrusive<DataTypeSet>(), new_name());
        const Node * condition = &united.addFunction(group.in_function, {lhs, &rhs}, new_name());
        if (!group.guards.empty())
        {
            ActionsDAG::NodeRawConstPtrs conjuncts;
            for (const auto & guard : group.guards)
            {
                const auto & const_node = united.addColumn(guard.const_column, guard.const_type, new_name());
                const auto * col_input = united_inputs.at(guard.column_name);
                conjuncts.push_back(&united.addFunction(guard.equals_function,
                    guard.const_on_left ? ActionsDAG::NodeRawConstPtrs{&const_node, col_input} : ActionsDAG::NodeRawConstPtrs{col_input, &const_node}, new_name()));
            }
            conjuncts.push_back(condition);
            condition = &united.addFunction(and_resolver, std::move(conjuncts), new_name());
        }
        mask = &united.addFunction(if_resolver, {condition, &united.addColumn(zero_col, RowExistsColumn::type, new_name()), mask}, new_name());
    }
    const auto & output_mask = united.addAlias(*mask, RowExistsColumn::name);
    for (const auto & column : output_header)
        united.getOutputs().push_back(column.name == RowExistsColumn::name ? &output_mask : united_inputs.at(column.name));
    if ((max_temp_cols && united.getNodes().size() > max_temp_cols) || (max_temp_non_const_cols && united.getNodes().size() > max_temp_non_const_cols))
        return {};
    return united;
}

}

/// Only the current window and one lookahead need to be parsed. Deque end insertions
/// keep the group keys stable. Hash matches are always checked against the full signature.
struct MutationsInterpreter::RowMaskWindow
{
    struct Hash
    {
        size_t operator()(const ParsedRowMaskStage * stage) const { return hashRowMaskGroup(*stage); }
    };

    struct Equal
    {
        bool operator()(const ParsedRowMaskStage * a, const ParsedRowMaskStage * b) const { return sameRowMaskGroup(*a, *b); }
    };

    explicit RowMaskWindow(const MutationsInterpreter & interpreter_) : interpreter(interpreter_) {}

    const MutationsInterpreter & interpreter;
    DequeWithMemoryTracking<std::optional<ParsedRowMaskStage>> candidates;
    UnorderedMapWithMemoryTracking<const ParsedRowMaskStage *, std::optional<size_t>, Hash, Equal> groups;
    size_t size = 0;
    size_t known_rows = 0;
    size_t known_bytes = 0;
    size_t nodes = 0;

    using Node = ActionsDAG::Node;
    [[nodiscard]] bool isValidColumn(const String & col_name, const DataTypePtr & col_type) const;
    [[nodiscard]] const Node * parsePredicate(const Node * mask_cond, const Node * idx_cond, ParsedRowMaskStage & parsed) const;
    [[nodiscard]] std::optional<ParsedRowMaskStage> parse(const Stage & stage) const;
    void extend(std::span<const Stage> remaining, const Block & header);
    void resetAndSkip(size_t count);
    void slide();
    VectorWithMemoryTracking<RowMaskReadySetGroup> collectGroups();
};

bool MutationsInterpreter::RowMaskWindow::isValidColumn(const String & col_name, const DataTypePtr & col_type) const
{
    const auto alter_conversions = interpreter.source.getAlterConversions();
    if (col_name == RowExistsColumn::name || !Set::isDiscreteFixedWidthKeyType(col_type)
        || (alter_conversions && alter_conversions->isColumnRenamed(col_name)))
        return false;
    const auto physical = interpreter.source.getMergeTreeDataPart()->getColumns().tryGetByName(col_name);
    const auto meta = interpreter.metadata_snapshot->getColumns().tryGetPhysical(col_name);
    return physical && meta && Set::sameExactKeyType(physical->type, col_type) && Set::sameExactKeyType(meta->type, col_type);
}

/// Accept a single positive IN, optionally guarded by non-throwing equalities.
const ActionsDAG::Node * MutationsInterpreter::RowMaskWindow::parsePredicate(
    const Node * mask_cond, const Node * idx_cond, ParsedRowMaskStage & parsed) const
{
    using ActionType = ActionsDAG::ActionType;
    constexpr size_t max_guards = 4;
    const Node * in_node = nullptr;
    UnorderedSetWithMemoryTracking<const Node *> mask_leaf_ptrs;
    VectorWithMemoryTracking<const Node *> cond_stack{mask_cond};
    size_t visited_cond_nodes = 0;
    while (!cond_stack.empty())
    {
        const auto * node = cond_stack.back()->getWithoutAlias();
        cond_stack.pop_back();
        if (++visited_cond_nodes > 32)
            return nullptr;
        if (isDAGFunction(node, "and", node->children.size()) && node->children.size() >= 2)
        {
            if (!Set::sameExactKeyType(node->result_type, RowExistsColumn::type))
                return nullptr;
            cond_stack.insert(cond_stack.end(), node->children.begin(), node->children.end());
            continue;
        }
        mask_leaf_ptrs.insert(node);
        if (isDAGFunction(node, "in", 2) && Set::sameExactKeyType(node->result_type, RowExistsColumn::type))
        {
            if (in_node)
                return nullptr;
            in_node = node;
            continue;
        }
        if (isDAGFunction(node, "equals", 2) && Set::sameExactKeyType(node->result_type, RowExistsColumn::type))
        {
            if (parsed.guards.size() >= max_guards)
                return nullptr;
            const auto * left = node->children[0]->getWithoutAlias();
            const auto * right = node->children[1]->getWithoutAlias();
            const bool const_on_left = left->type == ActionType::COLUMN;
            const auto * col_node = const_on_left ? right : left;
            const auto * const_node = const_on_left ? left : right;
            const auto * const_col = const_node->type == ActionType::COLUMN ? typeid_cast<const ColumnConst *>(const_node->column.get()) : nullptr;
            Field field = const_col ? const_col->getField() : Field{};
            if (!const_col || field.isNull() || col_node->type != ActionType::INPUT || !node->function_base
                || !Set::isDiscreteFixedWidthKeyType(const_node->result_type)
                || (WhichDataType(col_node->result_type).isFixedString() != WhichDataType(const_node->result_type).isFixedString())
                || ((col_node->result_type->getName() == "Bool") != (const_node->result_type->getName() == "Bool"))
                || !isValidColumn(col_node->result_name, col_node->result_type))
                return nullptr;
            const DataTypesWithConstInfo guard_args{
                {left->result_type, const_on_left, const_on_left ? const_col : nullptr},
                {right->result_type, !const_on_left, !const_on_left ? const_col : nullptr},
            };
            if (node->function_base->canThrow(guard_args))
                return nullptr;
            parsed.guards.push_back({
                col_node->result_name, col_node->result_type, const_node->result_type,
                ColumnConst::create(const_col->getDataColumnPtr(), 0), std::move(field), node->function_base, const_on_left});
            continue;
        }
        return nullptr;
    }
    if (!in_node)
        return nullptr;

    std::ranges::sort(parsed.guards, {}, &RowMaskGuard::column_name);
    for (size_t i = 1; i < parsed.guards.size(); ++i)
        if (parsed.guards[i - 1].column_name == parsed.guards[i].column_name)
            return nullptr;

    if (idx_cond && !matchesRowMaskCounter(idx_cond, mask_cond, mask_leaf_ptrs))
        return nullptr;
    return in_node;
}

/// Match only identity projections and _row_exists = if(predicate, 0, _row_exists).
/// If a counter is present it must test the same predicate on previously live rows.
std::optional<ParsedRowMaskStage> MutationsInterpreter::RowMaskWindow::parse(const Stage & stage) const
{
    using ActionType = ActionsDAG::ActionType;
    constexpr size_t max_stage_nodes = 4096;

    if (stage.is_readonly || stage.affects_all_columns || !stage.filters.empty() || !stage.filter_column_names.empty()
        || stage.affected_rows_counting.needToCountDeletedRows()
        || stage.column_to_updated.size() != 1 || !stage.column_to_updated.contains(RowExistsColumn::name)
        || !stage.output_columns.contains(RowExistsColumn::name) || !stage.new_actions_chain || !stage.new_prepared_sets)
        return {};

    const auto & chain_steps = stage.new_actions_chain->getSteps();
    if (chain_steps.size() != 2 || !chain_steps[0]->getActions()->project_input || !chain_steps[1]->getActions()->project_input)
        return {};

    const auto & dag0 = chain_steps[0]->getActions()->dag;
    const auto & dag1 = chain_steps[1]->getActions()->dag;
    if (dag0.hasArrayJoin() || dag0.hasCorrelatedColumns() || dag0.hasNonDeterministicOrStatefulFunctions()
        || dag1.hasArrayJoin() || dag1.hasCorrelatedColumns() || dag1.hasNonDeterministicOrStatefulFunctions()
        || dag0.getNodes().size() > max_stage_nodes || dag1.getNodes().size() > max_stage_nodes)
        return {};

    const FutureSetFromSubquery * prepared_subquery = nullptr;
    for (const auto & subquery : stage.new_prepared_sets->getSubqueries())
    {
        if (!subquery || subquery->hasExternalTable() || subquery->isMutableDuringQuery()
            || (subquery->getSetAndKey() && subquery->getSetAndKey()->external_table_expected))
            return {};
        if (prepared_subquery && prepared_subquery != subquery.get())
            return {};
        prepared_subquery = subquery.get();
    }

    for (const auto * output : dag1.getOutputs())
        if (!isIdentityInputOutput(output) || output->result_name != output->getWithoutAlias()->result_name)
            return {};
    for (const auto & node : dag1.getNodes())
        if (node.type != ActionType::INPUT && node.type != ActionType::ALIAS)
            return {};

    const bool count_updated = stage.affected_rows_counting.needToCountUpdatedRows();
    if (count_updated && (!stage.affected_rows_counting.counter || stage.affected_rows_counting.counter->get().size() < 2
            || stage.affected_rows_counting.updating_command_index_column_name.empty()))
        return {};

    const Node * mask_cond = nullptr;
    const Node * idx_cond = nullptr;
    for (const auto * output : dag0.getOutputs())
    {
        const auto * value = output->getWithoutAlias();
        if (output->result_name == RowExistsColumn::name)
        {
            if (mask_cond || !Set::sameExactKeyType(output->result_type, RowExistsColumn::type))
                return {};
            if (isDAGFunction(value, "_CAST", 2))
            {
                const auto * target = value->children[1]->getWithoutAlias();
                if (!Set::sameExactKeyType(value->result_type, RowExistsColumn::type) || !Set::sameExactKeyType(value->children[0]->result_type, RowExistsColumn::type)
                    || target->type != ActionType::COLUMN || !target->column || !WhichDataType(target->result_type).isString() || target->column->getField() != Field("UInt8"))
                    return {};
                value = value->children[0]->getWithoutAlias();
            }
            if (!isDAGFunction(value, "if", 3) || !Set::sameExactKeyType(value->result_type, RowExistsColumn::type))
                return {};
            const auto * zero = value->children[1]->getWithoutAlias();
            if (zero->type != ActionType::COLUMN || !zero->column || !Set::sameExactKeyType(zero->result_type, RowExistsColumn::type)
                || zero->column->getField() != Field(UInt64(0)) || !isMaskInput(value->children[2]->getWithoutAlias()))
                return {};
            mask_cond = value->children[0]->getWithoutAlias();
        }
        else if (count_updated && output->result_name == stage.affected_rows_counting.updating_command_index_column_name)
        {
            if (idx_cond || !isDAGFunction(value, "if", 3) || output->result_type->getTypeId() != TypeIndex::UInt32
                || value->result_type->getTypeId() != TypeIndex::UInt32)
                return {};
            const auto * pos_idx = value->children[1]->getWithoutAlias();
            const auto * zero_idx = value->children[2]->getWithoutAlias();
            UInt64 pos_val = 0;
            if (pos_idx->type != ActionType::COLUMN || !pos_idx->column || pos_idx->result_type->getTypeId() != TypeIndex::UInt32
                || zero_idx->type != ActionType::COLUMN || !zero_idx->column || zero_idx->result_type->getTypeId() != TypeIndex::UInt32
                || zero_idx->column->getField() != Field(UInt64(0)) || !pos_idx->column->getField().tryGet<UInt64>(pos_val)
                || pos_val == 0 || pos_val >= stage.affected_rows_counting.counter->get().size())
                return {};
            idx_cond = value->children[0]->getWithoutAlias();
        }
        else if (!isIdentityInputOutput(output) || output->result_name != value->result_name)
            return {};
    }
    if (!mask_cond || (count_updated && !idx_cond))
        return {};

    ParsedRowMaskStage parsed;
    parsed.dag_nodes = dag0.getNodes().size() + dag1.getNodes().size();
    const auto * in_node = parsePredicate(mask_cond, idx_cond, parsed);
    if (!in_node)
        return {};

    parsed.in_function = in_node->function_base;
    const auto * lhs = in_node->children[0]->getWithoutAlias();
    parsed.lhs_type = lhs->result_type;
    if (!parsed.lhs_type || !parsed.in_function || parsed.in_function->getArgumentTypes().size() != 2
        || !Set::sameExactKeyType(parsed.in_function->getArgumentTypes()[0], parsed.lhs_type))
        return {};
    if (isDAGFunction(lhs, "tuple", lhs->children.size()))
    {
        if (lhs->children.size() < 2 || lhs->children.size() > 4)
            return {};
        parsed.tuple_function = lhs->function_base;
        if (!parsed.tuple_function || !Set::sameExactKeyType(parsed.lhs_type, parsed.tuple_function->getResultType()))
            return {};
    }
    const ActionsDAG::NodeRawConstPtrs key_nodes = parsed.tuple_function ? lhs->children : ActionsDAG::NodeRawConstPtrs{lhs};
    parsed.keys.reserve(key_nodes.size());
    for (const auto * key : key_nodes)
    {
        key = key->getWithoutAlias();
        if (key->type != ActionType::INPUT || !isValidColumn(key->result_name, key->result_type))
            return {};
        parsed.key_bytes += key->result_type->getSizeOfValueInMemory();
        parsed.keys.emplace_back(key->result_name, key->result_type);
    }
    if (!parsed.key_bytes || parsed.key_bytes > 32)
        return {};
    const auto * rhs = in_node->children[1]->getWithoutAlias();
    const auto * set_col = rhs->column ? typeid_cast<const ColumnSet *>(&rhs->column->getDataColumn()) : nullptr;
    parsed.future_set = (rhs->type == ActionType::COLUMN && WhichDataType(rhs->result_type).isSet() && set_col) ? set_col->getData() : nullptr;
    if (!parsed.future_set || parsed.future_set->isMutableDuringQuery())
        return {};
    const Node * subquery_rhs = nullptr;
    if (const auto * literal = dynamic_cast<const FutureSetFromTuple *>(parsed.future_set.get()))
    {
        if (prepared_subquery)
            return {};
        const auto set = literal->get();
        if (!set || !set->isCreated() || set->isTruncated() || set->getSpillScope()
            || set->getDataTypes().size() != parsed.keys.size() || set->getElementsTypes().size() != parsed.keys.size())
            return {};
        for (size_t i = 0; i < parsed.keys.size(); ++i)
            if (!Set::sameExactKeyType(parsed.keys[i].type, set->getDataTypes()[i]) || !Set::sameExactKeyType(parsed.keys[i].type, set->getElementsTypes()[i]))
                return {};
        parsed.known_rows = set->getTotalRowCount();
    }
    else if (const auto * subquery = dynamic_cast<const FutureSetFromSubquery *>(parsed.future_set.get()))
    {
        if (prepared_subquery != subquery)
            return {};
        subquery_rhs = rhs;
    }
    else
        return {};
    if (!allNonInputNodesCovered(dag0, subquery_rhs, max_stage_nodes * 4))
        return {};
    return parsed;
}

void MutationsInterpreter::RowMaskWindow::extend(std::span<const Stage> remaining, const Block & header)
{
    constexpr size_t max_stages = 2048; /// Two actions per accepted stage.
    constexpr size_t max_nodes = 65536;
    const auto & limits = interpreter.settings;

    while (size < remaining.size() && size < max_stages)
    {
        if (size == candidates.size())
            candidates.push_back(parse(remaining[size]));
        const auto & next = candidates[size];
        if (!next || next->dag_nodes > max_nodes - nodes)
            break;
        const size_t rows = next->known_rows.value_or(0);
        if (rows > limits.row_mask_set_union_source_rows - known_rows
            || rows > (limits.row_mask_set_union_source_key_bytes - known_bytes) / next->key_bytes)
            break;
        if (!std::ranges::all_of(next->keys, [&](const auto & key) { return hasExactNonConstColumn(header, key.name, key.type); })
            || !std::ranges::all_of(next->guards, [&](const auto & g) { return hasExactNonConstColumn(header, g.column_name, g.column_type); }))
            break;
        if (groups.size() < limits.row_mask_set_union_groups)
            groups.try_emplace(&*next);
        else if (!groups.contains(&*next))
            break;
        known_rows += rows;
        known_bytes += rows * next->key_bytes;
        nodes += next->dag_nodes;
        ++size;
    }
}

void MutationsInterpreter::RowMaskWindow::resetAndSkip(size_t count)
{
    groups.clear();
    size = 0;
    known_rows = 0;
    known_bytes = 0;
    nodes = 0;
    while (count && !candidates.empty())
    {
        candidates.pop_front();
        --count;
    }
}

void MutationsInterpreter::RowMaskWindow::slide()
{
    /// Only slide a window of distinct groups: no reference counts are needed.
    chassert(size && size == groups.size());
    const auto & first = *candidates.front();
    groups.erase(&first);
    const size_t rows = first.known_rows.value_or(0);
    known_rows -= rows;
    known_bytes -= rows * first.key_bytes;
    nodes -= first.dag_nodes;
    --size;
    candidates.pop_front();
}

VectorWithMemoryTracking<RowMaskReadySetGroup> MutationsInterpreter::RowMaskWindow::collectGroups()
{
    /// Assign indexes in first occurrence order, not hash table order.
    VectorWithMemoryTracking<RowMaskReadySetGroup> result;
    result.reserve(groups.size());
    for (size_t i = 0; i < size; ++i)
    {
        const auto & stage = *candidates[i];
        auto & index = groups.at(&stage);
        if (!index)
        {
            index = result.size();
            result.push_back({stage.lhs_type, stage.guards, {}, stage.key_bytes, stage.tuple_function, stage.in_function, {}});
            for (const auto & key : stage.keys)
                result.back().key_header.emplace_back(key.type->createColumn(), key.type, key.name);
        }
        result[*index].futures.push_back(stage.future_set);
    }
    return result;
}

void MutationsInterpreter::addRowMaskStagesToPlan(
    const std::vector<Stage> & prepared_stages, QueryPlan & plan,
    const std::function<void(const Stage &)> & emit_single_stage,
    const std::function<void(const Stage &)> & plan_sets) const
{
    const auto & query_settings = context->getSettingsRef();
    const auto part = source.getMergeTreeDataPart();
    const auto & alter_conversions = source.getAlterConversions();
    const bool can_window_row_mask_sets = settings.can_execute && !settings.apply_on_fly_for_read
        && !settings.return_all_columns && !settings.return_mutated_rows && !settings.apply_deleted_mask
        && settings.max_threads == 1 && settings.row_mask_set_union_source_rows > 1
        && settings.row_mask_set_union_source_key_bytes > 0 && settings.row_mask_set_union_groups > 0
        && !query_settings[Setting::make_distributed_plan] && source.isMutatingDataPart() && part
        && (!alter_conversions || !alter_conversions->hasPatches()) && prepared_stages.size() >= 3;

    if (!can_window_row_mask_sets)
    {
        for (const auto & stage : prepared_stages)
            emit_single_stage(stage);
        return;
    }

    emit_single_stage(prepared_stages.front());
    const ExpressionActionsSettings actions_settings(context);
    const size_t max_rows_in_set = query_settings[Setting::max_rows_in_set];
    const size_t max_bytes_in_set = query_settings[Setting::max_bytes_in_set];
    const size_t max_window_rows = settings.row_mask_set_union_source_rows;
    const size_t max_window_bytes = settings.row_mask_set_union_source_key_bytes;
    constexpr size_t max_header_columns = 4096;
    RowMaskWindow window(*this);
    for (size_t stage_idx = 1; stage_idx < prepared_stages.size();)
    {
        const Block & current_header = *plan.getCurrentHeader();
        if (current_header.columns() > max_header_columns
            || current_header.getIndexByName().size() != current_header.columns()
            || !hasExactNonConstColumn(current_header, RowExistsColumn::name, RowExistsColumn::type))
        {
            window.resetAndSkip(1);
            emit_single_stage(prepared_stages[stage_idx++]);
            continue;
        }

        window.extend(std::span(prepared_stages).subspan(stage_idx), current_header);
        if (window.size == window.groups.size())
        {
            /// No repeated group. Slide by one, so A,B,C,B with a two-group limit
            /// can still batch B,C,B. Recheck the suffix if the counter can shadow an input.
            const auto & counting = prepared_stages[stage_idx].affected_rows_counting;
            if (!window.size || (counting.needToCountUpdatedRows() && current_header.has(counting.updating_command_index_column_name)))
                window.resetAndSkip(1);
            else
                window.slide();
            emit_single_stage(prepared_stages[stage_idx++]);
            continue;
        }

        const size_t end = stage_idx + window.size;
        auto groups = window.collectGroups();
        window.resetAndSkip(window.size);
        VectorWithMemoryTracking<RowMaskActionsBatchStep::ActionWithCounter> batch_actions;
        batch_actions.reserve((end - stage_idx) * 2);
        Block simulated_header = current_header;
        for (size_t s = stage_idx; s < end; ++s)
        {
            const auto & stage = prepared_stages[s];
            const auto & chain_steps = stage.new_actions_chain->getSteps();
            for (size_t i = 0; i < chain_steps.size(); ++i)
            {
                auto dag = chain_steps[i]->getActions()->dag.clone();
                if (chain_steps[i]->getActions()->project_input)
                    dag.appendInputsForUnusedColumns(simulated_header);
                simulated_header = dag.clone().updateHeader(simulated_header);
                const bool attach = (i == 0 && stage.affected_rows_counting.needToCountUpdatedRows());
                batch_actions.push_back({std::move(dag), attach ? stage.affected_rows_counting.updating_command_index_column_name : String{}, attach ? stage.affected_rows_counting.counter : nullptr});
            }
            plan_sets(stage);
        }

        auto make_union = [window_groups = std::move(groups), and_fn = FunctionFactory::instance().get("and", context),
                           if_fn = FunctionFactory::instance().get("if", context), max_window_rows, max_window_bytes,
                           max_rows_in_set, max_bytes_in_set, max_temp = actions_settings.max_temporary_columns,
                           max_non_const = actions_settings.max_temporary_non_const_columns](const Block & in_hdr, const Block & out_hdr)
        {
            return buildRowMaskWindowUnionPlan(in_hdr, out_hdr, window_groups, and_fn, if_fn, max_window_rows, max_window_bytes, max_rows_in_set, max_bytes_in_set, max_temp, max_non_const);
        };
        plan.addStep(std::make_unique<RowMaskActionsBatchStep>(plan.getCurrentHeader(), std::move(batch_actions), actions_settings, std::move(make_union)));
        stage_idx = end;
    }
}

}
