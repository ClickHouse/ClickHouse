#include <Storages/MergeTree/extractStringRangeFilters.h>

#include <Columns/ColumnConst.h>
#include <Core/Range.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/TopKThresholdTracker.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/StringUtils.h>

#include <atomic>
#include <mutex>

namespace DB
{

namespace
{

/// Treats the string column as a single-column key so `KeyCondition` can test a granule's bounds.
class KeyConditionStringRangeFilter final : public IStringRangeFilter
{
public:
    KeyConditionStringRangeFilter(const ActionsDAGWithInversionPushDown & filter_dag, const ContextPtr & context, const NameAndTypePair & column)
        : condition(filter_dag, context, {column.name}, makeKeyExpression(column, context),
            /* single_point_ = */ false, /* skip_analysis_ = */ false, /* require_ready_sets_ = */ true)
        , key_types{column.type}
    {
    }

    /// Returns whether the condition can reject a range at all.
    [[nodiscard]] bool isUseful() const { return !condition.alwaysUnknownOrTrue(); }

    [[nodiscard]] bool rejects(std::string_view low, std::string_view high, bool high_is_prefix) const override
    {
        return !condition.checkInHyperrectangle({makeRange(low, high, high_is_prefix)}, key_types).can_be_true;
    }

private:
    static ExpressionActionsPtr makeKeyExpression(const NameAndTypePair & column, const ContextPtr & context)
    {
        ActionsDAG dag;
        dag.getOutputs().push_back(&dag.addInput(column.name, column.type));
        return std::make_shared<ExpressionActions>(std::move(dag), ExpressionActionsSettings(context));
    }

    static Range makeRange(std::string_view low, std::string_view high, bool high_is_prefix)
    {
        if (!high_is_prefix)
            return Range(String(low), true, String(high), true);

        /// An upper prefix of `ab` gives the exclusive bound `ac`. A prefix consisting entirely
        /// of `0xff` has no successor, so the range is open on the right.
        String end = firstStringThatIsGreaterThanAllStringsWithPrefix(String(high));
        return end.empty() ? Range::createLeftBounded(String(low), true) : Range(String(low), true, end, false);
    }

    KeyCondition condition;
    DataTypes key_types;
};

class TopKStringRangeFilter final : public IStringRangeFilter
{
public:
    explicit TopKStringRangeFilter(TopKThresholdTrackerPtr tracker_) : tracker(std::move(tracker_)) {}

    [[nodiscard]] bool rejects(std::string_view low, std::string_view high, bool high_is_prefix) const override
    {
        if (!tracker->isSet())
            return false;

        const Field threshold_field = tracker->getValue();
        const std::string_view threshold = threshold_field.safeGet<String>();

        /// An ascending sort needs no value greater than the threshold.
        if (tracker->getDirection() > 0)
            return low > threshold;

        /// For a descending sort, a truncated upper bound excludes the granule only when its prefix
        /// is strictly smaller. A prefix of `abc` excludes the granule at threshold `abd`. At `abcd`
        /// the granule could still contain `abcz`.
        return high < (high_is_prefix ? threshold.substr(0, high.size()) : threshold);
    }

private:
    TopKThresholdTrackerPtr tracker;
};

/// The first reader that sees the completed runtime filters builds the condition on their exact keys.
class JoinRuntimeStringRangeFilter final : public IStringRangeFilter
{
public:
    JoinRuntimeStringRangeFilter(RuntimeFilterIndexAnalysisDescriptors descriptors, RuntimeFilterLookupPtr lookup, const ContextPtr & context_)
        : column(descriptors.front().getKeyNode().result_name, make_intrusive<DataTypeString>())
        , predicate(std::move(descriptors), std::move(lookup), context_)
        , context(context_)
    {
    }

    [[nodiscard]] bool rejects(std::string_view low, std::string_view high, bool high_is_prefix) const override
    {
        const auto * built_condition = getCondition();
        return built_condition && built_condition->rejects(low, high, high_is_prefix);
    }

private:
    /// Returns `nullptr` until the build completes or if none of the filters retained exact keys.
    const KeyConditionStringRangeFilter * getCondition() const
    {
        if (is_built.load(std::memory_order_acquire))
            return condition.get();

        std::lock_guard lock(mutex);
        if (is_built.load(std::memory_order_relaxed))
            return condition.get();

        const auto predicate_dag = predicate.tryGet();
        if (!predicate_dag)
            return nullptr;

        if (*predicate_dag)
        {
            const ActionsDAGWithInversionPushDown filter_dag((*predicate_dag)->getOutputs().front(), context, /* boolean_context = */ true);
            auto built_condition = std::make_unique<KeyConditionStringRangeFilter>(filter_dag, context, column);
            if (built_condition->isUseful())
                condition = std::move(built_condition);
        }
        is_built.store(true, std::memory_order_release);
        return condition.get();
    }

    const NameAndTypePair column;
    const RuntimeFilterPruningPredicate predicate;
    const ContextPtr context;

    mutable std::mutex mutex;
    mutable std::atomic<bool> is_built = false;
    mutable std::unique_ptr<KeyConditionStringRangeFilter> condition;
};

}

std::optional<StringSizePredicate> extractStringSizePredicate(const ActionsDAG::Node & comparison, const ActionsDAG::Node & input)
{
    using Type = ActionsDAG::ActionType;
    if (comparison.type != Type::FUNCTION || comparison.children.size() != 2)
        return {};
    bool reversed = comparison.children[1]->getWithoutAlias() == &input;
    if (!reversed && comparison.children[0]->getWithoutAlias() != &input)
        return {};
    const auto * literal = comparison.children[reversed ? 0 : 1]->getWithoutAlias();
    if (literal->type != Type::COLUMN || !literal->column || !WhichDataType(literal->result_type).isNativeUInt())
        return {};
    UInt64 threshold = literal->column->getUInt(0);
    const auto & name = comparison.function_base->getName();
    bool equality = name == "equals" || name == "notEquals";
    if (!equality)
    {
        /// Normalize to the split between lengths below the threshold and all others.
        /// Both `s.size > 5` and `s.size <= 5` split at 6. The original function supplies polarity.
        bool above = name == "greater" || name == "lessOrEquals";
        bool below = name == "less" || name == "greaterOrEquals";
        if (!above && !below)
            return {};
        if (above != reversed)
        {
            if (threshold == std::numeric_limits<UInt64>::max())
                return {};
            ++threshold;
        }
        if (!threshold)
            return {};
    }
    bool inverted = equality ? name == "notEquals" : (name == "less" || name == "lessOrEquals") != reversed;
    return StringSizePredicate{threshold, equality, inverted};
}

StringSizePredicates extractStringSizePredicates(const ActionsDAG & actions)
{
    using Type = ActionsDAG::ActionType;
    StringSizePredicates predicates;
    for (const auto * input : actions.getInputs())
    {
        if (!input->result_name.ends_with(".size") || !isUInt64(input->result_type))
            continue;

        /// Aliases can hide a second use, for example `SELECT length(s) AS n, n > 10`.
        if (std::ranges::any_of(actions.getOutputs(), [&](const auto * node) { return node->getWithoutAlias() == input; }))
            continue;
        const ActionsDAG::Node * comparison = nullptr;
        for (const auto & node : actions.getNodes())
        {
            if (node.type == Type::ALIAS
                || !std::ranges::any_of(node.children, [&](const auto * child) { return child->getWithoutAlias() == input; }))
                continue;
            if (comparison)
            {
                comparison = nullptr;
                break;
            }
            comparison = &node;
        }
        if (!comparison)
            continue;
        if (auto predicate = extractStringSizePredicate(*comparison, *input))
            predicates.emplace(input->result_name, *predicate);
    }
    return predicates;
}

StringRangeFilterPtr makeTopKStringRangeFilter(TopKThresholdTrackerPtr tracker)
{
    return std::make_shared<TopKStringRangeFilter>(std::move(tracker));
}

StringRangeFilterPtr makeJoinRuntimeStringRangeFilter(
    RuntimeFilterIndexAnalysisDescriptors descriptors, RuntimeFilterLookupPtr lookup, const ContextPtr & context)
{
    return std::make_shared<JoinRuntimeStringRangeFilter>(std::move(descriptors), std::move(lookup), context);
}

StringRangeFilters extractStringRangeFilters(const ActionsDAG & filter_dag, const String & filter_column_name, const ContextPtr & context)
{
    StringRangeFilters filters;
    const auto * predicate = filter_dag.tryFindInOutputs(filter_column_name);
    if (!predicate)
        return filters;

    const ActionsDAGWithInversionPushDown predicate_dag(predicate, context, /* boolean_context = */ true);
    for (const auto * input : filter_dag.getInputs())
    {
        if (!isString(input->result_type))
            continue;

        auto filter = std::make_shared<KeyConditionStringRangeFilter>(predicate_dag, context, NameAndTypePair(input->result_name, input->result_type));
        if (filter->isUseful())
            filters[input->result_name].push_back(std::move(filter));
    }
    return filters;
}

}
