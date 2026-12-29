#pragma once

#include <Core/Names.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

#include <boost/functional/hash.hpp>

#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB
{

class WriteBuffer;
struct CancellationBudget;
class IQueryPlanStep;
class JoinStep;
class QueryPlan;

struct RuntimeFilterInfo
{
    String pretty_name;
    String build_column_name;
    String build_table_name;
};

struct PrettyColumnName
{
    String expression;
    String annotation;

    PrettyColumnName() = default;

    explicit PrettyColumnName(String expression_)
        : expression(std::move(expression_)) {}

    PrettyColumnName(String expression_, String annotation_)
        : expression(std::move(expression_)), annotation(std::move(annotation_)) {}
};

/// The node and the precedence of its parent, which decides the parentheses: `a + b` in `f(a + b)` and in `(a + b) * c`.
using PrettyNodeCacheKey = std::pair<const ActionsDAG::Node *, int>;
using PrettyNodeCache = UnorderedMapWithMemoryTracking<PrettyNodeCacheKey, String, boost::hash<PrettyNodeCacheKey>>;
using PrettyColumnNameMap = UnorderedMapWithMemoryTracking<String, PrettyColumnName>;
using PrettyRuntimeFilterNameMap = UnorderedMapWithMemoryTracking<String, RuntimeFilterInfo>;
using PrettySetNameMap = UnorderedMapWithMemoryTracking<FutureSet::Hash, String, PreparedSets::Hashing>;

struct PrettyNames
{
    PrettyColumnNameMap pretty_names;
    PrettyRuntimeFilterNameMap runtime_filter_names;
};

/// The plan of the fragment that sends to a receive step of a cut plan, by receive step.
using FragmentInputs = UnorderedMapWithMemoryTracking<const IQueryPlanStep *, const QueryPlan *>;

/// Pretty column names are scoped per query plan: a child plan (e.g. a Merge sub-plan) is a separate
/// naming scope, so each plan in the tree gets its own column-name map keyed by the plan pointer.
/// Runtime-filter names are global ids and are shared across the tree (copied into every entry).
struct PrettyNamesPerPlan
{
    UnorderedMapWithMemoryTracking<const QueryPlan *, PrettyNames> names;
};

struct ExplainFormatSettings
{
    WriteBuffer & out;
    std::string header_prefix;
    std::string detail_prefix;
    /// The tree prefix of the plans drawn below the current step. Set only in the pretty form.
    std::string child_plan_prefix = {};
    /// The last `Output:` line of the plans below the current step. Starts with the columns of the step itself.
    std::string child_plan_output = {};
    size_t offset = 0;
    const size_t base_indent = 2;
    const char indent_char = ' ';
    const bool write_header = false;
    bool compact = false;
    bool pretty = false;
    bool compact_repeated_processor_chains = false;
    /// Set when the plan is rendered as part of EXPLAIN ANALYZE: steps can skip parts of their
    /// static description that the analyzed stats replace (e.g. the join estimation block).
    bool inside_explain_analyze = false;
    const PrettyColumnNameMap & pretty_names;
    const PrettyRuntimeFilterNameMap & runtime_filter_names;
};

namespace QueryPlanFormat
{
    /// Maximum length of one pretty sub-expression. Has the same meaning as `query_plan_max_step_description_length`,
    /// which is not passed here yet.
    constexpr size_t MAX_PRETTY_EXPRESSION_LENGTH = 1000;

    String trimColumnIdentifier(std::string_view name);
    void formatOutputColumns(const PrettyColumnNameMap & pretty_names, WriteBuffer & out, const IQueryPlanStep & step, const String & prefix);
    /// Prints the `Output:` line of a plan drawn below a step of another plan, unless it repeats `child_plan_output`.
    /// The compact form does not draw `Expression` steps, so this line is the only place for what they calculate.
    void formatChildPlanOutput(ExplainFormatSettings & parent_settings, const String & output);
    /// Input column lists of a join as metric groups, appended to its EXPLAIN ANALYZE report.
    VectorWithMemoryTracking<MetricGroup> collectJoinInputColumns(const JoinStep & step);
    /// The same input column lists rendered as text for EXPLAIN PLAN, in the format of the report groups.
    void formatJoinInputColumns(WriteBuffer & out, const JoinStep & step, const String & prefix);

    String formatNodePretty(
        const ActionsDAG::Node * node,
        const PrettyColumnNameMap & pretty_names,
        const PrettyRuntimeFilterNameMap & runtime_filter_names,
        PrettySetNameMap & subquery_set_names,
        PrettyNodeCache & cache,
        CancellationBudget & budget,
        size_t max_length,
        int parent_precedence = 0);
    String formatColumnPretty(const String & column_name, const UnorderedMapWithMemoryTracking<String, PrettyColumnName> & pretty_names);
    std::string_view getColumnAnnotation(const String & column_name, const ExplainFormatSettings & settings);

    /// `only_built_child_plans` keeps the walk from asking a step to build child plans it does not
    /// already hold, which would make precomputing the names change the work the query does. Rendering
    /// a whole plan wants those plans -- `explainPlan` descends into them -- and so passes false.
    PrettyNamesPerPlan buildPrettyNamesPerPlan(const QueryPlan & plan, bool only_built_child_plans);
    /// For the fragments of a cut plan, starting with the fragment that produces the result. The walk follows every
    /// receive step in `fragment_inputs` into the fragment that sends to it, so the fragments share one column naming
    /// scope (their child plans keep their own) and get the same names as the plan before the cut in plain `EXPLAIN`.
    PrettyNamesPerPlan buildPrettyNamesForFragments(const VectorWithMemoryTracking<const QueryPlan *> & fragment_plans, const FragmentInputs & fragment_inputs);
}

}
