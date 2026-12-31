#include <algorithm>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/DistributedExecutionFormats.h>
#include <memory>
#include <ranges>
#include <stack>
#include <unordered_map>

#include <Common/CurrentThread.h>
#include <Common/JSONBuilder.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <IO/Operators.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExplainedTensorFunctions.h>
#include <Processors/QueryPlan/Profiling/Capture/QueryPlanLogCapture.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>

#include <Processors/ConcatProcessor.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/Profiling/Analysis/AnalyzePlanStats.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <QueryPipeline/receiveExchangeStreams.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/DistributedPlanSets.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherSendStep.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/DistributedPlanLocalObject.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanVisitor.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/StreamInQueryResultCacheStep.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/ReadFromDistributedPlanSource.h>

#include <QueryPipeline/DistributedPlanExecutor.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Planner/Utils.h>

#include <fmt/ranges.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UTF8Helpers.h>

#include "config.h"

namespace ProfileEvents
{
    extern const Event QueryPlanOptimizeMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

const QueryPlan::Node * findNonSerializableStep(
    const QueryPlan::Node * root, const std::function<bool(const IQueryPlanStep &)> & ignore)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack;
    if (root)
        stack.push_back(root);
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (node->step && !node->step->isSerializable() && !(ignore && ignore(*node->step)))
            return node;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return nullptr;
}

namespace
{

/// A stage fragment is shipped to workers by serializing its query plan, so every step must support
/// serialization. Check up front (without serializing) so an unsupported plan fails early with a clear
/// message instead of late, mid-execution, with a generic error.
void assertFragmentSerializable(const QueryPlan & fragment, const String & stage_name)
{
    if (const auto * node = findNonSerializableStep(fragment.getRootNode()))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan cannot distribute this query: step '{}' in stage '{}' is not "
            "serializable for remote execution", node->step->getName(), stage_name);
}

}

SettingsChanges ExplainPlanOptions::toSettingsChanges() const
{
    SettingsChanges changes;
    changes.emplace_back("header", int(header));
    changes.emplace_back("description", int(description));
    changes.emplace_back("actions", int(actions));
    changes.emplace_back("indexes", int(indexes));
    changes.emplace_back("projections", int(projections));
    changes.emplace_back("sorting", int(sorting));
    changes.emplace_back("distributed", int(distributed));
    changes.emplace_back("input_headers", int(input_headers));
    changes.emplace_back("column_structure", int(column_structure));
    changes.emplace_back("pretty", int(pretty));
    changes.emplace_back("compact", int(compact));
    changes.emplace_back("estimates", int(estimates));

    return changes;
}

QueryPlan::QueryPlan() = default;
QueryPlan::~QueryPlan() = default;
QueryPlan::QueryPlan(QueryPlan &&) noexcept = default;
QueryPlan & QueryPlan::operator=(QueryPlan &&) = default; /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)

void QueryPlan::checkInitialized() const
{
    if (!isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryPlan was not initialized");
}

void QueryPlan::checkNotCompleted() const
{
    if (isCompleted())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryPlan was already completed");
}

bool QueryPlan::isCompleted() const
{
    return isInitialized() && !root->step->hasOutputHeader();
}

const SharedHeader & QueryPlan::getCurrentHeader() const
{
    checkInitialized();
    checkNotCompleted();
    return root->step->getOutputHeader();
}

void QueryPlan::unitePlans(QueryPlanStepPtr step, VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> plans)
{
    if (isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot unite plans because current QueryPlan is already initialized");

    const auto & inputs = step->getInputHeaders();
    size_t num_inputs = step->getInputHeaders().size();
    if (num_inputs != plans.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot unite QueryPlans using {} because step has different number of inputs. Has {} plans and {} inputs",
            step->getName(),
            plans.size(),
            num_inputs);

    for (size_t i = 0; i < num_inputs; ++i)
    {
        const auto & step_header = inputs[i];
        const auto & plan_header = plans[i]->getCurrentHeader();
        if (!blocksHaveEqualStructure(*step_header, *plan_header))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot unite QueryPlans using {} because it has incompatible header with plan {} plan header: {} step header: {}",
                step->getName(),
                plans[i]->root->step->getName(),
                plan_header->dumpStructure(),
                step_header->dumpStructure());
    }

    for (auto & plan : plans)
        nodes.splice(nodes.end(), std::move(plan->nodes));

    nodes.emplace_back(Node{.step = std::move(step)});
    root = &nodes.back();

    for (auto & plan : plans)
        root->children.emplace_back(plan->root);

    for (auto & plan : plans)
    {
        max_threads = std::max(max_threads, plan->max_threads);
        concurrency_control = concurrency_control || plan->concurrency_control;
        resources = std::move(plan->resources);
    }
}

void QueryPlan::addStep(QueryPlanStepPtr step)
{
    checkNotCompleted();

    size_t num_input_streams = step->getInputHeaders().size();

    if (num_input_streams == 0)
    {
        if (isInitialized())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot add step {} to QueryPlan because step has no inputs, but QueryPlan is already initialized",
                step->getName());

        nodes.emplace_back(Node{.step = std::move(step)});
        root = &nodes.back();
        return;
    }

    if (num_input_streams == 1)
    {
        if (!isInitialized())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot add step {} to QueryPlan because step has input, but QueryPlan is not initialized",
                step->getName());

        const auto & root_header = root->step->getOutputHeader();
        const auto & step_header = step->getInputHeaders().front();
        if (!blocksHaveEqualStructure(*root_header, *step_header))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot add step {} to QueryPlan because it has incompatible header with root step {} root header: {} step header: {}",
                step->getName(),
                root->step->getName(),
                root_header->dumpStructure(),
                step_header->dumpStructure());

        nodes.emplace_back(Node{.step = std::move(step), .children = {root}});
        root = &nodes.back();
        return;
    }

    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Cannot add step {} to QueryPlan because it has {} inputs but {} input expected",
        step->getName(),
        num_input_streams,
        isInitialized() ? 1 : 0);
}

QueryPipelineBuilderPtr QueryPlan::buildQueryPipeline(
    const QueryPlanOptimizationSettings & optimization_settings,
    const BuildQueryPipelineSettings & build_pipeline_settings,
    bool do_optimize,
    QueryPlanLogCapture * log_capture)
{
    checkInitialized();

    /// The universal decision point for `make_distributed_plan`:
    QueryPlanOptimizationSettings effective_settings = optimization_settings;
    applyDistributedPlanFallbackToLocal(effective_settings);

    if (do_optimize)
        optimize(effective_settings);

    if (effective_settings.make_distributed_plan)
        convertToDistributed(effective_settings);

    /// Read while the `ActionsDAG`s are still in the steps: building the pipeline below moves them
    /// into the `ExpressionActions`, and the names and the shape hash are derived from them. Only
    /// over the child plans the steps already hold, unlike `explainPlan`: asking a step to build one
    /// would make capturing the plan change the work the query does. If this throws, the plan is not
    /// captured, and the query runs on.
    PrettyNamesPerPlan pretty_names;
    if (log_capture)
    {
        try
        {
            pretty_names = QueryPlanFormat::buildPrettyNamesPerPlan(*this, /*only_built_child_plans=*/ true);
            log_capture->captureShapeHash(*this);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            log_capture = nullptr;
        }
    }

    struct Frame
    {
        Node * node = {};
        QueryPipelineBuilders pipelines = {};
    };

    QueryPipelineBuilderPtr last_pipeline;

    StackWithMemoryTracking<Frame> stack;
    stack.push(Frame{.node = root});

    while (!stack.empty())
    {
        auto & frame = stack.top();

        if (last_pipeline)
        {
            frame.pipelines.emplace_back(std::move(last_pipeline));
            last_pipeline = nullptr;
        }

        size_t next_child = frame.pipelines.size();
        if (next_child == frame.node->children.size())
        {
            bool limit_max_threads = frame.pipelines.empty();
            last_pipeline = frame.node->step->updatePipeline(std::move(frame.pipelines), build_pipeline_settings);

            if (limit_max_threads && max_threads)
                last_pipeline->limitMaxThreads(max_threads);

            for (const auto & processor : last_pipeline->getProcessors())
                if (!processor->getQueryPlanStep())
                    processor->setQueryPlanStep(frame.node->step.get());

            stack.pop();
        }
        else
            stack.push(Frame{.node = frame.node->children[next_child]});
    }

    last_pipeline->setProgressCallback(build_pipeline_settings.progress_callback);
    last_pipeline->setProcessListElement(build_pipeline_settings.process_list_element);
    last_pipeline->addResources(resources);
    last_pipeline->setConcurrencyControl(getConcurrencyControl());

    /// The last moment the plan is worth reading: the index analysis and the child plans built
    /// along the way exist now, and nothing after this needs the plan at all.
    ///
    /// The two readings are owned differently. The captured plan goes to the log capture, which the
    /// `Context` holds, because the query log still needs it once the pipeline is gone. The clocks
    /// and analyzers go to the pipeline, which is their only owner, so that they are freed with it.
    /// Both are made as the server's, so they do not take from the memory the query may use while it runs. The captured
    /// plan is released as the server's too. The profiler is not: its analyzers hold parts of the query, like its joins.
    if (log_capture)
    {
        /// Profiling is a diagnostic and does not get to fail a query that would otherwise run.
        ServerOwnedMemoryScope server_owned;
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

        try
        {
            const PlanWalk walk = PlanWalk::of(*this, /*only_built_child_plans=*/ true);
            chassert(!walk.has_step_without_index, "a step of a query was built outside of its thread group");

            /// An empty walk has nothing to key the plan by: see `PlanWalk`.
            if (walk.plan)
            {
                log_capture->capturePlanStructure(walk, pretty_names, optimization_settings.max_step_description_length);
                last_pipeline->setStepProfiler(std::make_shared<StepProfiler>(walk, log_capture->getCollected().work_intervals));
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            log_capture->dropCapturedPlan();
        }
    }

    return last_pipeline;
}

static void explainStep(const IQueryPlanStep & step, JSONBuilder::JSONMap & map, const ExplainPlanOptions & options)
{
    map.add("Node Type", step.getName());
    map.add("Node Id", step.getUniqID());

    if (options.step_hashes)
    {
        if (auto it = options.step_hashes->find(&step); it != options.step_hashes->end())
            map.add("Node Hash", fmt::format("{}", it->second));
    }

    if (options.exchange_ids)
    {
        if (auto it = options.exchange_ids->find(&step); it != options.exchange_ids->end())
            map.add("Exchange Id", it->second);
    }

    if (options.description)
    {
        const auto & description = step.getStepDescription();
        if (!description.empty())
            map.add("Description", description);
    }

    const auto dump_column = [](JSONBuilder::JSONArray & header_array, const ColumnWithTypeAndName & column)
    {
        auto column_map = std::make_unique<JSONBuilder::JSONMap>();
        column_map->add("Name", column.name);
        if (column.type)
            column_map->add("Type", column.type->getName());
        header_array.add(std::move(column_map));
    };

    if (options.header && step.hasOutputHeader())
    {
        auto header_array = std::make_unique<JSONBuilder::JSONArray>();

        for (const auto & output_column : *step.getOutputHeader())
            dump_column(*header_array, output_column);

        map.add("Header", std::move(header_array));
    }

    if (options.input_headers && !step.getInputHeaders().empty())
    {
        auto input_headers_array = std::make_unique<JSONBuilder::JSONArray>();

        for (const auto & input_header : step.getInputHeaders())
        {
            auto header_array = std::make_unique<JSONBuilder::JSONArray>();

            for (const auto & input_column : *input_header)
                dump_column(*header_array, input_column);

            input_headers_array->add(std::move(header_array));
        }

        map.add("Input Headers", std::move(input_headers_array));
    }

    if (options.actions)
    {
        step.describeActions(map);
#if USE_TENSOR_ENGINE
        if (const auto calls = getTensorEngineCalls(step); !calls.empty())
        {
            auto array = std::make_unique<JSONBuilder::JSONArray>();
            for (const auto & call : calls)
            {
                auto call_map = std::make_unique<JSONBuilder::JSONMap>();
                call_map->add("Result", call.name);
                call_map->add("Operators", call.operators);
                array->add(std::move(call_map));
            }
            map.add("Tensor Engine", std::move(array));
        }
#endif
    }

    if (options.indexes)
        step.describeIndexes(map);

    if (options.projections)
        step.describeProjections(map);
}

JSONBuilder::ItemPtr QueryPlan::explainPlanSteps(const ExplainPlanOptions & options) const
{
    checkInitialized();

    auto steps = std::make_unique<JSONBuilder::JSONArray>();

    /// Pre-order: the inputs of a node and then its nested plans are pushed in reverse, so they are popped in order.
    VectorWithMemoryTracking<const Node *> stack{root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        auto child_plans = node->step->getChildPlans(/*for_explain=*/ true);

        auto children = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto * child : node->children)
            children->add(child->step->getUniqID());
        for (const auto * child_plan : child_plans)
        {
            child_plan->checkInitialized();
            children->add(child_plan->getRootNode()->step->getUniqID());
        }

        auto step_map = std::make_unique<JSONBuilder::JSONMap>();
        explainStep(*node->step, *step_map, options);
        step_map->add("Children", std::move(children));
        steps->add(std::move(step_map));

        for (const auto * child_plan : child_plans | std::views::reverse)
            stack.push_back(child_plan->getRootNode());
        for (const auto * child : node->children | std::views::reverse)
            stack.push_back(child);
    }

    return steps;
}

JSONBuilder::ItemPtr QueryPlan::explainPlan(const ExplainPlanOptions & options) const
{
    checkInitialized();

    struct Frame
    {
        Node * node = {};
        size_t next_child = 0;
        std::unique_ptr<JSONBuilder::JSONMap> node_map = {};
        std::unique_ptr<JSONBuilder::JSONArray> children_array = {};
    };

    StackWithMemoryTracking<Frame> stack;
    stack.push(Frame{.node = root});

    std::unique_ptr<JSONBuilder::JSONMap> tree;

    while (!stack.empty())
    {
        auto & frame = stack.top();

        if (frame.next_child == 0)
        {
            if (!frame.node->children.empty())
                frame.children_array = std::make_unique<JSONBuilder::JSONArray>();

            frame.node_map = std::make_unique<JSONBuilder::JSONMap>();
            explainStep(*frame.node->step, *frame.node_map, options);
        }

        if (frame.next_child < frame.node->children.size())
        {
            stack.push(Frame{frame.node->children[frame.next_child]});
            ++frame.next_child;
        }
        else
        {
            auto child_plans = frame.node->step->getChildPlans(/*for_explain=*/ true);

            if (!frame.children_array && !child_plans.empty())
                frame.children_array = std::make_unique<JSONBuilder::JSONArray>();

            for (const auto & child_plan : child_plans)
                frame.children_array->add(child_plan->explainPlan(options));

            if (frame.children_array)
                frame.node_map->add("Plans", std::move(frame.children_array));

            tree.swap(frame.node_map);
            stack.pop();

            if (!stack.empty())
                stack.top().children_array->add(std::move(tree));
        }
    }

    return tree;
}

static void explainStep(
    IQueryPlanStep & step,
    const std::optional<CostEstimationInfo> & cost_estimation,
    IQueryPlanStep::FormatSettings & settings,
    const ExplainPlanOptions & options,
    size_t max_description_length,
    const AnalyzeStepsStats * steps_to_stats = nullptr)
{

    settings.out << settings.header_prefix << step.getName();

    auto description = step.getStepDescription();

    String pretty_description;
    if (settings.pretty)
    {
        pretty_description = QueryPlanFormat::trimColumnIdentifier(description);
        description = pretty_description;
    }

    String masked_description;
    if (options.mask_secrets && max_description_length && description.size() > max_description_length)
    {
        /// Masked before it is cut: the masking of the whole output does not find a cut secret.
        masked_description = description;
        maskExplainText(masked_description);
        description = masked_description;
    }
    if (max_description_length)
        description = description.substr(0, max_description_length);
    if (options.description && !description.empty())
        settings.out <<" (" << description << ')';

    if (options.step_hashes)
    {
        if (auto it = options.step_hashes->find(&step); it != options.step_hashes->end())
            settings.out << fmt::format(" hash={}", it->second);
    }

    if (options.estimates)
    {
        if (cost_estimation.has_value())
            settings.out << fmt::format(" (rows: ~{:.1f}, cost: {:.1f})", cost_estimation->rows, cost_estimation->cost);
        else
            settings.out << " (rows: <unknown>, cost: <unknown>)";
    }

    settings.out.write('\n');

    explainStepDetails(step, settings, options, steps_to_stats);
}

void explainStepDetails(
    IQueryPlanStep & step,
    ExplainFormatSettings & settings,
    const ExplainPlanOptions & options,
    const AnalyzeStepsStats * steps_to_stats)
{
    const auto & prefix = settings.detail_prefix;

    const auto dump_column = [&out = settings.out, dump_structure = options.column_structure](const ColumnWithTypeAndName & column)
    {
        if (dump_structure)
            column.dumpStructure(out);
        else
            column.dumpNameAndType(out);
    };

    if (options.header)
    {
        settings.out << prefix;

        if (!step.hasOutputHeader())
            settings.out << "No header";
        else if (!step.getOutputHeader())
            settings.out << "Empty header";
        else
        {
            settings.out << "Header: ";
            bool first = true;

            for (const auto & elem : *step.getOutputHeader())
            {
                if (!first)
                    settings.out << '\n' << prefix << "        ";

                first = false;
                dump_column(elem);
            }
        }
        settings.out.write('\n');
    }

    if (options.input_headers)
    {
        const std::string_view input_headers_title = "Input headers: ";
        const std::string_view input_header_indent = "               ";
        settings.out << prefix << input_headers_title;

        bool first_input_header = true;
        size_t input_header_index = 0;

        if (step.getInputHeaders().empty())
        {
            settings.out << "No input headers";
        }
        else
        {
            for (const auto & input_header : step.getInputHeaders())
            {
                if (!first_input_header)
                    settings.out << '\n' << prefix << input_header_indent;
                first_input_header = false;

                settings.out << fmt::format("#{}", input_header_index);
                ++input_header_index;

                if (input_header->empty())
                {
                    settings.out << " Empty header";
                    continue;
                }

                for (const auto & elem : *input_header)
                {
                    settings.out << '\n' << prefix << input_header_indent;
                    dump_column(elem);
                }
            }
        }
        settings.out.write('\n');
    }

    if (options.sorting)
    {
        if (const auto & sort_description = step.getSortDescription(); !sort_description.empty())
        {
            settings.out << prefix << "Sorting: ";
            dumpSortDescription(sort_description, settings);
            settings.out.write('\n');
        }
    }

    if (options.actions)
    {
        step.describeActions(settings);
#if USE_TENSOR_ENGINE
        for (const auto & call : getTensorEngineCalls(step))
        {
            /// The names can have large constants.
            constexpr size_t max_name_length = 200;
            String name = settings.pretty ? QueryPlanFormat::trimColumnIdentifier(call.name) : call.name;
            if (name.size() > max_name_length)
            {
                /// Masked before it is cut: the masking of the whole output does not find a cut secret.
                if (options.mask_secrets)
                    maskExplainText(name);
                name = name.substr(0, UTF8::computeBytesBeforeWidth(reinterpret_cast<const UInt8 *>(name.data()), name.size(), 0, max_name_length)) + "...";
            }
            settings.out << prefix << "Tensor Engine: " << name << '\n';
            settings.out << prefix << "  " << call.operators << '\n';
        }
#endif
    }

    if (options.indexes)
        step.describeIndexes(settings);

    if (options.projections)
        step.describeProjections(settings);

    if (options.distributed)
        step.describeDistributedPlan(settings, options);

    if (steps_to_stats)
        steps_to_stats->printStepStats(&step, settings.out, prefix, options.processors_profile);
}

std::string debugExplainStep(IQueryPlanStep & step)
{
    WriteBufferFromOwnString out;
    ExplainPlanOptions options{.actions = true};
    IQueryPlanStep::FormatSettings settings{.out = out, .header_prefix = "", .detail_prefix = "", .pretty_names = {}, .runtime_filter_names = {}};
    explainStep(step, std::nullopt, settings, options, 0);
    return out.str();
}

std::string debugExplainPlan(const QueryPlan & plan)
{
    WriteBufferFromOwnString out;
    ExplainPlanOptions options{.header = true, .actions = true};
    plan.explainPlan(out, options);
    return out.str();
}

namespace ExplainPlan
{
    struct Frame
    {
        QueryPlan::Node * node = {};
        size_t next_child = 0;
        bool is_description_printed = false;
        bool is_last_child = true;
    };
};

static void buildTreeOffset(
    const DequeWithMemoryTracking<ExplainPlan::Frame> & frames,
    const ExplainPlan::Frame & current,
    IQueryPlanStep::FormatSettings & settings_format,
    const std::string & parent_tree_prefix = "",
    bool is_last_child_plan = true)
{
    if (frames.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Frames stack for building tree offset cannot be empty");

    settings_format.header_prefix = parent_tree_prefix;
    settings_format.detail_prefix = parent_tree_prefix;

    bool has_children = !current.node->children.empty() || !current.node->step->getChildPlans(/*for_explain=*/ true).empty();

    if (frames.size() == 1)
    {
        if (!parent_tree_prefix.empty())
        {
            settings_format.header_prefix += is_last_child_plan ? "└──" : "├──";
            settings_format.detail_prefix += is_last_child_plan ? "   " : "│  ";
        }
        settings_format.detail_prefix += has_children ? "│  " : "   ";
        return;
    }

    if (!parent_tree_prefix.empty())
    {
        settings_format.header_prefix += is_last_child_plan ? "   " : "│  ";
        settings_format.detail_prefix += is_last_child_plan ? "   " : "│  ";
    }

    for (size_t i = 0; i < frames.size() - 2; ++i)
    {
        const auto & segment = frames[i + 1].is_last_child ? "   " : "│  ";
        settings_format.header_prefix += segment;
        settings_format.detail_prefix += segment;
    }

    settings_format.header_prefix += current.is_last_child ? "└──" : "├──";
    settings_format.detail_prefix += current.is_last_child ? "   " : "│  ";
    settings_format.detail_prefix += has_children ? "│  " : "   ";
}

static void buildIndentOffset(const DequeWithMemoryTracking<ExplainPlan::Frame> & frames, IQueryPlanStep::FormatSettings & settings_format, size_t indent_offset)
{
    settings_format.offset = (frames.size() - 1 + indent_offset) * settings_format.base_indent;
    settings_format.header_prefix = std::string(settings_format.offset, settings_format.indent_char);
    settings_format.detail_prefix = settings_format.header_prefix;
}

void QueryPlan::explainPlan(
    WriteBuffer & buffer,
    const ExplainPlanOptions & options,
    size_t offset,
    size_t max_description_length,
    const PrettyNamesPerPlan * precomputed_pretty_names,
    const std::string & parent_tree_prefix,
    bool is_last_child_plan,
    AnalyzeStepsStats * steps_to_stats) const
{
    checkInitialized();

    PrettyNames empty_pretty_names;

    /// Pretty rendering uses per-plan scoped name maps (see PrettyNamesPerPlan). Callers that must build
    /// names before the plan is consumed (EXPLAIN ANALYZE) pass a prebuilt registry; otherwise build it
    /// here for this plan's whole subtree, so self-contained renders such as distributed child plans
    /// (ReadFromRemote::describeDistributedPlan) don't fall back to empty names.
    PrettyNamesPerPlan local_pretty_names;
    if (options.pretty && !precomputed_pretty_names)
    {
        local_pretty_names = QueryPlanFormat::buildPrettyNamesPerPlan(*this, /*only_built_child_plans=*/ false);
        precomputed_pretty_names = &local_pretty_names;
    }

    /// Pick the map scoped to this exact plan; child and distributed plans look up their own entry.
    const PrettyNames * plan_pretty_names = nullptr;
    if (precomputed_pretty_names)
    {
        if (auto it = precomputed_pretty_names->names.find(this); it != precomputed_pretty_names->names.end())
            plan_pretty_names = &it->second;
    }

    IQueryPlanStep::FormatSettings settings{
        .out = buffer,
        .header_prefix = "",
        .detail_prefix = "",
        .write_header = options.header,
        .compact = options.compact,
        .pretty = options.pretty,
        .inside_explain_analyze = steps_to_stats != nullptr,
        .pretty_names = plan_pretty_names ? plan_pretty_names->pretty_names : empty_pretty_names.pretty_names,
        .runtime_filter_names = plan_pretty_names ? plan_pretty_names->runtime_filter_names : empty_pretty_names.runtime_filter_names
    };

    auto skip_expressions = [&](Node * node) -> Node * {
        if (steps_to_stats)
            return node;

        while (options.actions && settings.compact && node->step->getName() == "Expression" && !node->children.empty())
        {
#if USE_TENSOR_ENGINE
            if (!getTensorEngineCalls(*node->step).empty())
                break;
#endif
            node = node->children[0];
        }
        return node;
    };

    DequeWithMemoryTracking<ExplainPlan::Frame> stack;

    if (settings.pretty && parent_tree_prefix.empty())
    {
        QueryPlanFormat::formatOutputColumns(settings.pretty_names, settings.out, *root->step, settings.header_prefix);
        settings.out << '\n';
    }

    /// Skip the expression steps if we are in the compact mode
    auto * first_node = skip_expressions(root);

    stack.push_back(ExplainPlan::Frame{
        .node = first_node,
    });

    while (!stack.empty())
    {
        auto & frame = stack.back();

        if (!frame.is_description_printed)
        {
            if (options.pretty)
                buildTreeOffset(stack, frame, settings, parent_tree_prefix, is_last_child_plan);
            else
                buildIndentOffset(stack, settings, offset);

            explainStep(*frame.node->step, frame.node->cost_estimation, settings, options, max_description_length, steps_to_stats);
            frame.is_description_printed = true;
        }

        if (frame.next_child < frame.node->children.size())
        {
            size_t child_idx = frame.next_child;

            bool has_child_plans_below = !frame.node->step->getChildPlans(/*for_explain=*/ true).empty();
            bool is_last = (frame.next_child + 1) == (frame.node->children.size()) && !has_child_plans_below;
            /// Skip the expression steps if we are in the compact mode
            auto * next_node = skip_expressions(frame.node->children[child_idx]);

            stack.push_back(ExplainPlan::Frame{
                .node = next_node,
                .is_last_child = is_last,
            });
            ++frame.next_child;
        }
        else
        {
            auto child_plans = frame.node->step->getChildPlans(/*for_explain=*/ true);

            std::string base_prefix;
            if (options.pretty && !child_plans.empty())
            {
                if (!parent_tree_prefix.empty())
                    base_prefix += is_last_child_plan ? "   " : "│  ";
                for (size_t i = 0; i < stack.size() - 1; ++i)
                    base_prefix += stack[i + 1].is_last_child ? "   " : "│  ";
                base_prefix = parent_tree_prefix + base_prefix;
            }

            size_t plan_idx = 0;

            for (const auto & child_plan : child_plans)
            {
                bool is_last_plan = (plan_idx + 1 == child_plans.size());
                child_plan->explainPlan(buffer, options, offset + stack.size(),
                                        max_description_length, precomputed_pretty_names, base_prefix, is_last_plan, steps_to_stats);
                ++plan_idx;
            }

            stack.pop_back();
        }
    }
}

static void explainPipelineStep(IQueryPlanStep & step, IQueryPlanStep::FormatSettings & settings, bool distributed)
{
    settings.out << String(settings.offset, settings.indent_char) << "(" << step.getName() << ")\n";

    size_t current_offset = settings.offset;
    step.describePipeline(settings);
    if (current_offset == settings.offset)
        settings.offset += settings.base_indent;

    if (distributed)
        step.describeDistributedPipeline(settings, distributed);
}

void QueryPlan::explainPipeline(WriteBuffer & buffer, const ExplainPipelineOptions & options) const
{
    checkInitialized();

    IQueryPlanStep::FormatSettings settings{
        .out = buffer,
        .header_prefix = "",
        .detail_prefix = "",
        .write_header = options.header,
        .compact_repeated_processor_chains = options.compact_repeated_processor_chains,
        .pretty_names = {},
        .runtime_filter_names = {}
    };

    struct Frame
    {
        Node * node = {};
        size_t offset = 0;
        bool is_description_printed = false;
        size_t next_child = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    stack.push(Frame{.node = root});

    while (!stack.empty())
    {
        auto & frame = stack.top();

        if (!frame.is_description_printed)
        {
            settings.offset = frame.offset;
            explainPipelineStep(*frame.node->step, settings, options.distributed);
            frame.offset = settings.offset;
            frame.is_description_printed = true;
        }

        if (frame.next_child < frame.node->children.size())
        {
            stack.push(Frame{frame.node->children[frame.next_child], frame.offset});
            ++frame.next_child;
        }
        else
            stack.pop();
    }
}


namespace QueryPlanOptimizations
{

std::optional<PreformattedMessage> getReasonPlanUnsupportedForRemoteExecution(const QueryPlan::Node & root);
bool planContainsLogicalExchange(const QueryPlan::Node & root);
bool planContainsDistributedPlanTaskStep(const QueryPlan::Node & root);
DistributedQueryPlan
makeDistributedPlan(QueryPlan::Nodes nodes, QueryPlan::Node * root, const QueryPlanOptimizationSettings & optimization_settings);
std::optional<PreformattedMessage>
getReasonPlanCannotBeDistributed(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings);
void validateDistributedPlanBucketCounts(const QueryPlanOptimizationSettings & optimization_settings);
}


/// A distributed read buckets the part, and `ReadFromMergeTree::serialize` rejects a bucketed read
/// served from a projection; the implicit count/minmax projection would also be counted once per
/// bucket and multiply the result. Turn projection rewrites off so such a read is never built.
/// Call this only after the decision on whether the plan is distributed: a plan that fell back to
/// local execution keeps the projection settings the query asked for and runs the ordinary local
/// plan, projections included.
static void disableProjectionsForDistributedPlan(QueryPlanOptimizationSettings & settings)
{
    settings.optimize_projection = false;
    settings.optimize_use_implicit_projections = false;
    settings.force_use_projection = false;
    settings.force_projection_name = {};
}


/// Drop every `StreamInQueryResultCacheStep` from the plan. The step buffers the rows passing through
/// it into a `QueryResultCacheWriter`, which is node-local state without a serialized representation,
/// so a fragment carrying it cannot be shipped to a worker. It is a pass-through, so removing it only
/// means the subquery result is not written to the cache - which is what a distributed query did
/// before the step was allowed into the plan at all. The step is kept when the plan takes the local
/// fallback in `applyDistributedPlanFallbackToLocal`: nothing is serialized there, and the cache works as usual.
/// It is removed as soon as the plan is accepted for distributed execution, before `QueryPlan::optimize`:
/// the Cascades optimizer clones every step of the plan, and this step cannot be cloned.
static void removeQueryResultCacheWriteSteps(QueryPlan::Node *& root)
{
    while (typeid_cast<const StreamInQueryResultCacheStep *>(root->step.get()))
        root = root->children.front();

    VectorWithMemoryTracking<QueryPlan::Node *> stack = {root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        for (auto *& child : node->children)
        {
            while (typeid_cast<const StreamInQueryResultCacheStep *>(child->step.get()))
                child = child->children.front();
            stack.push_back(child);
        }
    }
}

bool QueryPlan::applyDistributedPlanFallbackToLocal(QueryPlanOptimizationSettings & settings)
{
    if (!settings.make_distributed_plan)
        return false;

    /// A decision recorded on this object is only re-applied to the given settings, never
    /// re-verified: the caller may construct fresh settings for every call, i.e.: ReadFromMerge.
    if (distributed_plan_decision == DistributedPlanDecision::FellBack)
    {
        settings.make_distributed_plan = false;
        return true;
    }
    /// Logical exchanges mark an accepted decision made on another object (e.g. a deserialized
    /// fragment).
    if (distributed_plan_decision == DistributedPlanDecision::Distributed
        || QueryPlanOptimizations::planContainsLogicalExchange(*root))
        return false;

    /// A bad bucket-count setting is a user error and throws regardless of the fallback setting.
    /// It goes before the plan check because `tryMakeDistributed*` sizes exchange fan-outs and
    /// read-bucket vectors from the raw values.
    QueryPlanOptimizations::validateDistributedPlanBucketCounts(settings);

    /// Only a task of a distributed plan has these steps. A plan from a client can hold them, and they cannot be distributed again.
    if (QueryPlanOptimizations::planContainsDistributedPlanTaskStep(*root))
        throwMissingDistributedPlanTaskLookup();

    const auto reason = QueryPlanOptimizations::getReasonPlanCannotBeDistributed(*root, settings);
    if (!reason.has_value())
    {
        distributed_plan_decision = DistributedPlanDecision::Distributed;
        /// The plan will be split into fragments, so no cache write step may stay in it.
        removeQueryResultCacheWriteSteps(root);
        return false;
    }

    /// A plan built outside of a query (e.g. a TTL subquery at table load) is not the user's query, so it always runs locally.
    if (!settings.distributed_plan_fallback_to_local_execution && CurrentThread::tryGetQueryContext())
        throw Exception(*reason, ErrorCodes::SUPPORT_IS_DISABLED);

    LOG_INFO(
        getLogger("makeDistributedPlan"), "Cannot make a distributed query plan, falling back to local execution: {}", reason->text);
    settings.make_distributed_plan = false;
    distributed_plan_decision = DistributedPlanDecision::FellBack;
    distributed_plan_fallback_reason = reason->text;
    for (const auto & context : resources.distributed_plan_decision_contexts)
        context->setSetting("make_distributed_plan", false);
    return true;
}

void QueryPlan::takeContextsFrom(const QueryPlan & kept_aside_plan)
{
    for (const auto & context : kept_aside_plan.resources.interpreter_context)
        addInterpreterContext(context);
    for (const auto & context : kept_aside_plan.resources.distributed_plan_decision_contexts)
        addDistributedPlanDecisionContext(context);
}


bool QueryPlan::tryMoveRootFilterToPrewhere()
{
    return QueryPlanOptimizations::tryMoveFilterToPrewhere(*root, nodes);
}

void QueryPlan::optimize(const QueryPlanOptimizationSettings & optimization_settings)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::QueryPlanOptimizeMicroseconds);

    QueryPlanOptimizationSettings effective_settings = optimization_settings;

    if (effective_settings.make_distributed_plan)
        disableProjectionsForDistributedPlan(effective_settings);

    /// optimization need to be applied before "mergeExpressions" optimization
    /// it removes redundant sorting steps, but keep underlying expressions,
    /// so "mergeExpressions" optimization handles them afterwards
    if (effective_settings.remove_redundant_sorting)
        QueryPlanOptimizations::tryRemoveRedundantSorting(root);

    QueryPlanOptimizations::optimizeTreeFirstPass(effective_settings, *root, nodes, *this);
    QueryPlanOptimizations::optimizeTreeSecondPass(effective_settings, *root, nodes, *this);

    /// Defer set/CTE expansion: a distributed plan builds the sets on the initiator and ships
    /// their values with the worker tasks, so the non-serializable `CreatingSetsStep` expansion
    /// must not reach the fragment cut. `convertToDistributed` adds the sets back to the
    /// initiator plan (or to the collapsed plan when it becomes a single local stage).
    if (effective_settings.make_distributed_plan)
        return;

    /// `addStepsToBuildSets` is invoked before `resolveMaterializingCTEs` so
    /// that `DelayedCreatingSetsStep::makePlansForSets` (and any synchronous
    /// `buildSetInplace` / `buildOrderedSetInplace` it triggers via the
    /// recursive `plan->optimize`) can materialize a referenced CTE through
    /// the safety-net `DelayedMaterializingCTEsStep` planted by
    /// `forceMaterializeCTE` before the outer `DelayedMaterializingCTEsStep`
    /// in this plan is claimed. `resolveMaterializingCTEs` then only
    /// materializes the CTEs that were not already materialized inplace.
    if (effective_settings.build_sets)
        QueryPlanOptimizations::addStepsToBuildSets(effective_settings, *this, *root, nodes);
    if (effective_settings.materialize_ctes)
        QueryPlanOptimizations::resolveMaterializingCTEs(effective_settings, *this, *root, nodes);
}


DistributedPlanCut QueryPlan::cutIntoDistributedPlan(const QueryPlanOptimizationSettings & optimization_settings)
{
    /// A non-serializable step found here
    /// means either a caller skipped the call to `applyDistributedPlanFallbackToLocal`  or an optimization pass created the step after
    /// the plan was accepted. Neither may silently fall back, so abort the plan.
    if (auto reason = QueryPlanOptimizations::getReasonPlanUnsupportedForRemoteExecution(*root); reason.has_value())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan error: plan became unsupported for distributed execution after optimization: {}.",
            reason->text);
    if (const auto & used = optimization_settings.distributed_plan_local_object)
        if (const auto entry = used->get())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "make_distributed_plan error: the query resolved {} {} of the initiator after the plan was accepted for distributed execution.",
                DistributedPlanLocalObject::kindName(entry->kind), entry->name);

    /// The plan is really split into fragments, so no cache write step may survive into one. The steps
    /// are normally removed already when the plan is accepted in `applyDistributedPlanFallbackToLocal`.
    removeQueryResultCacheWriteSteps(root);

    DistributedPlanCut cut;

    /// Take the IN-subquery sets out of the plan before it is split into fragments, so the
    /// fragments never carry their placeholder steps; `convertToDistributed` adds the sets back.
    cut.delayed_sets = extractSetsForDistributedPlan(root);

    cut.result_header = root->step->getOutputHeader();

    QueryPlan::Nodes old_nodes = std::move(nodes);
    QueryPlan::Node * old_root = root;
    root = nullptr;
    cut.distributed_plan = QueryPlanOptimizations::makeDistributedPlan(std::move(old_nodes), old_root, optimization_settings);
    auto & distributed_plan = cut.distributed_plan;

    for (const auto & stage : distributed_plan.stages)
    {
        auto format_dependencies = [&]
        {
            Strings dependencies;
            if (auto it = distributed_plan.stage_depends_on.find(stage.first); it != distributed_plan.stage_depends_on.end())
                for (const auto & [dependency, exchange] : it->second)
                    dependencies.push_back(fmt::format("{} ({})", dependency, exchange));
            return fmt::format("{}", fmt::join(dependencies, ", "));
        };
        LOG_TEST(getLogger("optimize"), "Distributed stage: '{}' depends on: [{}] plan:\n{}",
            stage.first, format_dependencies(), dumpQueryPlan(stage.second.query_plan_fragment));
    }

    auto & main_stage = distributed_plan.stages["main"];

    /// The main stage produces the final result, so the exchange takes its id. It is not cut from
    /// a logical exchange step, so `exchange_step_name` stays empty.
    cut.final_result_exchange = ExchangeDescription
    {
        .name = "final_result",
        .id = main_stage.id,
        .kind = optimization_settings.distributed_plan_force_exchange_kind == "Persisted" ? ExchangeDescription::Kind::Persisted : ExchangeDescription::Kind::Streaming,
        .source_bucket_count = 1,
        .destination_bucket_count = 1,
        .exchange_step_name = {},
        .keys = {},
        .sort_description = {},
    };
    const auto & final_result_exchange = cut.final_result_exchange;
    auto result_stream_id = ExchangeStreamId(final_result_exchange.name, 0, 0);

    /// Add a step that writes the result of the main stage to the file
    if (!main_stage.query_plan_fragment.isCompleted())
    {
        main_stage.query_plan_fragment.addStep(std::make_unique<GatherSendStep>(cut.result_header, final_result_exchange.name));
        main_stage.tasks.front().output_exchange_streams.emplace_back(result_stream_id);
        distributed_plan.exchange_descriptions[final_result_exchange.name] = final_result_exchange;
        distributed_plan.final_result_stream_name = result_stream_id.toString();
    }

    /// Fail early (before execution) if any fragment contains a step that cannot be serialized
    /// for remote execution, instead of throwing late from serializeQueryPlan.
    for (const auto & [stage_name, stage] : distributed_plan.stages)
        assertFragmentSerializable(stage.query_plan_fragment, stage_name);

    return cut;
}

void QueryPlan::convertToDistributed(const QueryPlanOptimizationSettings & optimization_settings)
{
    auto [distributed_plan, final_result_exchange, result_header, delayed_sets] = cutIntoDistributedPlan(optimization_settings);
    auto result_stream_id = ExchangeStreamId(final_result_exchange.name, 0, 0);

    {
        /// Collect the list of all temporary files
        Strings all_temporary_files_for_cleanup;
        for (const auto & stage : distributed_plan.stages)
        {
            for (const auto & task : stage.second.tasks)
            {
                for (const auto & stream_id : task.output_exchange_streams)
                {
                    if (distributed_plan.exchange_descriptions.at(stream_id.exchange_id).kind == ExchangeDescription::Kind::Persisted)
                        all_temporary_files_for_cleanup.push_back(stream_id.toString());
                }
            }
        }

        ContextPtr context = optimization_settings.distributed_plan_query_context.lock();
        if (!context)
            context = CurrentThread::tryGetQueryContext();
        chassert(context);
        /// The query's single decision on where the plan runs. Every consumer below derives from it,
        /// directly or from `task_to_host_map` being null, so none of them re-reads the setting from
        /// the ambient context, which a subquery-scoped SETTINGS clause can leave disagreeing.
        const bool execute_locally = optimization_settings.distributed_plan_execute_locally;
        /// Local execution runs every task in-process and needs no worker hosts; constructing
        /// TaskToHostMap would require a configured worker cluster and fail on a plain single server.
        TaskToHostMapPtr task_to_host_map = execute_locally
            ? nullptr
            : std::make_shared<TaskToHostMap>(distributed_plan, context);

        /// Generate random unique id for the query
        /// We cannot use query_id from the context because user can put any string there and it might be not unique
        UUID unique_query_id = UUIDHelpers::generateV4();

        /// Shared by the source driving the plan and the source reading the result, so the client gets
        /// the failure that stopped the query and not one it caused.
        auto cancellation = std::make_shared<DistributedQueryCancellation>();

        /// Make plan stub that reads from the executor that executes the distributed plan
        /// Read before the plan moves into its source.
        const DistributedExecutionFormatsVersion result_formats = getDistributedExecutionFormats(distributed_plan.formats_version);
        Pipe run_distributed_plan(std::make_shared<ReadFromDistributedPlanSource>(
            result_header, unique_query_id, std::move(distributed_plan), task_to_host_map, context, cancellation,
            context->getProcessListElement()));
        Pipes pipes;
        pipes.emplace_back(std::move(run_distributed_plan));

        auto [object_storage, object_storage_path] = getObjectStorageForTemporaryFiles(toString(unique_query_id), context);

        /// TODO: do this only if final_result_exchange is persisted
        auto temporary_files = createTemporaryFilesLookup(
            object_storage, object_storage_path, {result_stream_id.toString()}, {});

        ExchangeDescriptions exchange_descriptions;
        exchange_descriptions[final_result_exchange.name] = final_result_exchange;
        auto exchange_lookup = createExchangeLookup(
            toString(unique_query_id),
            exchange_descriptions,
            task_to_host_map ? ExchangeStreamSources{task_to_host_map->getExchangeStreamSourceHosts()} : ExchangeStreamSources{},
            temporary_files,
            result_formats,
            context,
            execute_locally,
            cancellation);

        /// The result must keep the order the main task sends it in (an `ORDER BY` result arrives
        /// sorted), so it stays on one stream: the source hands its packets to one deserializer behind
        /// it, and reading overlaps with deserializing. An exchange kind without a deserializer keeps
        /// its plain-row source.
        auto lazily_create_result_reader
            = [result_header, exchange_lookup, result_stream_id, exchange_name = final_result_exchange.name, context]() -> QueryPipelineBuilder
        {
            BuildQueryPipelineSettings settings(context);
            settings.exchange_lookup = exchange_lookup;
            VectorWithMemoryTracking<ExchangeStreamId> stream_ids;
            stream_ids.push_back(result_stream_id);
            auto builder = receiveExchangeStreams(
                result_header, exchange_name, stream_ids, settings, /*spread_over_max_threads=*/ false, /*advisory=*/ false);
            /// An in-memory exchange source emits zero-row chunks as scheduling ticks while
            /// waiting for data; drop them so they do not reach the client as empty `Data` packets.
            builder.addSimpleTransform([](const SharedHeader & header) { return makeSkipZeroRowChunksTransform(header); });
            return builder;
        };
        pipes.emplace_back(createDelayedPipe(result_header, lazily_create_result_reader, false, false));

        Pipe inputs = Pipe::unitePipes(std::move(pipes));
        /// For streaming exchange we start both inputs in parallel to let the main task send back the result to the initiator.
        /// In case of persisted exchange use ConcatProcessor to first execute the whole distributed plan and after that read the result from the file.
        if (final_result_exchange.kind == ExchangeDescription::Kind::Persisted)
            inputs.addTransform(std::make_shared<ConcatProcessor>(inputs.getSharedHeader(), inputs.numOutputPorts()));
        else
        {
            /// The driving source outputs no rows, so a single output keeps the order of the result.
            inputs.resize(1);
        }

        /// Plan stub that will be used if distributed plan is enabled
        QueryPlan read_from_distributed;

        read_from_distributed.addStep(std::make_unique<ReadFromPreparedSource>(std::move(inputs)));

        /// Preserve original table locks and storage holders across the move-assign
        /// so the final pipeline keeps the tables referenced by serialized fragments alive.
        QueryPlanResourceHolder preserved_resources = std::move(resources);
        *this = std::move(read_from_distributed);
        resources = std::move(preserved_resources);

        /// Sets that planning did not build (e.g. an `IN` whose result is used as a value) are
        /// added here and expanded the ordinary way, so this pipeline builds them before the
        /// distributed source sends the worker tasks with their values. The cache is skipped:
        /// a cached set has no values.
        bool has_sets_to_build = false;
        for (const auto & future_set : delayed_sets)
            has_sets_to_build |= future_set && !future_set->get();
        if (has_sets_to_build && optimization_settings.build_sets)
        {
            for (const auto & future_set : delayed_sets)
                if (future_set)
                    future_set->prepareForDistributedPlan(context);

            addStep(std::make_unique<DelayedCreatingSetsStep>(
                getCurrentHeader(),
                std::move(delayed_sets),
                optimization_settings.network_transfer_limits,
                /*prepared_sets_cache_=*/nullptr));

            /// The build plans execute on the initiator: expand them with local settings, so a
            /// source that was not converted, and any sets nested inside it, expand locally.
            QueryPlanOptimizationSettings sets_expansion_settings = optimization_settings;
            sets_expansion_settings.prepared_sets_cache = nullptr;
            sets_expansion_settings.make_distributed_plan = false;
            QueryPlanOptimizations::addStepsToBuildSets(sets_expansion_settings, *this, *root, nodes);
        }

        /// In-memory exchanges (execute_locally) must outlive the executor: the result reader drains
        /// final_result after the driver has finished. Remove them when the pipeline resources go away.
        resources.custom_resources.emplace_back(makeInMemoryExchangesCleaner(toString(unique_query_id)));

        /// Add temporary files cleaner to the resources so that all temporary files are removed after the pipeline is executed
        if (final_result_exchange.kind == ExchangeDescription::Kind::Persisted)
            all_temporary_files_for_cleanup.push_back(result_stream_id.toString());

        /// Local execution keeps every exchange in memory and writes no temporary files.
        if (object_storage && !execute_locally)
        {
            auto temporary_files_cleaner = makeTemporaryFilesCleaner(object_storage, object_storage_path, all_temporary_files_for_cleanup);
            resources.custom_resources.emplace_back(std::move(temporary_files_cleaner));
        }
    }
}

void QueryPlan::explainEstimate(MutableColumns & columns) const
{
    checkInitialized();

    struct EstimateCounters
    {
        std::string database_name;
        std::string table_name;
        UInt64 parts = 0;
        UInt64 rows = 0;
        UInt64 marks = 0;
    };

    using CountersPtr = std::shared_ptr<EstimateCounters>;
    UnorderedMapWithMemoryTracking<std::string, CountersPtr> counters;
    using processNodeFuncType = std::function<void(const Node * node)>;
    processNodeFuncType process_node = [&counters, &process_node] (const Node * node)
    {
        if (!node)
            return;
        if (const auto * step = dynamic_cast<ReadFromMergeTree*>(node->step.get()))
        {
            const auto & id = step->getStorageID();
            auto key = id.database_name + "." + id.table_name;
            auto it = counters.find(key);
            if (it == counters.end())
            {
                it = counters.insert({key, std::make_shared<EstimateCounters>(id.database_name, id.table_name)}).first;
            }
            it->second->parts += step->getSelectedParts();
            it->second->rows += step->getSelectedRows();
            it->second->marks += step->getSelectedMarks();
        }
        for (const auto * child : node->children)
            process_node(child);
    };
    process_node(root);

    for (const auto & counter : counters)
    {
        size_t index = 0;
        const auto & database_name = counter.second->database_name;
        const auto & table_name = counter.second->table_name;
        columns[index]->insertData(database_name.c_str(), database_name.size());
        ++index;
        columns[index]->insertData(table_name.c_str(), table_name.size());
        ++index;
        columns[index]->insert(counter.second->parts);
        ++index;
        columns[index]->insert(counter.second->rows);
        ++index;
        columns[index]->insert(counter.second->marks);
        ++index;
    }
}

QueryPlan QueryPlan::extractSubplan(Node * root, Nodes & nodes, const QueryPlan & source_plan)
{
    auto new_plan = extractSubplan(root, nodes);

    /// The subplan may be executed after `source_plan` has been consumed into a pipeline, so it must keep the same
    /// execution limits and hold the same table locks, storage holders and interpreter contexts.
    /// append copies the shared handles, so ownership is only shared, never moved out of the source.
    new_plan.max_threads = source_plan.max_threads;
    new_plan.concurrency_control = source_plan.concurrency_control;
    new_plan.resources.append(source_plan.resources);

    return new_plan;
}

QueryPlan QueryPlan::extractSubplan(Node * root, Nodes & nodes)
{
    UnorderedSetWithMemoryTracking<Node *> used;
    StackWithMemoryTracking<Node *> stack;

    stack.push(root);
    used.insert(root);
    while (!stack.empty())
    {
        const auto * node = stack.top();
        stack.pop();

        for (auto * child : node->children)
        {
            used.insert(child);
            stack.push(child);
        }
    }

    QueryPlan new_plan;
    new_plan.root = root;

    auto it = nodes.begin();
    while (it != nodes.end())
    {
        auto curr = it;
        ++it;

        if (used.contains(&*curr))
            new_plan.nodes.splice(new_plan.nodes.end(), nodes, curr);
    }

    return new_plan;
}

std::pair<QueryPlan::Nodes, QueryPlanResourceHolder> QueryPlan::detachNodesAndResources(QueryPlan && plan)
{
    return {std::move(plan.nodes), std::move(plan.resources)};
}

QueryPlan QueryPlan::extractSubplan(Node * subplan_root)
{
    UnorderedSetWithMemoryTracking<Node *> used;
    StackWithMemoryTracking<Node *> stack;

    stack.push(subplan_root);
    used.insert(subplan_root);
    while (!stack.empty())
    {
        const auto * node = stack.top();
        stack.pop();

        for (auto * child : node->children)
        {
            used.insert(child);
            stack.push(child);
        }
    }

    QueryPlan new_plan;
    new_plan.root = subplan_root;

    auto it = nodes.begin();
    while (it != nodes.end())
    {
        auto curr = it;
        ++it;

        if (used.contains(&*curr))
            new_plan.nodes.splice(new_plan.nodes.end(), nodes, curr);
    }

    /// A subplan extracted from this plan inherits the same execution limits and resource holder.
    /// The splice above moves only the node tree; without this the extracted subplan would run with the
    /// default thread fan-out and no concurrency control instead of this plan's caps. append copies the
    /// shared handles, so ownership is only shared, never moved out of this plan.
    new_plan.max_threads = max_threads;
    new_plan.concurrency_control = concurrency_control;
    new_plan.resources.append(resources);

    return new_plan;
}

void QueryPlan::cloneInplace(Node * node_to_replace, Node * subplan_root)
{
    cloneSubplanAndReplace(node_to_replace, subplan_root, nodes);
}

QueryPlan QueryPlan::clone() const
{
    QueryPlan result;
    result.nodes.emplace_back(Node{ .step = {}, .children = {} });
    auto * current_subplan_copy_root = &result.nodes.back();

    result.cloneInplace(current_subplan_copy_root, root);
    result.root = current_subplan_copy_root;

    /// Preserve the plan-level execution limits. They are not part of the node tree, so cloneInplace
    /// does not copy them; without this a cloned plan runs with the default thread fan-out and no
    /// concurrency control instead of the caps the source plan carries.
    result.max_threads = max_threads;
    result.concurrency_control = concurrency_control;

    /// Preserve the resource holder (storage holders, table locks, interpreter contexts, etc.).
    /// These keep the objects a cloned plan reads (e.g. MergeTree parts in the direct-join lookup
    /// path) alive for as long as the clone lives. append copies the shared handles, so ownership is
    /// only ever shared, never moved out of the source: strictly a lifetime extension for the clone.
    result.resources.append(resources);

    return result;
}

QueryPlan QueryPlan::cloneSubtree(Node * subplan_root)
{
    QueryPlan result;
    result.nodes.emplace_back(Node{ .step = {}, .children = {} });
    auto * subplan_copy_root = &result.nodes.back();

    result.cloneInplace(subplan_copy_root, subplan_root);
    result.root = subplan_copy_root;

    return result;
}

QueryPlan QueryPlan::cloneSubtree(Node * subplan_root, const QueryPlan & source_plan)
{
    auto result = cloneSubtree(subplan_root);
    result.max_threads = source_plan.max_threads;
    result.concurrency_control = source_plan.concurrency_control;
    result.resources.append(source_plan.resources);
    return result;
}

QueryPlan QueryPlan::cloneSubtreeForShipping(Node * subplan_root, const QueryPlan & source_plan)
{
    QueryPlan result;
    result.nodes.emplace_back(Node{ .step = {}, .children = {} });
    auto * subplan_copy_root = &result.nodes.back();

    /// Serialization skips the delayed steps, see `QueryPlan::serialize`. `BuildRuntimeFilterStep` does nothing on the receiver,
    /// because it is sent without its key.
    const auto skip_steps = [](const Node & node)
    {
        return typeid_cast<const DelayedCreatingSetsStep *>(node.step.get())
            || typeid_cast<const DelayedMaterializingCTEsStep *>(node.step.get())
            || typeid_cast<const BuildRuntimeFilterStep *>(node.step.get());
    };
    cloneSubplanAndReplace(subplan_copy_root, subplan_root, result.nodes, skip_steps);

    /// So the conditions on these filters would pass every row there. The receiver adds its own runtime filters.
    for (auto & node : result.nodes)
    {
        auto * filter_step = typeid_cast<FilterStep *>(node.step.get());
        if (!filter_step || !filter_step->removeJoinRuntimeFilterConditions())
            continue;

        /// There is nothing to filter by, but the step can still compute columns.
        auto actions = filter_step->takeExpressionWithoutFilter();
        if (filter_step->removesFilterColumn())
            actions.dag.removeUnusedActions(false);
        auto expression_step = std::make_unique<ExpressionStep>(filter_step->getInputHeaders().front(), std::move(actions));
        expression_step->setStepDescription(*filter_step);
        node.step = std::move(expression_step);
    }

    result.root = subplan_copy_root;
    result.max_threads = source_plan.max_threads;
    result.concurrency_control = source_plan.concurrency_control;
    result.resources.append(source_plan.resources);
    return result;
}

void QueryPlan::cloneSubplanAndReplace(
    Node * node_to_replace, Node * subplan_root, Nodes & nodes, const std::function<bool(const Node &)> & skip_node_predicate)
{
    if (!subplan_root)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot clone subplan in place because subplan root is null");

    const auto skip_nodes = [&](Node * node)
    {
        while (skip_node_predicate && node->children.size() == 1 && skip_node_predicate(*node))
            node = node->children.front();
        return node;
    };

    subplan_root = skip_nodes(subplan_root);

    struct Frame
    {
        Node * node;
        Node * clone;
        VectorWithMemoryTracking<Node *> children = {};
    };

    UnorderedMapWithMemoryTracking<const Node *, Node *> original_to_clone;
    VectorWithMemoryTracking<CommonSubplanReferenceStep *> cloned_references;

    VectorWithMemoryTracking<Frame> nodes_to_process{ Frame{ .node = subplan_root, .clone = node_to_replace } };

    while (!nodes_to_process.empty())
    {
        auto & frame = nodes_to_process.back();
        if (frame.children.size() == frame.node->children.size())
        {
            /// A `DelayedCreatingSetsStep` holding sets cannot be part of a cloned plan: its clone is
            /// shallow, so both copies would claim the same one-shot `FutureSetFromSubquery::source`,
            /// only the first claimant would get a builder, and the set the other copy reads would
            /// stay unbuilt. A step whose sets were detached is inert and clones fine.
            if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(frame.node->step.get());
                delayed && !delayed->getSets().empty())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED, "Cannot clone a plan holding a {} step with sets", delayed->getName());

            frame.clone->step = frame.node->step->clone();
            frame.clone->children = std::move(frame.children);

            original_to_clone[frame.node] = frame.clone;
            if (auto * subplan_reference = typeid_cast<CommonSubplanReferenceStep *>(frame.clone->step.get()))
                cloned_references.push_back(subplan_reference);

            nodes_to_process.pop_back();
        }
        else
        {
            size_t next_child = frame.children.size();
            auto * child = skip_nodes(frame.node->children[next_child]);

            nodes.emplace_back(Node{ .step = {} });
            nodes.back().children.reserve(child->children.size());
            auto * child_clone = &nodes.back();

            frame.children.push_back(child_clone);

            nodes_to_process.push_back(Frame{ .node = child, .clone = child_clone });
        }
    }

    /// A cloned CommonSubplanReferenceStep must reference the clone of its subplan root whenever the root
    /// belongs to the cloned subplan. Keeping the original pointer would tie the two plans together:
    /// the in-memory buffer optimization rewrites the *referenced* node's step
    /// (see useMemoryBufferForCommonSubplanResult), so optimizing one plan would mutate the other one,
    /// and the consumer would end up in a different pipeline than its producer.
    /// A reference to a node outside of the cloned subplan is left as is.
    for (auto * subplan_reference : cloned_references)
    {
        auto it = original_to_clone.find(subplan_reference->getSubplanReferenceRoot());
        if (it != original_to_clone.end())
            subplan_reference->setSubplanReferenceRoot(it->second);
    }
}


void QueryPlan::replaceNodeWithPlan(Node * node, QueryPlan plan)
{
    chassert(nodes.end() != std::find_if(cbegin(nodes), cend(nodes), [node](const Node & n) { return n.step == node->step; }));

    SharedHeader expected_header;
    if (node->step)
        expected_header = node->step->getOutputHeader();

    replaceNodeWithPlan(node, std::move(plan), std::move(expected_header));
}

void QueryPlan::replaceNodeWithPlan(Node * node, QueryPlan plan, SharedHeader expected_header)
{
    if (expected_header)
    {
        const auto & plan_header = plan.getCurrentHeader();

        if (!blocksHaveEqualStructure(*expected_header, *plan_header))
        {
            auto converting_dag = ActionsDAG::makeConvertingActions(
                plan_header->getColumnsWithTypeAndName(),
                expected_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                nullptr);

            auto expression = std::make_unique<ExpressionStep>(plan_header, std::move(converting_dag));
            plan.addStep(std::move(expression));
        }
    }

    nodes.splice(nodes.end(), std::move(plan.nodes));

    node->step = std::move(plan.getRootNode()->step);
    node->children = std::move(plan.getRootNode()->children);

    max_threads = std::max(max_threads, plan.max_threads);
    concurrency_control = concurrency_control || plan.concurrency_control;
    resources = std::move(plan.resources);
}

}
