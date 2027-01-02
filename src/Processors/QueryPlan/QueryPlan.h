#pragma once

#include <Core/Block_fwd.h>
#include <Core/DistributedExecutionFormats.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Core/QueryPlanSerializationCapabilities.h>
#include <Core/Field.h>
#include <QueryPipeline/SizeLimits.h>
#include <Interpreters/Context_fwd.h>
#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/RuntimeFilterGeometry.h>
#include <Processors/QueryPlan/WorkerPayload.h>
#include <Parsers/IAST_fwd.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>

#include <Core/UUID.h>

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <unordered_map>
#include <vector>

#include <IO/WriteBufferFromString.h>

namespace DB
{

struct StorageLimits;
using StorageLimitsList = ListWithMemoryTracking<StorageLimits>;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class AnalyzeStepsStats;
struct ExplainFormatSettings;

struct PrettyNames;
struct PrettyNamesPerPlan;

class IQueryPlanStep;
using QueryPlanStepPtr = std::unique_ptr<IQueryPlanStep>;

class QueryPipelineBuilder;
using QueryPipelineBuilderPtr = std::unique_ptr<QueryPipelineBuilder>;

class ReadBuffer;
class WriteBuffer;

class QueryPlan;
using QueryPlanPtr = std::unique_ptr<QueryPlan>;
using QueryPlanPtrs = VectorWithMemoryTracking<QueryPlanPtr>;

class Pipe;

struct QueryPlanOptimizationSettings;
struct BuildQueryPipelineSettings;

class ColumnSet;
namespace JSONBuilder
{
    class IItem;
    using ItemPtr = std::unique_ptr<IItem>;
}

struct QueryPlanAndSets;
struct SerializedSetsRegistry;
struct DeserializedSetsRegistry;

class SettingsChanges;

/// The id of the exchange that each send and receive step writes to or reads from.
using MapStepToExchangeIds = UnorderedMapWithMemoryTracking<const IQueryPlanStep *, UInt32>;

/// Options from EXPLAIN queries based on plan.
class QueryPlanLogCapture;

struct ExplainPlanOptions
{
    /// Add output header to step.
    bool header = false;
    /// Add description of step.
    bool description = true;
    /// Add detailed information about step actions.
    bool actions = false;
    /// Add information about indexes actions.
    bool indexes = false;
    /// Add information about projections.
    bool projections = false;
    /// Add information about sorting
    bool sorting = false;
    /// Show remote plans for distributed query.
    bool distributed = false;
    /// Print a plan executed by stateless workers (`make_distributed_plan`) as one plan per query fragment,
    /// followed by the exchanges between the fragments.
    /// Not sent to remote shards by `toSettingsChanges`, because it cannot be combined with `distributed`.
    bool fragments = false;
    /// Draw a plan executed by stateless workers as boxes: one box per step, a frame per query fragment, and the
    /// exchanges as edges between the fragments. Not sent to remote shards by `toSettingsChanges`, like `fragments`.
    bool tree = false;
    /// Set by `EXPLAIN` when the user may not see secrets: the text it cuts or wraps is masked first, because the masking
    /// of the whole output does not find a cut or wrapped secret.
    bool mask_secrets = false;
    /// Add input headers to step.
    bool input_headers = false;
    /// Print structure of columns instead of just their names and types.
    bool column_structure = false;
    /// Hide expression steps and detailed action info
    bool compact = false;
    /// Print query plan with pretty formatting
    bool pretty = false;
    /// Show estimates
    bool estimates = false;
    /// For EXPLAIN ANALYZE: print the per-processor elapsed time distribution (min/median/max/sum).
    bool processors_profile = false;
    /// For EXPLAIN ANALYZE: make joins do the extra per-row bookkeeping needed for the matched
    /// Off by default because the work lands in the probe loop and creates biases in time and parallelism
    /// durin colleciton
    bool matches = false;
    /// Collect per-processor work intervals during execution to report per-step and per-branch wall time.
    /// Gives access to more elaborative time metrics, affects the performance of a query
    bool time = false;
    /// When set, each step is annotated with the hash of the plan node it belongs to. Nothing in a
    /// plan carries these - they come from `calculateHashTableCacheKeys` - so a caller holding them
    /// can hand them over and have the tree `EXPLAIN` already prints do the laying out. Keyed by
    /// step rather than by node so this header does not have to know about `QueryPlan::Node`.
    const UnorderedMapWithMemoryTracking<const IQueryPlanStep *, UInt64> * step_hashes = nullptr;
    /// When set, the JSON output adds `Exchange Id` to each send and receive step in the map: the id of the exchange it
    /// writes to or reads from. Set by `EXPLAIN PLAN fragments = 1, json = 1` (see `explainAsFragmentsJSON`).
    const MapStepToExchangeIds * exchange_ids = nullptr;

    [[nodiscard]] SettingsChanges toSettingsChanges() const;
};
struct DistributedQueryPlan;
struct DistributedPlanCut;

struct CostEstimationInfo
{
    Float64 cost = 0.0;
    Float64 rows = 0.0;
};

/// A tree of query steps.
/// The goal of QueryPlan is to build QueryPipeline.
/// QueryPlan let delay pipeline creation which is helpful for pipeline-level optimizations.
class QueryPlan
{
public:
    QueryPlan();
    ~QueryPlan();
    QueryPlan(QueryPlan &&) noexcept;
    /// Not noexcept: move-assignment appends the QueryPlanResourceHolder, which allocates and can
    /// throw. The move constructor stays noexcept because it steals the holder instead of appending.
    QueryPlan & operator=(QueryPlan &&); /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)

    void unitePlans(QueryPlanStepPtr step, QueryPlanPtrs plans);
    void addStep(QueryPlanStepPtr step);

    bool isInitialized() const { return root != nullptr; } /// Tree is not empty
    bool isCompleted() const; /// Tree is not empty and root hasOutputStream()
    const SharedHeader & getCurrentHeader() const; /// Checks that (isInitialized() && !isCompleted())

    /// Writes the plan with the version and the format of `choice`. Use `chooseQueryPlanSerialization` to choose them for a
    /// peer.
    void serialize(WriteBuffer & out, QueryPlanSerializationChoice choice = {}) const;
    /// Serialization for a distributed-plan worker task: every subquery set ships as its built
    /// values (a `TupleValues` record bounded by `sets_transfer_limits`), and a set without
    /// complete values is an error, because a `SubqueryPlan` record would make every task re-run
    /// the subquery.
    void serializeForDistributedTask(WriteBuffer & out, QueryPlanSerializationVersion version, const SizeLimits & sets_transfer_limits) const;
    /// `external_data`: the plan is from an untrusted source, e.g. a client, so a step header mismatch is `INCORRECT_DATA`,
    /// not `LOGICAL_ERROR`.
    static QueryPlanAndSets deserialize(
        ReadBuffer & in, const ContextPtr & context, size_t max_type_complexity, bool skip_data = false, bool external_data = false);
    static QueryPlan makeSets(QueryPlanAndSets plan_and_sets, const ContextPtr & context);

    static void serializeReadySets(SerializedSetsRegistry & registry, WriteBuffer & out);
    static void deserializeAndMakeSets(DeserializedSetsRegistry & registry, ReadBuffer & in, const ContextPtr & context);

    /// Serializes the query plan and store the result
    void ensureSerialized(QueryPlanSerializationChoice choice = {}) const;

    /// The version and the format of the data that `ensureSerialized` stored.
    QueryPlanSerializationChoice getSerializedChoice() const;

    /// Get cached serialized data
    std::string_view getSerializedData() const;

    /// Check if already serialized
    bool isSerialized() const;

    /// Storage identities that `resolveStorages` must observe, keyed by `(database, table)`.
    /// Used by the query plan cache: the entry is validated against a set of resolved storages
    /// *before* the plan is deserialized, and resolution then looks the same names up again. When
    /// this map is passed, every resolved leaf must match the identity recorded here, so a plan can
    /// never execute against a storage that was not validated (e.g. an `Atomic` `DROP`/`CREATE` in
    /// between). See `materializeCachedQueryPlan`.
    /// The UUID alone cannot see a same-UUID in-place change (`ALTER TABLE ... MODIFY COLUMN`,
    /// `ALTER ROW POLICY`) landing between validation and resolution, so the identity also carries
    /// the semantics fingerprint the caller proved (see `computeQueryPlanCacheSemanticsFingerprint`),
    /// which resolution re-checks against the snapshot the read is actually bound to.
    struct ExpectedStorageIdentity
    {
        UUID uuid = UUIDHelpers::Nil;
        UInt64 semantics_fingerprint = 0;
    };
    using ExpectedStorageIdentities = MapWithMemoryTracking<std::pair<String, String>, ExpectedStorageIdentity>;

    /// `enclosing_storage_limits` are the limits of the query that executes the plan, added in front
    /// of the limits of each resolved read, like the planner does for the reads of a subquery. The
    /// reads are resolved at `QueryProcessingStage::FetchColumns`, which does not carry the limits
    /// checked only by the initiator of a query (`min_execution_speed`, `min_execution_speed_bytes`),
    /// so a caller that executes the plan as the complete query must pass them here.
    void resolveStorages(
        const ContextPtr & context,
        const ExpectedStorageIdentities * expected_identities = nullptr,
        const StorageLimitsList * enclosing_storage_limits = nullptr);

    /// Optimizes the query. With `make_distributed_plan` set, the plan must have been accepted by
    /// `applyDistributedPlanFallbackToLocal` first (`buildQueryPipeline` does it), because set and CTE
    /// expansion is then left to `convertToDistributed`; a plan that skipped the decision keeps its
    /// `Delayed*` placeholder steps and fails with a logical error when the pipeline is built.
    void optimize(const QueryPlanOptimizationSettings & optimization_settings);

    /// Makes the filter at the root of the plan the `PREWHERE` of the table that the plan reads, if that table can execute it.
    bool tryMoveRootFilterToPrewhere();

    /// Converts the original plan to distributed plan and replaces the original plan with a plan that
    /// contains a step that executes the distributed plan and a step that receives the result.
    void convertToDistributed(const QueryPlanOptimizationSettings & optimization_settings);

    /// The first part of `convertToDistributed`: checks that the optimized plan can still be distributed,
    /// takes the `IN`-subquery sets out of it, cuts it into the stages of a distributed plan, and adds the
    /// `final_result` exchange to the `main` stage.
    DistributedPlanCut cutIntoDistributedPlan(const QueryPlanOptimizationSettings & optimization_settings);

    /// The single decision function for `make_distributed_plan`. When this plan cannot be
    /// distributed: throws under `distributed_plan_fallback_to_local_execution = 0`, otherwise
    /// logs, flips `settings.make_distributed_plan` to false and returns true. The plan is
    /// verified at most once and the outcome is recorded in `distributed_plan_decision`.
    bool applyDistributedPlanFallbackToLocal(QueryPlanOptimizationSettings & settings);

    /// True once `applyDistributedPlanFallbackToLocal` accepted this plan for distributed execution.
    bool staysDistributed() const { return distributed_plan_decision == DistributedPlanDecision::Distributed; }

    /// True once `applyDistributedPlanFallbackToLocal` rejected this plan, which then runs locally.
    bool didFallBackToLocal() const { return distributed_plan_decision == DistributedPlanDecision::FellBack; }

    /// Why `applyDistributedPlanFallbackToLocal` rejected this plan; empty unless `didFallBackToLocal`.
    const String & getDistributedPlanFallbackReason() const { return distributed_plan_fallback_reason; }

    /// `log_capture` is passed only by the caller whose plan is the query's own; the nested builds
    /// of subqueries and of child plans pass nothing, so only one plan per query is ever captured.
    QueryPipelineBuilderPtr buildQueryPipeline(
        const QueryPlanOptimizationSettings & optimization_settings,
        const BuildQueryPipelineSettings & build_pipeline_settings,
        bool do_optimize=true,
        QueryPlanLogCapture * log_capture = nullptr);

    struct ExplainPipelineOptions
    {
        /// Show header of output ports.
        bool header = false;
        /// Show remote pipelines for distributed query.
        bool distributed = false;
        /// Compact repeated processor chains.
        bool compact_repeated_processor_chains = false;
    };

    JSONBuilder::ItemPtr explainPlan(const ExplainPlanOptions & options) const;
    /// The steps of `explainPlan` as a flat array in pre-order, the root first. Instead of `Plans`, each step has `Children`:
    /// the `Node Id` of its inputs in input order, then of the roots of its nested plans (`IQueryPlanStep::getChildPlans`),
    /// whose steps follow in the same array.
    JSONBuilder::ItemPtr explainPlanSteps(const ExplainPlanOptions & options) const;

    void explainPlan(
        WriteBuffer & buffer,
        const ExplainPlanOptions & options,
        size_t offset = 0,
        size_t max_description_length = 0,
        const PrettyNamesPerPlan * precomputed_pretty_names = nullptr,
        const std::string & parent_tree_prefix = "",
        bool is_last_child_plan = true,
        AnalyzeStepsStats * steps_to_stats = nullptr) const;

    void explainPipeline(WriteBuffer & buffer, const ExplainPipelineOptions & options) const;
    void explainEstimate(MutableColumns & columns) const;

    /// Do not allow to change the table while the pipeline alive.
    void addTableLock(TableLockHolder lock) { resources.table_locks.emplace_back(std::move(lock)); }
    void addInterpreterContext(std::shared_ptr<const Context> context) { resources.interpreter_context.emplace_back(std::move(context)); }
    auto getInterpretersContexts() const { return resources.interpreter_context; }
    /// Registers a context that `applyDistributedPlanFallbackToLocal` sets `make_distributed_plan = 0` on
    /// when this plan falls back (see `QueryPlanResourceHolder::distributed_plan_decision_contexts`).
    void addDistributedPlanDecisionContext(ContextMutablePtr context)
    {
        resources.distributed_plan_decision_contexts.emplace_back(std::move(context));
    }
    /// Copies the interpreter and decision contexts of a plan that is kept aside instead of being united
    /// into this one (set sources, materialized CTEs, correlated subqueries), so they stay alive and
    /// follow this plan's distributed-plan decision.
    void takeContextsFrom(const QueryPlan & kept_aside_plan);
    /// Shares all the resources of a plan that is kept aside, including its table locks.
    void takeResourcesFrom(const QueryPlan & kept_aside_plan) { resources.append(kept_aside_plan.resources); }
    void addStorageHolder(StoragePtr storage) { resources.storage_holders.emplace_back(std::move(storage)); }

    void addResources(QueryPlanResourceHolder resources_) { resources = std::move(resources_); }

    /// Set upper limit for the recommend number of threads. Will be applied to the newly-created pipelines.
    /// TODO: make it in a better way.
    void setMaxThreads(size_t max_threads_) { max_threads = max_threads_; }
    size_t getMaxThreads() const { return max_threads; }

    void setConcurrencyControl(bool concurrency_control_) { concurrency_control = concurrency_control_; }
    bool getConcurrencyControl() const { return concurrency_control; }

    /// Tree node. Step and it's children.
    struct Node
    {
        QueryPlanStepPtr step;
        VectorWithMemoryTracking<Node *> children = {};
        std::optional<CostEstimationInfo> cost_estimation = std::nullopt;
    };

    using Nodes = ListWithMemoryTracking<Node>;

    /// Extract subplan from plan from the root node.
    /// The root node and all the children will be removed from the nodes.
    /// The subplan holds no resources: use this overload for a fragment that is put back into the plan
    /// that owns `nodes` (e.g. by `replaceNodeWithPlan`), which already holds them.
    static QueryPlan extractSubplan(Node * root, Nodes & nodes);
    /// The same, but the subplan also inherits the execution limits and the resources of `source_plan`,
    /// the plan that owns `nodes`. Use it for a subplan that is executed on its own, possibly after
    /// `source_plan` has been consumed into a pipeline. Do not use it for a fragment that is put back into
    /// `source_plan`: that would append the resources of `source_plan` to itself again.
    static QueryPlan extractSubplan(Node * root, Nodes & nodes, const QueryPlan & source_plan);

    Node * getRootNode() const { return root; }
    void replaceRootNode(Node * new_root) { root = new_root; }
    static std::pair<Nodes, QueryPlanResourceHolder> detachNodesAndResources(QueryPlan && plan);
    void replaceNodeWithPlan(Node * node, QueryPlan plan);
    void replaceNodeWithPlan(Node * node, QueryPlan plan, SharedHeader expected_header);

    QueryPlan extractSubplan(Node * subplan_root);
    void cloneInplace(Node * node_to_replace, Node * subplan_root);
    QueryPlan clone() const;

    /// Clone the subtree rooted at `subplan_root` (which may belong to another plan) into a new,
    /// standalone plan. Unlike building a plan with `addStep`, this preserves branching subtrees
    /// (multiple sources / multi-input steps).
    static QueryPlan cloneSubtree(Node * subplan_root);

    /// Same as above, preserving the execution limits and resources from the plan that owns the subtree.
    static QueryPlan cloneSubtree(Node * subplan_root, const QueryPlan & source_plan);

    /// A copy of the subtree that is only serialized, never optimized or executed: a plan of an `IN` subquery that
    /// a parallel replicas fragment ships after the plan itself was consumed to build the set. It leaves out the
    /// steps that serialization skips, `DelayedCreatingSetsStep` and `DelayedMaterializingCTEsStep`: their sets
    /// and CTEs can be built only once, by the plan that owns them. It also leaves out the join runtime filters, which
    /// cannot work in another server's query: the receiver adds its own.
    static QueryPlan cloneSubtreeForShipping(Node * subplan_root, const QueryPlan & source_plan);

    /// `skip_node_predicate`: the clone leaves out a node with one child for which it returns true, and takes its child instead.
    static void cloneSubplanAndReplace(
        Node * node_to_replace, Node * subplan_root, Nodes & nodes, const std::function<bool(const Node &)> & skip_node_predicate = {});

private:
    struct SerializationFlags
    {
        /// Query-plan serialization version of the stream, set on deserialize from the leading version field.
        QueryPlanSerializationVersion version;
        /// The plan format of the stream, set on deserialize from the field after the version.
        QueryPlanSerializationFormat format = QueryPlanSerializationFormat::Binary;
        bool skip_data = false;
        /// The error code of a step header mismatch, `INCORRECT_DATA` for a plan from an untrusted source.
        int header_mismatch_error_code = ErrorCodes::LOGICAL_ERROR;
        /// See `serializeForDistributedTask`.
        bool sets_must_be_ready = false;
        SizeLimits sets_transfer_limits = {};
        /// The nesting depth of plans for sets from subqueries, used on deserialize to limit the recursion.
        size_t subquery_nesting_depth = 0;
    };

    void serialize(WriteBuffer & out, const SerializationFlags & flags) const;
    static QueryPlanAndSets deserialize(ReadBuffer & in, const ContextPtr & context, const SerializationFlags & flags, size_t max_type_complexity);

    static void serializeSets(SerializedSetsRegistry & registry, WriteBuffer & out, const QueryPlan::SerializationFlags & flags);
    static QueryPlanAndSets deserializeSets(QueryPlan plan, DeserializedSetsRegistry & registry, ReadBuffer & in, const SerializationFlags & flags, const ContextPtr & context, size_t max_type_complexity);

    QueryPlanResourceHolder resources;
    Nodes nodes;
    Node * root = nullptr;

    void checkInitialized() const;
    void checkNotCompleted() const;

    /// Those fields are passed to QueryPipeline.
    size_t max_threads = 0;
    bool concurrency_control = false;

    /// Cached serialized representation
    /// FIXME: temporary measure to avoid changing many methods to bypass serialized plan
    mutable std::unique_ptr<WriteBufferFromOwnString> serialized_plan;
    mutable QueryPlanSerializationChoice serialized_plan_choice;

    enum class DistributedPlanDecision
    {
        Undecided,
        Distributed,
        FellBack,
    };

    /// The outcome of `applyDistributedPlanFallbackToLocal` for this plan. Later calls do not
    /// re-verify the plan, they only re-apply the recorded outcome to the settings. This is correct
    /// only while every caller passes the same settings as the inputs of the decision
    /// (`enable_cascades_optimizer`, the `distributed_plan_default_*_bucket_count` values, the
    /// projection force flags). It holds today because they all come from the same query context.
    DistributedPlanDecision distributed_plan_decision = DistributedPlanDecision::Undecided;
    /// The reason of a `FellBack` decision, for `EXPLAIN`.
    String distributed_plan_fallback_reason;
};


/// This is a structure which contains a query plan and a list of sets.
/// The reason is that StorageSet is specified by name,
/// and we do not want to resolve the storage name while deserializing.
/// Now, it allows to deserialize the plan without the context.
/// Potentially, it may help to get the atomic snapshot for all the storages.
///
/// Use QueryPlan::makeSets to get an ordinary plan.
struct QueryPlanAndSets
{
    QueryPlanAndSets();
    ~QueryPlanAndSets();
    QueryPlanAndSets(QueryPlanAndSets &&) noexcept;

    struct Set;
    struct SetFromStorage;
    struct SetFromTuple;
    struct SetFromSubquery;

    QueryPlan plan;
    ListWithMemoryTracking<SetFromStorage> sets_from_storage;
    ListWithMemoryTracking<SetFromTuple> sets_from_tuple;
    ListWithMemoryTracking<SetFromSubquery> sets_from_subquery;
};

std::string debugExplainStep(IQueryPlanStep & step);

/// The lines `EXPLAIN PLAN` prints under the line of a step, as chosen by `options`: the header, the input headers, the
/// sorting, the actions, the indexes, the projections, the distributed plan and, with `steps_to_stats`, the measured
/// statistics. Every line starts with `settings.detail_prefix` and ends with a newline.
void explainStepDetails(
    IQueryPlanStep & step,
    ExplainFormatSettings & settings,
    const ExplainPlanOptions & options,
    const AnalyzeStepsStats * steps_to_stats = nullptr);
std::string debugExplainPlan(const QueryPlan & plan);

/// First step of the subtree which cannot be serialized for remote execution, or nullptr if all can.
/// Steps for which `ignore` returns true are accepted anyway, e.g. planner markers that are replaced
/// before the plan is shipped.
const QueryPlan::Node * findNonSerializableStep(
    const QueryPlan::Node * root, const std::function<bool(const IQueryPlanStep &)> & ignore = {});


struct ExchangeDescription
{
    enum class Kind
    {
        Persisted = 1,  /// Exchange data between tasks using temporary files
        Streaming = 2,  /// Exchange data between tasks using network
    };

    String name;
    /// Id of the producer stage: the N of `exchange_N`, or the id of the `main` stage for `final_result`.
    /// Not sent to workers.
    UInt32 id = 0;
    Kind kind = Kind::Persisted;
    size_t source_bucket_count = 0;
    size_t destination_bucket_count = 0;

    /// Name of the logical exchange step this exchange was cut from (`ShuffleExchange`, `ScatterExchange`,
    /// `BroadcastExchange`, `GatherExchange`). Kept for `EXPLAIN`; not sent to workers. Empty for `final_result`,
    /// which is not cut from a logical exchange step.
    String exchange_step_name = {};
    /// Hash keys of a shuffle or scatter exchange; empty for `any` distribution, broadcast and gather.
    Names keys = {};
    /// Sort order a gather exchange maintains when merging, if any.
    std::optional<SortDescription> sort_description = {};
};

using ExchangeDescriptions = UnorderedMapWithMemoryTracking<String, ExchangeDescription>;


/// Stores named parameters for query plan.
/// This is aimed to share the same plan with different values of parameters like bucket id for shuffle.
struct QueryPlanParameters
{
    UnorderedMapWithMemoryTracking<String, Field> parameters;
};

/// One transported runtime filter this task receives: the executor reads the filter from `stream`
/// (the broadcast of the merge root) and registers it under `filter_key` in the task's filter lookup.
struct RuntimeFilterReceiveDescriptor
{
    String filter_key;
    String filter_name;
    DataTypePtr key_column_type;
    RuntimeFilterGeometry geometry;
    ExchangeStreamId stream;
};

/// Represents a single local task in a distributed query plan
struct DistributedQueryTask
{
    String task_id;
    QueryPlanParameters parameters;
    VectorWithMemoryTracking<ExchangeStreamId> input_exchange_streams;
    VectorWithMemoryTracking<ExchangeStreamId> output_exchange_streams;
    VectorWithMemoryTracking<RuntimeFilterReceiveDescriptor> runtime_filter_descriptors;
};

/// A group of tasks with the same plan fragment and differenet parameters
/// Tasks can be executed in parallel on different partitions of data
struct DistributedQueryStage
{
    /// Number of the stage: the N of `stage_N` for worker stages, the next number for `main`, so that
    /// ids ascend from the leaves to `main`. Not sent to workers.
    UInt32 id = 0;
    QueryPlan query_plan_fragment;   /// Common for all tasks
    VectorWithMemoryTracking<DistributedQueryTask> tasks;   /// Individual set of parameter values for each task

    /// The stage only merges and sends a runtime filter (an `rf_merge_*` stage); it produces no
    /// query data. See `waitsForFilterOnlyStages` for whether an executor waits for it.
    bool filter_only = false;

    /// Build the data that the tasks of the stage share on each worker, when the tasks are dispatched.
    /// Not sent to workers: they get what the builders build.
    VectorWithMemoryTracking<WorkerPayloadBuilderPtr> worker_payload_builders;
};

/// A stage that another stage reads from, and the exchange between them.
struct StageDependency
{
    String stage;
    String exchange;
};

using StageDependencies = VectorWithMemoryTracking<StageDependency>;

/// Represents a graph of stages
/// A stage typically contains a fragment of the query plan that can be executed by multiple workers in parallel on different partitions of data
struct DistributedQueryPlan
{
    UnorderedMapWithMemoryTracking<String, DistributedQueryStage> stages;
    /// Maps stage name to the stages it reads from, in the order to start them.
    UnorderedMapWithMemoryTracking<String, StageDependencies> stage_depends_on;
    /// Maps exchange_id to exchange description
    ExchangeDescriptions exchange_descriptions;
    String final_result_stream_name;
    /// The version of the formats of the data its tasks and the initiator exchange (see `DistributedExecutionFormatsVersion`).
    UInt64 formats_version = DistributedExecutionFormatsVersion::max;
};

class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

/// The result of `QueryPlan::cutIntoDistributedPlan`.
struct DistributedPlanCut
{
    DistributedQueryPlan distributed_plan;
    /// The exchange the `main` stage sends the result of the query to.
    ExchangeDescription final_result_exchange;
    /// The header of the result of the query, taken before the cut.
    SharedHeader result_header;
    /// The `IN`-subquery sets taken out of the plan; the caller adds them back to the initiator plan.
    std::vector<FutureSetFromSubqueryPtr> delayed_sets; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- this is `PreparedSets::Subqueries`; naming it here would need the full PreparedSets header
};

}
