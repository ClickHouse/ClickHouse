#pragma once

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MutationCommands.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <IO/Progress.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class ASTAlterCommand;
class ActionsChain;
class Context;
class QueryPlan;

class QueryPipelineBuilder;
using QueryPipelineBuilderPtr = std::unique_ptr<QueryPipelineBuilder>;

class AffectedRowsCounter;
using AffectedRowsCounterPtr = std::shared_ptr<AffectedRowsCounter>;

struct IsStorageTouched
{
    bool any_rows_affected = false;
    bool all_rows_affected = false;
};

ASTPtr prepareQueryAffectedAST(const std::vector<MutationCommand> & commands, const StoragePtr & storage, ContextPtr context);

/// Evaluate the AST size of mutation commands without constructing a full MutationsInterpreter.
size_t evaluateMutationCommandsSize(const std::vector<MutationCommand> & commands, const StoragePtr & storage, ContextPtr context);

/// Transitive closure of `getColumnDependencies` over @updated_columns: a dependency that is not
/// read-only is itself updated, so it pulls in its own dependencies. TTL targets are included.
ColumnDependencies getAllColumnDependencies(
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & updated_columns,
    const StorageInMemoryMetadata::HasDependencyCallback & has_dependency);

/// Return false if the data isn't going to be changed by mutations.
/// `on_exception` runs when reading the part fails, before the reads still in flight are waited for.
IsStorageTouched isStorageTouchedByMutations(
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MutationCommand> & commands,
    ContextPtr context,
    std::function<void(const Progress & value)> check_operation_is_not_cancelled,
    std::function<void()> on_exception
);

/// Counts the rows deleted by each command, for a part whose rows are all deleted. A row is counted for the first command
/// that deletes it. Returns nothing if the rows cannot be counted: a condition is nondeterministic, or the count fails
/// (the exception is logged). A cancellation and a logical error are still thrown.
std::optional<VectorWithMemoryTracking<UInt64>> tryCountDeletedRowsOfFullyDeletedPart(
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const AlterConversions & alter_conversions,
    const std::vector<MutationCommand> & commands,
    ContextPtr context,
    const std::function<void(const Progress & value)> & check_operation_is_not_cancelled);

/// Build the WHERE-style filter for a mutation command. The parsed
/// `ASTAlterCommand` is passed in so the caller can reuse the same parse for
/// other accesses; the function does not call `MutationCommand::ast` itself.
/// `resolved_partition_ids` is `MutationCommand::partition_ids` - the partitions of a scoped command as
/// they were resolved when the mutation entry was created or loaded. When it is set, it is the source of
/// truth for the `IN PARTITION` part of the filter and the partition expression is not evaluated at all.
ASTPtr getPartitionAndPredicateExpressionForMutationCommand(
    const ASTAlterCommand * alter,
    const std::optional<NameSet> & resolved_partition_ids,
    const StoragePtr & storage,
    ContextPtr context
);

/// Re-run the set-operation normalization (`UNION`/`INTERSECT`/`EXCEPT`) that `executeQuery` applies to
/// top-level queries on an AST re-parsed from stored SQL text: a serialized mutation command, a table's
/// stored `CREATE`. Parsing fills only the syntactic list of modes, so such an AST is un-normalized however
/// explicit its text was, and every consumer that feeds it to the analyzer (`buildQueryTree`) must call this
/// first; otherwise the analyzer rejects the set operation with "UNION mode UNION_DEFAULT must be normalized".
void normalizeSetOperations(ASTPtr & ast, const ContextPtr & context);

/// Reject mutation expressions whose `IN` operand is a `Set` with an applicable row policy.
/// This must run with the submitting context before the mutation is handed to a background context.
void checkNoRowPolicyForSetOperands(
    const ASTPtr & mutation_ast,
    const String & default_database,
    const ContextPtr & context,
    bool throw_if_unresolved = false);

/// The checks below reject an `UPDATE` or a `DELETE` of a user for whom a row policy restricts the rows that
/// the mutation works with. The server applies a mutation to all the rows of the table and executes its
/// subqueries by itself, so the row policies of the user take no part in it: the user would change the rows
/// that the policies hide, and find out about them.

/// Rejects a mutation of a table whose rows are restricted for the user.
/// `hosts_run_without_user` is for the initiator of an `ON CLUSTER` query whose hosts do not run it as the initiating user:
/// then nobody but the initiator checks the row policies, and a table that the initiator does not have cannot be checked.
void checkNoRowPolicyForMutatedTable(
    const String & database, const String & table, const ContextPtr & context, bool hosts_run_without_user = false);

/// Rejects a mutation with a subquery that reads, directly or through a view, a table function, a `Merge` table
/// and so on, a table whose rows are restricted for the user.
/// It is for a mutation that has been validated with this context (`MutationsInterpreter::validate`): the
/// validation executes and builds the subqueries as the user, and the context keeps the row policies that were
/// applied. So a mutation that is not valid is reported by the validation, as it was.
/// It is not needed for a lightweight update, which is executed by the query of the user, with its row policies.
void checkNoRowPolicyForValidatedMutation(const MutationCommands & commands, const StoragePtr & storage, const ContextPtr & context);

/// Both checks for the initiator of an `ON CLUSTER` query, where the mutation is not validated: the hosts
/// execute it without the user. The subqueries are built here as the user to find out what they read.
/// `check_subqueries` is false if the hosts run the query as the initiating user, and so check it by themselves:
/// the tables of the subqueries are not required on the initiator.
void checkNoRowPolicyForMutationOnCluster(
    const ASTPtr & mutation_ast,
    const String & database,
    const String & table,
    const ContextPtr & context,
    bool check_subqueries);

/// The part of `checkNoRowPolicyForMutationOnCluster` that builds the subqueries of the mutation as the user, and rejects
/// the mutation if they read rows restricted for the user. For the places where the query is executed elsewhere
/// without the user: the hosts of an `ON CLUSTER` query, and the other replicas of a `Replicated` database.
void checkNoRowPolicyForMutationSubqueries(const ASTPtr & mutation_ast, const String & database, const ContextPtr & context);

/// Create an input stream that will read data from storage and apply mutation commands (UPDATEs, DELETEs, MATERIALIZEs)
/// to this data.
class MutationsInterpreter
{
private:
    struct Stage;
public:
    struct Settings
    {
        explicit Settings(bool can_execute_) : can_execute(can_execute_) {}

        /// If false only analyze mutation expressions.
        bool can_execute = false;
        /// Whether all columns should be returned, not just updated
        bool return_all_columns = false;
        /// Whether we should return mutated or all existing rows
        bool return_mutated_rows = false;
        /// Whether we should filter deleted rows by lightweight DELETE.
        bool apply_deleted_mask = true;
        /// Whether we should recalculate skip indexes, TTL expressions, etc. that depend on updated columns.
        bool recalculate_dependencies_of_updated_columns = true;
        /// Snapshotted MergeTree settings from the mutation task. When set, TTL-related
        /// settings are read from here instead of the live table settings.
        MergeTreeSettingsPtr merge_tree_settings;
        /// Whether the actions only apply pending mutations while reading a part. Such an interpreter
        /// writes nothing, so diagnostics about what a mutation leaves on disk do not apply to it.
        bool apply_on_fly_for_read = false;
        /// Number of threads for resulting pipeline.
        size_t max_threads = 1;
    };

    /// Storage to mutate, array of mutations commands and context. If you really want to execute mutation
    /// use can_execute = true, in other cases (validation, amount of commands) it can be false
    MutationsInterpreter(
        StoragePtr storage_,
        StorageMetadataPtr metadata_snapshot_,
        MutationCommands commands_,
        ContextPtr context_,
        Settings settings_);

    /// Same but with explicit list of available columns
    MutationsInterpreter(
        StoragePtr storage_,
        StorageMetadataPtr metadata_snapshot_,
        MutationCommands commands_,
        Names available_columns_,
        ContextPtr context_,
        Settings settings_);

    /// Special case for *MergeTree
    MutationsInterpreter(
        MergeTreeData & storage_,
        MergeTreeData::DataPartPtr source_part_,
        AlterConversionsPtr alter_conversions_,
        StorageMetadataPtr metadata_snapshot_,
        MutationCommands commands_,
        Names available_columns_,
        ContextPtr context_,
        Settings settings_);

    void validate();

    /// Throws if the mutation contains non-deterministic functions, subqueries or virtual columns on a
    /// Replicated* storage and `allow_nondeterministic_mutations` is disabled.  Static so it can be called
    /// without constructing a full `MutationsInterpreter`. Functions and subqueries are checked first,
    /// so they are reported even when the predicate is not analyzable.
    static void validateNonDeterministicMutationsForStorage(
        const StoragePtr & storage,
        const MutationCommands & commands,
        ContextPtr context);

    /// Returns the name of a virtual column whose value may differ between replicas (`_table`, `_database`,
    /// `_disk_name`, ...), if the `UPDATE` or `DELETE` commands read it, directly or through `ALIAS` columns,
    /// or if a projection that the mutation may rebuild reads it. The mutation is checked against
    /// `metadata_snapshot`, the metadata it will be executed with, or the current metadata of `storage` if it is null.
    static std::optional<String> findNonDeterministicVirtualColumn(
        const StoragePtr & storage,
        const MutationCommands & commands,
        ContextPtr context,
        StorageMetadataHandle metadata_snapshot = nullptr);

    /// The resulting stream will return blocks containing only changed columns and columns, that we need to recalculate indices.
    QueryPipelineBuilder execute();

    /// Only changed columns.
    [[nodiscard]] Block getUpdatedHeader() const;

    [[nodiscard]] const ColumnDependencies & getColumnDependencies() const;

    /// Columns whose values the commands change, including the `MATERIALIZED` columns recomputed from them.
    [[nodiscard]] const NameSet & getColumnsChangedByCommands() const { return columns_changed_by_commands; }

    /// Latest mutation stage affects all columns in storage
    [[nodiscard]] bool isAffectingAllColumns() const;

    NameSet grabMaterializedIndices() { return std::move(materialized_indices); }

    NameSet grabDroppedIndices() { return std::move(dropped_indices); }

    NameSet grabMaterializedStatistics() { return std::move(materialized_statistics); }

    NameSet grabMaterializedProjections() { return std::move(materialized_projections); }

    struct MutationKind
    {
        enum MutationKindEnum
        {
            MUTATE_UNKNOWN,
            MUTATE_INDEX_STATISTICS_PROJECTION,
            MUTATE_OTHER,
        } mutation_kind = MUTATE_UNKNOWN;

        void set(const MutationKindEnum & kind);
    };

    [[nodiscard]] MutationKind::MutationKindEnum getMutationKind() const { return mutation_kind.mutation_kind; }

    /// Returns a chain of actions that can be
    /// applied to block to execute mutation commands.
    [[nodiscard]] std::vector<MutationActions> getMutationActions() const;

    /// The number of rows affected by each delete and update command. A row is counted for the
    /// first command that deletes it, and for each command that updates it.
    [[nodiscard]] AffectedRowsByMutationCommandsMap getAffectedRows() const;

    /// Internal class which represents a data part for MergeTree
    /// or just storage for other storages.
    /// The main idea is to create a dedicated reading from MergeTree part.
    /// Additionally we propagate some storage properties.
    struct Source
    {
        [[nodiscard]] StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & snapshot_, const ContextPtr & context_, bool with_data) const;

        [[nodiscard]] StoragePtr getStorage() const;
        [[nodiscard]] const MergeTreeData * getMergeTreeData() const;
        [[nodiscard]] AlterConversionsPtr getAlterConversions() const { return alter_conversions; }
        [[nodiscard]] MergeTreeData::DataPartPtr getMergeTreeDataPart() const;
        [[nodiscard]] bool isMutatingDataPart() const;

        [[nodiscard]] bool supportsLightweightDelete() const;
        [[nodiscard]] bool materializeTTLRecalculateOnly() const;
        [[nodiscard]] bool hasSecondaryIndex(const String & name, StorageMetadataPtr metadata) const;
        [[nodiscard]] bool hasProjection(const String & name) const;
        [[nodiscard]] bool hasBrokenProjection(const String & name) const;
        [[nodiscard]] bool shouldRebuildStaleProjection(const ProjectionDescription & projection, const ColumnsDescription & table_columns) const;
        [[nodiscard]] bool hasUnloadedProjection(const String & name) const;
        [[nodiscard]] bool isCompactPart() const;

        void read(
            Stage & first_stage,
            QueryPlan & plan,
            const StorageMetadataPtr & snapshot_,
            const ContextPtr & context_,
            const Settings & mutation_settings) const;

        explicit Source(StoragePtr storage_);
        Source(MergeTreeData & storage_, MergeTreeData::DataPartPtr source_part_, AlterConversionsPtr alter_conversions_);

    private:
        StoragePtr storage;

        /// Special case for *MergeTree.
        MergeTreeData * data = nullptr;
        MergeTreeData::DataPartPtr part;
        AlterConversionsPtr alter_conversions;
    };

private:
    MutationsInterpreter(
        Source source_,
        StorageMetadataPtr metadata_snapshot_,
        MutationCommands commands_,
        Names available_columns_,
        ContextPtr context_,
        Settings settings_);

    void prepare(bool dry_run);
    void addStageIfNeeded(std::optional<UInt64> mutation_version, bool is_filter_stage);

    void initQueryPlan(Stage & first_stage, QueryPlan & query_plan);
    void prepareMutationStages(std::vector<Stage> &prepared_stages, bool dry_run);
    QueryPipelineBuilder addStreamsForLaterStages(const std::vector<Stage> & prepared_stages, QueryPlan & plan) const;
    [[nodiscard]] std::optional<SortDescription> getStorageSortDescriptionIfPossible(const Block & header) const;
    static std::optional<ActionsDAG> createFilterDAGForStage(const Stage & stage);

    /// The condition of the rows counted as updated by the update command of the stage: the condition of the command,
    /// without the rows already deleted by a lightweight delete. Returns null if the stage counts no update command.
    [[nodiscard]] ASTPtr getCountedUpdateCondition(const Stage & stage) const;

    ASTPtr getPartitionAndPredicateExpressionForMutationCommand(
        const ASTAlterCommand * alter, const std::optional<NameSet> & resolved_partition_ids) const;

    /// The members of `Nested` table `table` that the source part stores as arrays, in metadata order, minus `excluded`:
    /// with `share_nested_offsets`, a member the part does not store reads with their sizes.
    /// TODO: the P5 helper of https://github.com/ClickHouse/ClickHouse/issues/142052 replaces it.
    [[nodiscard]] Names getStoredNestedMembers(const String & table, const NameSet & excluded) const;

    Source source;
    StorageMetadataPtr metadata_snapshot;
    MutationCommands commands;

    /// List of columns in table or in data part that can be updated by mutation.
    /// If mutation affects all columns (e.g. DELETE), all of this columns
    /// must be returned by pipeline created in MutationsInterpreter.
    Names available_columns;

    ContextPtr context;
    Settings settings;
    SelectQueryOptions select_limits;

    LoggerPtr logger;


    /// A sequence of mutation commands is executed as a sequence of stages. Each stage consists of several
    /// filters, followed by updating values of some columns. Commands can reuse expressions calculated by the
    /// previous commands in the same stage, but at the end of each stage intermediate columns are thrown away
    /// (they may contain wrong values because the column values have been updated).
    ///
    /// If an UPDATE command changes some columns that some MATERIALIZED columns depend on, a stage to
    /// recalculate these columns is added.
    ///
    /// Each stage has output_columns that contain columns that are changed at the end of that stage
    /// plus columns needed for the next mutations.
    ///
    /// First stage is special: it can contain only filters and is executed as a plain read
    /// to take advantage of table indexes (if there are any). It's necessary because all mutations have
    /// `WHERE clause` part.

    struct Stage
    {
        explicit Stage(ContextPtr context_);
        ~Stage();
        Stage(Stage &&) noexcept;
        Stage & operator=(Stage &&) noexcept;

        ASTs filters;
        std::unordered_map<String, ASTPtr> column_to_updated;

        /// Contains columns that are changed by this stage, columns changed by
        /// the previous stages and also columns needed by the next stages.
        NameSet output_columns;

        /// A chain of actions needed to execute this stage.
        /// First steps calculate filter columns for DELETEs (in the same order as in `filter_column_names`),
        /// then there is (possibly) an UPDATE step, and finally a projection step.
        std::unique_ptr<ActionsChain> new_actions_chain;
        PreparedSetsPtr new_prepared_sets;

        Names filter_column_names;

        /// Counting of the rows affected by the commands of the stage (see `affected_rows` in `system.mutations`).
        /// The counted commands get 1-based indexes, and the stage is executed as:
        ///
        ///   ExpressionStep          deleting_command_index = multiIf(NOT filter_1, 1, NOT filter_2, 2, ..., 0)
        ///         |
        ///   CountAffectedRowsStep   ++rows[deleting_command_index]
        ///         |
        ///   FilterStep              deleting_command_index = 0
        ///         |
        ///   ExpressionStep          the update command and updating_command_index = if(condition, N, 0)
        ///         |
        ///   CountAffectedRowsStep   ++rows[updating_command_index]
        struct AffectedRowsCounting
        {
            /// The counted commands of the stage: any number of delete commands, then at most one update command.
            VectorWithMemoryTracking<MutationCommandIdentifier> command_identifiers;

            /// The condition of the counted update command: the rows that satisfy it are counted as updated.
            ASTPtr update_condition;

            /// The names of the temporary columns with the indexes of the diagram above.
            String deleting_command_index_column_name;
            String updating_command_index_column_name;

            /// The rows counted for each command, shared by the counting steps of the stage.
            AffectedRowsCounterPtr counter;

            void addDeleteCommand(const MutationCommandIdentifier & command_identifier)
            {
                chassert(!update_condition, "A stage has no DELETE command after its UPDATE command");
                command_identifiers.push_back(command_identifier);
            }

            void addUpdateCommand(const MutationCommandIdentifier & command_identifier, ASTPtr condition)
            {
                chassert(condition && !update_condition, "A stage has at most one UPDATE command, and it has a condition");
                command_identifiers.push_back(command_identifier);
                update_condition = std::move(condition);
            }

            [[nodiscard]] bool needToCount() const { return !command_identifiers.empty(); }
            [[nodiscard]] bool needToCountUpdatedRows() const { return update_condition != nullptr; }
            [[nodiscard]] size_t getNumDeleteCommands() const { return command_identifiers.size() - (needToCountUpdatedRows() ? 1 : 0); }
            [[nodiscard]] bool needToCountDeletedRows() const { return getNumDeleteCommands() > 0; }

            /// Adds the rows counted for each command of the stage to the given totals.
            void addAffectedRowsTo(AffectedRowsByMutationCommandsMap & affected_rows) const;
        };

        AffectedRowsCounting affected_rows_counting;

        bool affects_all_columns = false;
        std::optional<UInt64> mutation_version;

        /// True if columns in column_to_updated are not changed, but they need
        /// to be read (for example to materialize projection).
        bool is_readonly = false;

        /// Check that stage affects all storage columns
        [[nodiscard]] bool isAffectingAllColumns(const Names & storage_columns) const;
    };

    /// The columns this mutation writes into the new part. Assigned at the end of `execute` and
    /// never earlier: a header taken while `stages` is still being built silently omits the
    /// columns of the stages appended afterwards.
    std::unique_ptr<Block> updated_header;
    std::vector<Stage> stages;
    bool is_prepared = false; /// Has the sequence of stages been prepared.
    bool deleted_mask_updated = false;

    NameSet materialized_indices;
    NameSet materialized_projections;
    NameSet materialized_statistics;
    NameSet dropped_indices; /// Indices dropped by mutation due to alter_column_secondary_index_mode

    MutationKind mutation_kind; /// Do we meet any index or projection mutation.

    /// Columns, that we need to read for calculation of skip indices, projections or TTL expressions.
    ColumnDependencies dependencies;

    NameSet columns_changed_by_commands;
};

}
