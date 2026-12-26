#pragma once

#include <optional>
#include <vector>
#include <memory>
#include <unordered_map>
#include <utility>

#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Parsers/ASTExpressionList.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class ASTAlterCommand;
class Context;
class WriteBuffer;
class ReadBuffer;
struct StorageInMemoryMetadata;

/// Identifies a command of a mutation.
struct MutationCommandIdentifier
{
    /// The version of the mutation for `StorageMergeTree`. For `StorageReplicatedMergeTree` it is the number of the mutation
    /// znode, because the version (a block number) differs between partitions.
    UInt64 mutation_number = 0;
    /// The index of the command in the mutation.
    size_t command_index = 0;

    auto operator<=>(const MutationCommandIdentifier &) const = default;
};

/// Represents set of actions which should be applied
/// to values from set of columns which satisfy predicate.
struct MutationCommand
{
    /// Serialized text of the command (output of `formatWithSecretsOneLine`),
    /// used for on-disk / ZooKeeper persistence.
    String ast_text = {};

    /// Parser limits used when `ast_text` was produced. Re-applied if the
    /// AST has to be reparsed from `ast_text`.
    UInt64 max_parser_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH;
    UInt64 max_parser_backtracks = DBMS_DEFAULT_MAX_PARSER_BACKTRACKS;

    enum Type
    {
        EMPTY,     /// Not used.
        DELETE,
        UPDATE,
        MATERIALIZE_INDEX,
        MATERIALIZE_PROJECTION,
        MATERIALIZE_STATISTICS,
        READ_COLUMN, /// Read column and apply conversions (MODIFY COLUMN alter query).
        DROP_COLUMN,
        DROP_INDEX,
        DROP_PROJECTION,
        DROP_STATISTICS,
        MATERIALIZE_TTL,
        REWRITE_PARTS,
        RENAME_COLUMN,
        MATERIALIZE_COLUMN,
        RECOMPRESS_COLUMN, /// Re-compress a column with its current codec without deserializing values.
        APPLY_DELETED_MASK,
        APPLY_PATCHES,
        ALTER_WITHOUT_MUTATION, /// pure metadata command
    };

    Type type = EMPTY;

    /// Parses `ast_text` and returns the resulting alter command (shareable,
    /// const). The parsed AST is *not* cached on the `MutationCommand`, so
    /// callers that access several sub-trees of the same command should hoist
    /// the result into a local. Returns nullptr if `ast_text` is empty.
    [[nodiscard]] boost::intrusive_ptr<const ASTAlterCommand> ast() const;

    /// RAII handle for editing the AST of a `MutationCommand` in place. The
    /// constructor parses a mutable copy of `ast_text`. To publish edits, call
    /// `commit` (it serializes the AST back into `ast_text` and may throw);
    /// otherwise the destructor discards them.
    /// Neither copyable nor movable.
    class MutableAst
    {
    public:
        explicit MutableAst(MutationCommand & owner);
        ~MutableAst() noexcept;

        MutableAst(const MutableAst &) = delete;
        MutableAst & operator=(const MutableAst &) = delete;
        MutableAst(MutableAst &&) = delete;
        MutableAst & operator=(MutableAst &&) = delete;

        ASTAlterCommand & operator*() const { return *ast; }
        ASTAlterCommand * operator->() const { return ast.get(); }
        [[nodiscard]] ASTAlterCommand * get() const { return ast.get(); }

        /// Serialize the (possibly modified) AST back into `owner.ast_text`.
        /// May throw.
        void commit();

    private:
        MutationCommand & owner;
        boost::intrusive_ptr<ASTAlterCommand> ast;
        bool committed = false;
    };

    /// Open a mutating scope on the AST. See `MutableAst` for the semantics.
    MutableAst mutateAst() { return MutableAst(*this); }

    /// For MATERIALIZE INDEX and PROJECTION and STATISTICS
    String index_name = {};
    String projection_name = {};
    std::vector<String> statistics_columns = {};
    std::vector<String> statistics_types = {};

    /// For reads, drops and etc.
    String column_name = {};
    DataTypePtr data_type = {}; /// Maybe empty if we just want to drop column

    /// We need just clear column, not drop from metadata.
    bool clear = false;

    /// Column rename_to
    String rename_to = {};

    /// A version of mutation to which command corresponds.
    std::optional<UInt64> mutation_version = {};

    /// True if column is read by mutation command to apply patch.
    /// Required to distinguish read command used for MODIFY COLUMN.
    bool read_for_patch = false;

    /// The mutation command this command is copied from, set only to count the rows it affects (see `affected_rows` in `system.mutations`).
    /// `mutation_version` is not used for this: a new stage is started for each version,
    /// so setting it would change how the mutations applied to a part together are executed.
    std::optional<MutationCommandIdentifier> command_identifier = {};

    /// Whether the command names specific partitions (`... IN PARTITION p`), which scopes it to those
    /// partitions alone. Recorded at parse time so that a caller which has to respect the scope can
    /// find the few commands that have one without re-parsing `ast_text` for every command.
    bool has_partition = false;

    /// The ids of the partitions the command is scoped to, resolved from the partition expression once,
    /// when the mutation entry is created (see `MergeTreeData::resolvePartitionIdsOfScopedCommands`).
    /// A partition expression is arbitrary user SQL, so it must not be evaluated on the read path. The
    /// resolution also rewrites the expression in `ast_text` to `ID '...'`, so the persisted entry pins
    /// the same partitions and resolving them again when the entry is read back evaluates nothing.
    /// Stays `std::nullopt` for a command with no partition, and for a scoped command whose expression
    /// could not be resolved - a consumer that has to respect the scope then applies the command to no
    /// partition at all rather than to the ones it does not name.
    std::optional<NameSet> partition_ids = {};

    /// If `parse_alter_commands` is true, more alter commands are accepted as
    /// mutation commands. `max_parser_depth` / `max_parser_backtracks` are
    /// captured into the returned command so subsequent on-demand re-parsing
    /// uses the same limits as this initial parse.
    static std::optional<MutationCommand> parse(
        const ASTAlterCommand & command,
        bool parse_alter_commands = false,
        bool with_pure_metadata_commands = false,
        UInt64 max_parser_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH,
        UInt64 max_parser_backtracks = DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    /// This command shouldn't stick with other commands
    [[nodiscard]] bool isBarrierCommand() const;
    [[nodiscard]] bool isPureMetadataCommand() const;
    [[nodiscard]] bool isEmptyCommand() const;
    [[nodiscard]] bool isDropOrRename() const;
    [[nodiscard]] bool affectsAllColumns() const;
    /// `CLEAR COLUMN` of the virtual column `_block_number` or `_block_offset` stored in parts, see `DB::isClearOfBlockColumns`.
    [[nodiscard]] bool isClearOfBlockColumns(const StorageInMemoryMetadata & metadata) const;
};

/// Whether `CLEAR COLUMN column_name` clears the virtual columns `_block_number` and `_block_offset` that the parts
/// of a `MergeTree` table may store. Either name clears both of them: the mutation removes them from the parts,
/// together with the skip indices and projections that use them, and a part then reads them as `min_block` and
/// `_part_offset`.
bool isClearOfBlockColumns(const String & column_name, const StorageInMemoryMetadata & metadata);

/// Whether the command is scoped to specific partitions (`... IN PARTITION p`, or the multi-partition
/// `... IN PARTITION p1, p2` of `DELETE`/`UPDATE`), so that it applies to the parts of those partitions
/// alone. `IN PARTITION ALL` names no specific partition and is not a scope.
bool isCommandScopedToPartitions(const ASTAlterCommand & command);

/// Collect the `UPDATE column = expr, ...` assignments from a parsed alter
/// command into a `column -> expression` map. The returned `ASTPtr`s point
/// into the assignment subtrees of `alter`, so the map is valid for as long
/// as `alter` is.
std::unordered_map<String, ASTPtr> getColumnToUpdateExpression(const ASTAlterCommand & alter);

/// Multiple mutation commands, possibly from different ALTER queries
class MutationCommands : public std::vector<MutationCommand>
{
public:
    [[nodiscard]] boost::intrusive_ptr<ASTExpressionList> ast(bool with_pure_metadata_commands = false) const;

    void writeText(WriteBuffer & out, bool with_pure_metadata_commands) const;
    void readText(ReadBuffer & in, bool with_pure_metadata_commands);
    [[nodiscard]] std::string toString(bool with_pure_metadata_commands) const;
    [[nodiscard]] bool hasNonEmptyMutationCommands() const;

    [[nodiscard]] bool hasAnyUpdateCommand() const;
    [[nodiscard]] bool hasOnlyUpdateCommands() const;

    /// True if the set contains `ALTER TABLE ... REWRITE PARTS`, which rewrites every column of
    /// the part from scratch and therefore may also change the part format.
    [[nodiscard]] bool hasRewritePartsCommand() const;

    /// These set of commands contain barrier command and shouldn't
    /// stick with other commands. Commands from one set have already been validated
    /// to be executed without issues on the creation state.
    [[nodiscard]] bool containBarrierCommand() const;

    /// The commands must not be executed by one mutation task together with the commands of other
    /// mutations: either they contain a barrier command, or a `RECOMPRESS COLUMN`. A task computes
    /// everything it builds from the values of the source part, so an index, a projection or a
    /// `MATERIALIZED` column built by the same task as a lossy recompression would describe the
    /// values as they were before the recompression. Unlike `containBarrierCommand`, this does not
    /// make `ALTER` queries wait for the mutation.
    [[nodiscard]] bool containGroupingBarrierCommand() const;
    [[nodiscard]] NameSet getAllUpdatedColumns() const;
};

using MutationCommandsConstPtr = std::shared_ptr<MutationCommands>;

/// The number of rows affected by each command in a mutated part.
using AffectedRowsByMutationCommandsMap = MapWithMemoryTracking<MutationCommandIdentifier, UInt64>;

/// Adds the given number to the rows affected by the command.
void addAffectedRows(AffectedRowsByMutationCommandsMap & affected_rows, const MutationCommandIdentifier & command_identifier, UInt64 rows);

/// Adds the rows affected by a command of the mutation in a part to the totals of the mutation.
/// The part is already committed, so nothing is thrown: if the mutation has no such command, a warning is logged.
void addAffectedRowsToMutation(
    VectorWithMemoryTracking<UInt64> & total_rows_by_command,
    size_t command_index,
    UInt64 rows,
    const String & mutation_name,
    const LoggerPtr & log);

/// A pair of Actions DAG that is required to execute one step
/// of mutation and the name of filter column if it's a filtering step.
struct MutationActions
{
    ActionsDAG dag;
    String filter_column_name;
    bool project_input;
    std::optional<UInt64> mutation_version;
};

}
