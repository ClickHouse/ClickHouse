#pragma once

#include <Core/PostgreSQL/Connection.h>
#include <Core/PostgreSQL/insertPostgreSQLValue.h>

#include <Core/Names.h>
#include <Storages/IStorage.h>
#include <Parsers/ASTExpressionList.h>
#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <optional>


namespace DB
{
struct SettingChange;

struct StorageInfo
{
    StoragePtr storage;
    PostgreSQLTableStructure::Attributes attributes;
    /// The identifier (`pg_class.oid`) of the PostgreSQL relation the table replicates. The replication stream
    /// identifies relations by it, see `MaterializedPostgreSQLConsumer::table_to_relation_id`.
    Int32 relation_id;

    StorageInfo(StoragePtr storage_, const PostgreSQLTableStructure::Attributes & attributes_, Int32 relation_id_)
        : storage(storage_), attributes(attributes_), relation_id(relation_id_) {}

    StorageInfo(StoragePtr storage_, PostgreSQLTableStructure::Attributes && attributes_, Int32 relation_id_)
        : storage(storage_), attributes(std::move(attributes_)), relation_id(relation_id_) {}
};
using StorageInfos = std::unordered_map<String, StorageInfo>;

class MaterializedPostgreSQLConsumer
{
private:
    struct StorageData
    {
        explicit StorageData(const StorageInfo & storage_info, LoggerPtr log_);

        [[nodiscard]] size_t getColumnsNum() const { return table_description.sample_block.columns(); }

        [[nodiscard]] const Block & getSampleBlock() const { return table_description.sample_block; }

        using ArrayInfo = UnorderedMapWithMemoryTracking<size_t, PostgreSQLArrayInfo>;

        const StoragePtr storage;
        const StorageMetadataHandle metadata_snapshot;
        const ExternalResultDescription table_description;
        const PostgreSQLTableStructure::Attributes columns_attributes;
        const Names column_names;
        const ArrayInfo array_info;

        struct Buffer : private boost::noncopyable
        {
            struct UnchangedToastValue
            {
                size_t row_idx;
                size_t column_idx;
                size_t key_source_row_idx;
            };

            Block sample_block;
            MutableColumns columns;
            ASTExpressionList columns_ast;
            Int32 relation_id;
            std::vector<size_t> key_column_indices;
            std::unordered_set<size_t> rows_with_defaulted_key_values;
            std::vector<UnchangedToastValue> unchanged_toast_values;

            explicit Buffer(
                ColumnsWithTypeAndName && columns_,
                Int32 relation_id_,
                std::vector<size_t> key_column_indices_,
                const ExternalResultDescription & table_description_);

            void assertInsertIsPossible(size_t col_idx) const;
        };
        using BufferPtr = std::unique_ptr<Buffer>;

        Buffer & getLastBuffer();

        BufferPtr popBuffer();

        void addBuffer(BufferPtr buffer);

        void returnBuffer(BufferPtr buffer);

    private:
        std::deque<BufferPtr> buffers;
    };

    using Storages = std::unordered_map<String, StorageData>;

public:
    MaterializedPostgreSQLConsumer(
            ContextPtr context_,
            std::shared_ptr<postgres::Connection> connection_,
            const String & replication_slot_name_,
            const String & publication_name_,
            const String & start_lsn,
            size_t max_block_size_,
            bool schema_as_a_part_of_table_name_,
            const StorageInfos & storages_,
            const String & name_for_logger);

    bool consume();

    /// Called from reloadFromSnapshot by replication handler. This method is needed to move a table back into synchronization
    /// process if it was skipped due to schema changes.
    void updateNested(const String & table_name, const StorageInfo & nested_storage_info, Int32 table_id, const String & table_start_lsn);

    void addNested(const String & postgres_table_name, const StorageInfo & nested_storage_info, const String & table_start_lsn);

    void removeNested(const String & postgres_table_name);

    void setSetting(const SettingChange & setting);

    /// Checks the layout of the tuples of an `Insert` ('I'), `Update` ('U') or `Delete` ('D') message without applying them:
    /// the markers of the tuples, the number of columns of every tuple, the kinds of the values and their sizes.
    /// The message is a hex string, two characters per byte; `pos` is the position of the marker of the first tuple
    /// (it follows the id of the relation), and `num_columns` is the number of columns of the relation.
    /// Throws `INCORRECT_DATA` for a malformed message.
    static void checkTuplesOfChange(char change_type, const char * message, size_t pos, size_t size, size_t num_columns);

    /// lsn - log sequence number, like wal offset (64 bit).
    static Int64 getLSNValue(const std::string & lsn)
    {
        UInt32 upper_half = 0;
        UInt32 lower_half = 0;
        std::sscanf(lsn.data(), "%X/%X", &upper_half, &lower_half); /// NOLINT
        return (static_cast<Int64>(upper_half) << 32) + lower_half;
    }

private:
    void syncTables();

    void updateLsn();

    String advanceLSN(std::shared_ptr<pqxx::nontransaction> ntx);

    void processReplicationMessage(const char * replication_message, size_t size);

    bool isSyncAllowed(Int32 relation_id, const String & relation_name, bool is_relation_message = false);

    static void insertDefaultValue(StorageData & storage_data, size_t column_idx);
    /// Returns true if a source-value conversion failure was replaced with the column default.
    bool insertValue(StorageData & storage_data, const std::string & value, size_t column_idx);
    void preserveUnchangedToastValues(StorageData & storage_data, StorageData::Buffer & buffer);

    enum class PostgreSQLQuery : uint8_t
    {
        INSERT,
        UPDATE,
        DELETE
    };

    size_t readTupleData(
        StorageData & storage_data,
        const char * message,
        size_t & pos,
        size_t size,
        PostgreSQLQuery type,
        bool old_value = false,
        std::optional<size_t> key_source_row_idx = {});

    /// Checks the TupleData at `pos` without applying it, and returns the position after it.
    static size_t checkTupleData(const char * message, size_t pos, size_t size, size_t expected_num_columns);

    template<typename T>
    static T unhexN(const char * message, size_t pos, size_t n);
    static void readString(const char * message, size_t & pos, size_t size, String & result);
    static Int64 readInt64(const char * message, size_t & pos, size_t size);
    static Int32 readInt32(const char * message, size_t & pos, size_t size);
    static Int16 readInt16(const char * message, size_t & pos, size_t size);
    static Int8 readInt8(const char * message, size_t & pos, size_t size);

    /// See `table_to_relation_id`.
    void setSourceRelation(const String & table_name, Int32 relation_id);

    /// Whether the relation currently has the name of the table in PostgreSQL. A separate connection is used, because
    /// `connection` streams the replication changes.
    [[nodiscard]] bool relationCurrentlyHasName(Int32 relation_id, const String & table_name) const;

    void markTableAsSkipped(
        Int32 relation_id,
        const String & relation_name,
        const String & skip_reason = "because its structure has changes");

    LoggerPtr log;
    ContextPtr context;
    const std::string replication_slot_name, publication_name;

    bool committed = false;

    std::shared_ptr<postgres::Connection> connection;

    std::string current_lsn, final_lsn;

    /// `_version` of the changes of the current transaction: the LSN of its commit record, from the `Begin` message.
    UInt64 lsn_value;

    /// The position of the commit record of the current transaction, from its `Begin` message. A snapshot exported at
    /// a position contains exactly the transactions that committed before it, so this position, and not the position
    /// of a change, decides whether the change is already in the snapshot of a table: a change can be written to WAL
    /// before the snapshot position by a transaction that commits after it.
    Int64 transaction_commit_lsn = 0;

    size_t max_block_size;

    bool schema_as_a_part_of_table_name;

    String table_to_insert;

    /// List of tables which need to be synced after last replication stream.
    /// Holds `postgres_table_name` set.
    std::unordered_set<std::string> tables_to_sync;

    /// `postgres_table_name` -> StorageData.
    Storages storages;

    std::unordered_map<Int32, String> relation_id_to_name;

    /// `postgres_relation_id` -> `start_lsn`
    /// skip_list contains relation ids for tables on which ddl was performed, which can break synchronization.
    /// This breaking changes are detected in replication stream in according replication message and table is added to skip list.
    /// After it is finished, a temporary replication slot is created with 'export snapshot' option, and start_lsn is returned.
    /// Skipped tables are reloaded from snapshot (nested tables are also updated). Afterwards, if a replication message is
    /// related to a table in a skip_list, we compare current lsn with start_lsn, which was returned with according snapshot.
    /// If transaction_commit_lsn >= table_start_lsn, we can safely remove table from skip list and continue its synchronization.
    /// No needed message, related to reloaded table will be missed, because messages are not consumed in the meantime,
    /// i.e. we will not miss the first start_lsn position for reloaded table.
    std::unordered_map<Int32, String> skip_list;

    /// `postgres_table_name` -> `start_lsn`
    /// For dynamically added tables. A new table is loaded via snapshot and we get a start lsn position.
    /// Once consumer reaches this position, it starts applying replication messages to this table.
    /// Inside replication handler we have to ensure that replication consumer does not read data from wal
    /// while the process of adding a table to replication is not finished,
    /// because we might go beyond this start lsn position before consumer knows that a new table was added.
    std::unordered_map<String, String> waiting_list;

    /// `postgres_table_name` -> the latest `Relation` message received for a table of `waiting_list` in a transaction that
    /// committed before its start lsn.
    /// It is not checked against the nested table on arrival: the snapshot may have been taken after a schema change, so an
    /// earlier column layout is expected to differ. `pgoutput` sends a `Relation` message only before the first change after
    /// a schema change, so the changes after the start lsn may come without one and need this layout. It is processed when
    /// the table reaches its start lsn, unless a newer `Relation` message arrives by then.
    std::unordered_map<String, String> pending_relation_messages;

    /// The table whose message of `pending_relation_messages` is being processed at its start lsn. The message may name
    /// the source relation of the table by a name it had before the snapshot of the table.
    String replayed_relation_table_name;

    /// `postgres_table_name` -> the identifier (`pg_class.oid`) of the PostgreSQL relation the table replicates, and the
    /// reverse mapping. An entry outlives the storage of the table (a skipped or detached table), and is replaced when the
    /// table is added again.
    /// A `Relation` message carries the name the relation had at that position of WAL, which is not necessarily the name
    /// it had when the table was loaded: a relation can be renamed and renamed back, and another published relation can
    /// carry the name of a replicated table for a while (or permanently, in another schema, as the schema is not a part of
    /// the table name in the single-schema modes). So a relation is matched to a table by its identifier, not by its name:
    /// - a message of the relation of a table under another name belongs to that table. Before the start lsn of the table
    ///   (see `waiting_list`) it is a historical name, and the snapshot already contains its changes. Otherwise the relation
    ///   was renamed, and the table is skipped, as its changes cannot be told from the ones of the table that has its name now;
    /// - a message of another relation under the name of a table is foreign to it (see `foreign_relation_ids`).
    std::unordered_map<String, Int32> table_to_relation_id;
    std::unordered_map<Int32, String> relation_id_to_table;

    /// The relations whose latest `Relation` message had the name of a replicated table, but not its identifier.
    /// Their changes are ignored: applying them to the table would add rows that its source never had.
    std::unordered_set<Int32> foreign_relation_ids;

    /// Since replication may be some time behind, we need to ensure that replication messages for deleted tables are ignored.
    std::unordered_set<String> deleted_tables;
};
}
