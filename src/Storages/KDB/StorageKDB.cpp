#include <Storages/KDB/StorageKDB.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/KDB/KDBColumnReader.h>
#include <Storages/KDB/KDBSettings.h>
#include <Storages/KDB/KDBWriter.h>
#include <Storages/StorageFactory.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <base/pathToString.h>

#include <fmt/ranges.h>

#include <filesystem>
#include <mutex>


namespace fs = std::filesystem;

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_kdb;
    extern const SettingsUInt64Auto schema_inference_make_columns_nullable;
}

namespace KDBSetting
{
    extern const KDBSettingsString compression_method;
    extern const KDBSettingsUInt64 compression_level;
    extern const KDBSettingsUInt64 compression_block_size;
    extern const KDBSettingsUInt64 max_repeated_objects_size;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int FILE_DOESNT_EXIST;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

using namespace KDB;

[[noreturn]] void throwTableDoesNotExist(const StorageKDB::Configuration & configuration)
{
    if (configuration.table_name.empty())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The kdb+ table {} does not exist", configuration.path);
    throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
        "The kdb+ database {} does not have the table {}", configuration.path, configuration.table_name);
}

/// The column of the partition of a partitioned table, for `rows` rows of a partition.
ColumnPtr makePartitionColumn(PartitionKind kind, Int64 value, size_t rows)
{
    DataTypePtr type = getPartitionDataType(kind);
    return type->createColumnConst(rows, Field(value))->convertToFullColumnIfConst();
}

/// What the sources of a query that reads a splayed or a partitioned table share.
struct ReadState
{
    struct Task
    {
        size_t part = 0;
        UInt64 offset = 0;
        UInt64 rows = 0;
    };

    ReadState(TableLocation location_, const Block & header_, size_t max_block_size_, UInt64 max_repeated_objects_size_)
        : location(std::move(location_))
        , header(header_)
        , max_block_size(std::max<size_t>(max_block_size_, 1))
        , max_repeated_objects_size(max_repeated_objects_size_)
    {
    }

    /// The next rows to read. The number of rows of a table is the number of rows of its first column
    /// at the moment when the first of the rows are asked for: what is appended later is not read.
    std::optional<Task> getTask()
    {
        std::lock_guard lock(mutex);
        while (current_offset >= current_rows)
        {
            if (next_part >= location.parts.size())
                return {};
            current_part = next_part++;
            current_rows = countSplayedTableRows(location.parts[current_part].path);
            current_offset = 0;
        }

        Task task;
        task.part = current_part;
        task.offset = current_offset;
        task.rows = std::min<UInt64>(max_block_size, current_rows - current_offset);
        current_offset += task.rows;
        return task;
    }

    const TableLocation location;
    const Block header;
    const size_t max_block_size;
    const UInt64 max_repeated_objects_size;
    SymbolDomainCache domains;

private:
    std::mutex mutex;
    size_t next_part = 0;
    size_t current_part = 0;
    UInt64 current_rows = 0;
    UInt64 current_offset = 0;
};

class KDBSource final : public ISource
{
public:
    explicit KDBSource(std::shared_ptr<ReadState> state_)
        : ISource(std::make_shared<const Block>(state_->header)), state(std::move(state_))
    {
    }

    [[nodiscard]] String getName() const override { return "KDB"; }

protected:
    Chunk generate() override
    {
        auto task = state->getTask();
        if (!task)
            return {};

        const TablePart & part = state->location.parts[task->part];
        if (!open_part || *open_part != task->part)
        {
            readers.clear();
            part_columns.clear();
            for (auto & name : readColumnNames(part.path))
                part_columns.insert(std::move(name));
            open_part = task->part;
        }

        bool is_partitioned = state->location.form == TableForm::Partitioned;
        const char * partition_column_name = partitionColumnName(state->location.partition_kind);

        Columns columns;
        columns.reserve(state->header.columns());
        for (const auto & column : state->header)
        {
            if (is_partitioned && column.name == partition_column_name)
            {
                /// The partition is not a file: it is the name of the directory.
                columns.push_back(convertColumn(
                    makePartitionColumn(state->location.partition_kind, part.partition_value, task->rows),
                    getPartitionDataType(state->location.partition_kind),
                    column.type));
                continue;
            }

            if (!part_columns.contains(column.name))
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                    "The kdb+ table in the directory {} does not have the column {}", part.path, column.name);

            auto & reader = readers[column.name];
            if (!reader)
                reader = std::make_unique<ColumnReader>(
                    pathToString(pathFromString(part.path) / column.name), state->location.root, state->domains, tryGetKindForDataType(column.type));

            columns.push_back(convertColumn(
                reader->read(task->offset, task->rows, state->max_repeated_objects_size), reader->getKind(), column.type));
        }

        return Chunk(std::move(columns), task->rows);
    }

private:
    std::shared_ptr<ReadState> state;
    std::optional<size_t> open_part;
    SetWithMemoryTracking<String> part_columns;
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<ColumnReader>> readers;
};

/// A flat table is a serialized object, so it is loaded as a whole.
class KDBFlatSource final : public ISource
{
public:
    KDBFlatSource(const Block & header_, String path_, size_t max_block_size_)
        : ISource(std::make_shared<const Block>(header_)), header(header_), path(std::move(path_))
        , max_block_size(std::max<size_t>(max_block_size_, 1))
    {
    }

    [[nodiscard]] String getName() const override { return "KDBFlat"; }

protected:
    Chunk generate() override
    {
        if (!loaded)
        {
            loaded = true;
            FlatTable table = readFlatTable(path, [&](const String & name)
            {
                FlatColumnRequest request;
                if (const auto * column = header.findByName(name))
                {
                    request.needed = true;
                    request.hint = tryGetKindForDataType(column->type);
                }
                return request;
            });

            rows = table.rows;
            for (const auto & column : header)
            {
                size_t pos = 0;
                while (pos < table.columns.size() && table.columns[pos].name != column.name)
                    ++pos;
                if (pos == table.columns.size())
                    throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                        "The kdb+ table in the file {} does not have the column {}", path, column.name);
                columns.push_back(convertColumn(table.data[pos], table.columns[pos].kind, column.type));
            }
        }

        if (offset >= rows)
            return {};

        size_t count = std::min<UInt64>(max_block_size, rows - offset);
        Columns res;
        res.reserve(columns.size());
        for (const auto & column : columns)
            res.push_back(column->cut(offset, count));
        offset += count;
        return Chunk(std::move(res), count);
    }

private:
    Block header;
    String path;
    size_t max_block_size;
    bool loaded = false;
    Columns columns;
    UInt64 rows = 0;
    UInt64 offset = 0;
};

class ReadFromKDB final : public SourceStepWithFilter
{
public:
    ReadFromKDB(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        StorageKDB::Configuration configuration_,
        size_t max_block_size_,
        size_t num_streams_)
        : SourceStepWithFilter(
            std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(column_names_)),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , configuration(std::move(configuration_))
        , max_block_size(max_block_size_)
        , num_streams(num_streams_)
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromKDB"; }

    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));
        if (!filter_actions_dag)
            return;

        locate();
        if (location->form != TableForm::Partitioned)
            return;

        /// The partitions are chosen by the conditions on the column of the partition, if the table has this column.
        String partition_column_name = partitionColumnName(location->partition_kind);
        const auto & columns = storage_snapshot->metadata->getColumns();
        if (!columns.hasPhysical(partition_column_name))
            return;

        /// The conditions that need this column and nothing else. The table can declare the column with another type
        /// than the one of the values of the partitions, and the conditions of the query are on the type of the table.
        DataTypePtr declared_type = columns.getPhysical(partition_column_name).type;
        Block block;
        block.insert({declared_type->createColumn(), declared_type, partition_column_name});
        auto partition_filter_dag
            = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block, context);
        if (!partition_filter_dag)
            return;
        auto partition_filter = VirtualColumnUtils::buildFilterExpression(std::move(*partition_filter_dag), context);

        /// The values of the partitions, as a query reads them from the column, and the positions of the partitions.
        DataTypePtr partition_type = getPartitionDataType(location->partition_kind);
        auto partition_values = partition_type->createColumn();
        auto positions = ColumnUInt64::create();
        for (size_t i = 0; i < location->parts.size(); ++i)
        {
            partition_values->insert(Field(location->parts[i].partition_value));
            positions->insertValue(i);
        }

        /// The conditions were taken for a block of the first column alone, so they do not see the second one,
        /// whatever columns the table has.
        block.getByPosition(0).column = convertColumn(std::move(partition_values), partition_type, declared_type);
        block.insert({std::move(positions), make_intrusive<DataTypeUInt64>(), "_position"});
        VirtualColumnUtils::filterBlockWithExpression(partition_filter, block);

        const auto & kept_positions = assert_cast<const ColumnUInt64 &>(*block.getByPosition(1).column).getData();
        VectorWithMemoryTracking<TablePart> parts;
        parts.reserve(kept_positions.size());
        for (UInt64 position : kept_positions)
            parts.push_back(std::move(location->parts[position]));
        location->parts = std::move(parts);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        locate();
        const Block & header = *getOutputHeader();

        if (location->form == TableForm::Flat)
        {
            pipeline.init(Pipe(std::make_shared<KDBFlatSource>(header, location->path, max_block_size)));
            return;
        }

        /// Every source opens the files that it reads, so there is no use of more sources than partitions,
        /// unless the table is one directory that all sources read.
        auto state = std::make_shared<ReadState>(std::move(*location), header, max_block_size, configuration.max_repeated_objects_size);
        location.reset();

        Pipes pipes;
        size_t streams = std::max<size_t>(num_streams, 1);
        for (size_t i = 0; i < streams; ++i)
            pipes.emplace_back(std::make_shared<KDBSource>(state));
        pipeline.init(Pipe::unitePipes(std::move(pipes)));
    }

private:
    void locate()
    {
        if (location)
            return;
        location = StorageKDB::locateTable(configuration);
        if (!location->exists)
            throwTableDoesNotExist(configuration);
    }

    StorageKDB::Configuration configuration;
    size_t max_block_size;
    size_t num_streams;
    std::optional<TableLocation> location;
};

class KDBSink final : public SinkToStorage
{
public:
    KDBSink(SharedHeader header, std::unique_ptr<TableWriter> writer_)
        : SinkToStorage(std::move(header)), writer(std::move(writer_))
    {
    }

    [[nodiscard]] String getName() const override { return "KDBSink"; }

protected:
    void consume(Chunk & chunk) override
    {
        writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
    }

    void onFinish() override
    {
        writer->finish();
    }

private:
    std::unique_ptr<TableWriter> writer;
};

}


StorageKDB::StorageKDB(
    const StorageID & table_id_,
    const Configuration & configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    const ASTPtr & partition_by,
    ContextPtr context)
    : IStorage(table_id_)
    , configuration(configuration_)
{
    configuration.requested_partition_kind = parsePartitionBy(partition_by);

    StorageInMemoryMetadata metadata;
    metadata.setColumns(columns_.empty() ? getTableStructureFromData(configuration, context) : columns_);
    metadata.setConstraints(constraints_);
    metadata.setComment(comment);
    setInMemoryMetadata(metadata);
}

void StorageKDB::checkDefinitionOfNewTable(ContextPtr context) const
{
    auto metadata = getInMemoryMetadataPtr(context, false);
    const auto & columns = metadata->getColumns();

    String partition_column_name;
    if (configuration.requested_partition_kind)
    {
        /// What `PARTITION BY` requires whatever files there are. A table without it could be created,
        /// and then no query could insert into it.
        partition_column_name = partitionColumnName(*configuration.requested_partition_kind);
        if (configuration.table_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A kdb+ table with PARTITION BY {} is a table of a partitioned database: "
                "specify the directory of the database and the name of the table",
                partition_column_name);

        if (!columns.hasPhysical(partition_column_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A kdb+ table with PARTITION BY {} has to have the column `{}` that is stored (not `ALIAS` or `EPHEMERAL`), "
                "and the columns that it stores are: {}",
                partition_column_name, partition_column_name, fmt::join(columns.getNamesOfPhysical(), ", "));
    }

    /// What is wrong with the path or with the name of the table is found as every query to the table would find it.
    TableLocation location = locateTable(configuration);

    /// The rest is what `write` requires of a table that it creates, so that a table that no `INSERT` can write is not created.
    /// A table with files can be read with other types of its columns, with any type of the column of its partitions
    /// and with only this column, so this is only for a table that does not exist yet: inserting into it is the only use it has.
    if (location.exists)
        return;

    NamesAndTypesList stored_columns = columns.getAllPhysical();
    if (configuration.requested_partition_kind)
    {
        if (stored_columns.size() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A partitioned kdb+ table has to have columns besides the column of its partitions");
        checkTypeOfPartitionColumnToInsert(*configuration.requested_partition_kind, columns.getPhysical(partition_column_name).type);
        /// It is not a file: its values are the names of the directories of the partitions.
        stored_columns.remove_if([&](const NameAndTypePair & column) { return column.name == partition_column_name; });
    }
    checkColumnsOfNewTable(stored_columns, location.path);

    /// The directory of a table that is not partitioned is known now, so it is checked as the first `INSERT` would check it.
    /// The directories of a partitioned table are created in the directory of the database, when the rows tell the partitions.
    if (configuration.requested_partition_kind)
        checkPlaceForNewDirectories(location.root);
    else
        checkDirectoryForNewTable(location.path);
}

std::optional<PartitionKind> StorageKDB::parsePartitionBy(const ASTPtr & partition_by)
{
    if (!partition_by)
        return {};

    if (const auto * identifier = partition_by->as<ASTIdentifier>())
    {
        for (auto kind : {PartitionKind::Date, PartitionKind::Month, PartitionKind::Year, PartitionKind::Int})
            if (identifier->name() == partitionColumnName(kind))
                return kind;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "A kdb+ table is partitioned by a column with the name `date`, `month`, `year` or `int`: the name tells the kind of the partitions. "
        "Got: PARTITION BY {}", partition_by->formatForErrorMessage());
}

TableLocation StorageKDB::locateTable(const Configuration & configuration)
{
    return KDB::locateTable(configuration.path, configuration.table_name, configuration.policy, configuration.requested_partition_kind);
}

StorageKDB::Configuration StorageKDB::getConfiguration(ASTs & args, const KDBSettings & settings, ContextPtr context)
{
    if (args.empty() || args.size() > 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "The `KDB` table engine and the `kdb` table function require 1 or 2 arguments: "
            "the path and, for a table of a database, the name of the table");

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    String path = checkAndGetLiteralArgument<String>(args[0], "path");
    String table_name;
    if (args.size() == 2)
    {
        table_name = checkAndGetLiteralArgument<String>(args[1], "table");
        if (table_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a kdb+ table is empty");
    }

    Configuration res;

    /// Like the other table engines that work with files: in the server, only the files inside of `user_files_path` can be used.
    String configured_user_files_path = context->getUserFilesPath();
    String user_files_path = pathToString(fs::weakly_canonical(pathFromString(configured_user_files_path)));
    res.policy.restricted = context->getApplicationType() == Context::ApplicationType::SERVER;
    res.policy.user_files_path = user_files_path;
    res.policy.configured_user_files_path = configured_user_files_path;

    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path to a kdb+ table is empty");
    fs::path full_path = pathFromString(path);
    if (full_path.is_relative())
        full_path = pathFromString(user_files_path) / full_path;
    res.path = pathToString(full_path);
    res.table_name = table_name;

    res.compression.algorithm = parseCompressionAlgorithm(settings[KDBSetting::compression_method]);
    UInt64 level = settings[KDBSetting::compression_level];
    if (level > std::numeric_limits<UInt8>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The compression level {} is too high for kdb+ files", level);
    res.compression.level = static_cast<UInt8>(level);
    res.compression.block_size = settings[KDBSetting::compression_block_size];
    validateCompressionParams(res.compression);
    res.max_repeated_objects_size = settings[KDBSetting::max_repeated_objects_size];

    return res;
}

ColumnsDescription StorageKDB::getTableStructureFromData(
    const Configuration & configuration, ContextPtr context, const ColumnsDescription & hint)
{
    TableLocation location = locateTable(configuration);
    if (!location.exists)
        throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
            "The kdb+ table {}{}{} does not exist, so its columns are not known. "
            "To create it, insert the result of a SELECT query or specify the columns in a CREATE TABLE query with the `KDB` engine",
            configuration.path, configuration.table_name.empty() ? "" : " / ", configuration.table_name);

    /// The values of many types of kdb+ can be nulls, and nothing in a file tells if a column has nulls.
    bool make_nullable = context->getSettingsRef()[Setting::schema_inference_make_columns_nullable].valueOr(2) != 0;

    NamesAndTypesList columns;
    /// The columns whose files do not tell what they hold.
    NameSet columns_of_any_lists;
    switch (location.form)
    {
        case TableForm::Flat:
        {
            FlatTable table = readFlatTable(location.path, [](const String &)
            {
                FlatColumnRequest request;
                request.kind_needed = true;
                return request;
            });
            for (const auto & column : table.columns)
                columns.emplace_back(column.name, getDataType(column.kind, make_nullable));
            break;
        }
        case TableForm::Splayed:
        case TableForm::Partitioned:
        {
            /// The columns of a partitioned table are the columns in its latest partition, as it is in kdb+.
            SymbolDomainCache domains;
            TableColumns table_columns = readSplayedTableColumns(location.parts.back().path, location.root, domains);

            /// The column of the partitions is the first one. If the directories of the table have a column with its name,
            /// that column is not seen.
            String partition_column_name;
            if (location.form == TableForm::Partitioned)
            {
                partition_column_name = partitionColumnName(location.partition_kind);
                columns.emplace_back(partition_column_name, getPartitionDataType(location.partition_kind));
            }

            for (const auto & column : table_columns)
            {
                if (column.name == partition_column_name)
                    continue;

                columns.emplace_back(column.name, getDataType(column.kind, make_nullable));
                if (!column.kind_is_told)
                    columns_of_any_lists.insert(column.name);
            }
            break;
        }
    }

    if (columns.empty())
        throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE, "The kdb+ table {} has no columns", location.path);

    if (!columns_of_any_lists.empty() && hint.size() == columns.size())
    {
        auto hinted = hint.begin();
        for (auto & column : columns)
        {
            /// Only a type of lists can be the type of a column of lists.
            if (columns_of_any_lists.contains(column.name))
            {
                auto kind = tryGetKindForDataType(hinted->type);
                if (kind && kind->depth > 0)
                    column.type = hinted->type;
            }
            ++hinted;
        }
    }
    return ColumnsDescription(columns);
}

void StorageKDB::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum,
    size_t max_block_size,
    size_t num_streams)
{
    query_plan.addStep(std::make_unique<ReadFromKDB>(
        column_names, query_info, storage_snapshot, context, configuration, max_block_size, num_streams));
}

SinkToStoragePtr StorageKDB::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, bool)
{
    /// What is found here tells the columns that the query has to insert, and what cannot be inserted is refused before
    /// the query does its work. The table is found again before every block is written: see `TableWriter::refreshLocation`.
    const auto & requested_partition_kind = configuration.requested_partition_kind;
    std::optional<PartitionKind> partition_kind
        = getPartitionKindForInsert(locateTable(configuration), configuration.table_name, requested_partition_kind);

    /// All columns that are stored: a `MATERIALIZED` column is calculated by the query and written as the other columns are.
    Block header = metadata_snapshot->getSampleBlock();
    if (partition_kind)
    {
        String partition_column_name = partitionColumnName(*partition_kind);
        if (!header.has(partition_column_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The kdb+ table is partitioned by `{}`, so the table has to have the column `{}` to insert into it",
                partition_column_name, partition_column_name);
        if (header.columns() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A partitioned kdb+ table has to have columns besides the column of its partitions");
        checkTypeOfPartitionColumnToInsert(*partition_kind, header.getByName(partition_column_name).type);
    }

    return std::make_shared<KDBSink>(
        std::make_shared<const Block>(header),
        std::make_unique<TableWriter>(
            configuration.path, configuration.table_name, requested_partition_kind, partition_kind,
            header, configuration.compression, configuration.policy));
}

std::optional<UInt64> StorageKDB::totalRows(ContextPtr) const
{
    TableLocation location = locateTable(configuration);
    /// A flat table has to be loaded to tell the number of its rows.
    if (!location.exists || location.form == TableForm::Flat)
        return {};

    UInt64 rows = 0;
    for (const auto & part : location.parts)
        rows += countSplayedTableRows(part.path);
    return rows;
}


void registerStorageKDB(StorageFactory & factory);
void registerStorageKDB(StorageFactory & factory)
{
    factory.registerStorage("KDB", [](const StorageFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_kdb])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The `KDB` table engine is experimental. Set the setting `enable_kdb` to enable it");

        if (args.storage_def->order_by || args.storage_def->primary_key || args.storage_def->sample_by)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `KDB` table engine does not support ORDER BY, PRIMARY KEY and SAMPLE BY");

        KDBSettings settings;
        settings.loadFromQuery(*args.storage_def);

        auto configuration = StorageKDB::getConfiguration(args.engine_args, settings, args.getLocalContext());
        /// A table is not created over the files that the server must not use.
        /// A table that exists is loaded anyway: every query to it checks the path.
        if (isFreshDefinition(args.mode))
            configuration.policy.check(configuration.path);

        auto storage = std::make_shared<StorageKDB>(
            args.table_id,
            configuration,
            args.columns,
            args.constraints,
            args.comment,
            args.storage_def->partition_by ? args.storage_def->partition_by->ptr() : nullptr,
            args.getContext());

        /// Like the check of the path: a table that exists is loaded anyway, and its queries tell what is wrong with it.
        if (isFreshDefinition(args.mode))
            storage->checkDefinitionOfNewTable(args.getContext());

        return storage;
    },
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        /// For `PARTITION BY`.
        .supports_sort_order = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::FILE,
        .has_builtin_setting_fn = KDBSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
The `KDB` engine reads and writes the tables that kdb+ and KDB-X keep on disk: splayed tables, the tables of partitioned and segmented databases, and tables that are serialized into one file.

ClickHouse reads and writes the files itself. Neither kdb+ nor its libraries are needed, and the data does not go through a kdb+ process.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `KDB` table engine and the `kdb` table function with the setting [enable_kdb](/reference/settings/session-settings/enable#enable_kdb):

`SET enable_kdb = 1`.
</Info>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name
(
    name1 type1,
    name2 type2,
    ...
) ENGINE = KDB(path[, table])
[PARTITION BY date | month | year | int]
[SETTINGS name=value, ...]
```

The list of columns can be omitted if the kdb+ table exists: then the columns are the ones that are found in its files, with the types from the section [Data types](#data-types).

If the columns are listed:

- The names of the columns have to be the names of the columns of the kdb+ table. To read, a subset of the columns can be listed, in any order. To insert, all columns of the kdb+ table have to be listed.
- A column with a `DEFAULT` or a `MATERIALIZED` expression is a column of the kdb+ table as any other: its values are calculated by the query that inserts and written to the file of the column. A column with an `ALIAS` expression is not stored.
- The types of the columns may differ from the types that correspond to the types in kdb+. A value is converted with the rules of [CAST](/reference/functions/regular-functions/type-conversion-functions#CAST). An integer that does not fit into the type of the file of a column is not inserted: the query fails. Neither is a string that is not a value of that type, such as `'abc'` or an empty string for a column of `int`: it is not written as a null. To write a null, insert `NULL`.
- If a column is not [Nullable](/reference/data-types/nullable), a null of `short`, `int`, `long` and of the temporal types of kdb+ is read as the default value of the type of the column: a zero, an empty string, the first date of the type. In a column of a type that holds `NULL` without being `Nullable`, such as [Variant](/reference/data-types/variant), it is `NULL`. The nulls of the other types of kdb+ are values in ClickHouse (see [Nulls and infinities](#nulls-and-infinities)), and they are converted as these values: the null of `float` is `nan` in a column of `String`.

**Engine Parameters**

- `path` — The path to a table or to a database (see [Tables on disk](#tables-on-disk)). On a server it has to be inside of [user_files_path](/reference/settings/server-settings/settings/user#user_files_path), and a path that is not absolute is a path in that directory. `clickhouse-local` uses any path. A symbolic link inside of `user_files_path` is followed, as it is for the [file](/reference/functions/table-functions/file) table function, so a database can be on another disk. A `..` after a link is taken from where the link leads to, and the path that it gives has to be inside of `user_files_path`. If `user_files_path` itself is a symbolic link, or goes through one, an absolute path can be written both ways: as it is in the configuration, and with the links followed.
- `table` — The name of a table of the database at `path`. Optional.

The files do not belong to the table of ClickHouse: `DROP TABLE` does not remove them, and several tables can be created over the same files.

## Tables on disk {#tables-on-disk}

| Arguments | What is on disk | kdb+ table |
|-----------|-----------------|------------|
| `KDB('/db/trade')` | `/db/trade` is a directory with the file `.d`. | A splayed table: a file for every column. |
| `KDB('/db', 'trade')` | `/db/trade` is such a directory. | The same table. |
| `KDB('/db', 'trade')` | `/db` has the directories `2024.01.02/trade`, `2024.01.03/trade`, ... | A table of a partitioned database. |
| `KDB('/db', 'trade')` | `/db` has the file `par.txt`. | A table of a segmented database. |
| `KDB('/db/trades')` | `/db/trades` is a file. | A table, or a keyed table, that is serialized into a file. Such a table can only be read, and it is loaded into memory as a whole. |

A table that does not exist yet is created by the first `INSERT`, in a directory that does not exist or is empty. A directory that has files and does not have the file `.d` is not a table, and nothing is written there: the `INSERT` fails.

The columns of symbols of kdb+ tables are enumerations over a list of symbols, usually the file `sym` in the directory of the database. ClickHouse looks for the file with the name of the list in the directory that is `path` if `table` is specified, and in the parent directory of the table otherwise: `KDB('/db/trade')` and `KDB('/db', 'trade')` are the same table with the same lists of symbols. New symbols are appended to the file, as kdb+ does it. A table with a column of symbols cannot have the name of the list (`sym`): the list is the file with this name in the directory of the database, where the tables are looked for by their names.

The directory of a table inside of a partition (`/db/2024.01.02/trade`) is not a table by itself: its lists of symbols are in the directory of the database, not in the directory of the partition, and nothing tells if a directory is a partition or a database. Read a partition as a table of the database, `KDB('/db', 'trade')`, with a condition on the column of the partitions. If a column has symbols of a list that is not found, a query that reads the column fails, and so does an `INSERT` into a table that has rows: a new list is created only for the columns that have no rows yet.

### Partitioned databases {#partitioned-databases}

The partitions of a database are the directories that are named as a date (`2024.01.02`), a month (`2024.01`), a year (`2024`) or a number (`17`). The names tell the kind of the partitions, the same for all tables of a database: by date if there are dates, by month if there are months, by year if all names are numbers of four digits, and by number otherwise.

The value of the partition is not in the files. It is the first column of the table, with the name that kdb+ gives it:

| Partitions | Column  | Type of the column                         |
|------------|---------|--------------------------------------------|
| By date    | `date`  | `Date32`                                   |
| By month   | `month` | `Date32`, the first day of the month       |
| By year    | `year`  | `Int32`                                    |
| By number  | `int`   | `Int64`                                    |

The conditions of a query on this column tell which partitions to read. The files of the other partitions are not opened.

The columns of a partitioned table are the columns of its latest partition, as it is in kdb+. If a partition does not have a column that a query reads, the query fails.

To create a partitioned table, specify the directory of the database, the name of the table, and `PARTITION BY` with the name of the column of the partitions:

```sql
CREATE TABLE trade (date Date32, sym LowCardinality(String), price Float64, size Int64)
ENGINE = KDB('/db', 'trade') PARTITION BY date;
```

A `CREATE TABLE` query with `PARTITION BY` is refused if it does not specify the name of the table, or if the table does not have the column of the partitions among the columns that it stores: nothing could be inserted into such a table. If the table does not exist on disk yet, it is also refused if the type of the column of the partitions is not one that an `INSERT` takes (see below), or if the table stores no other column. A table over the files that exist can be for reading, so it can declare the column of the partitions with another type, or only this column.

A `CREATE TABLE` query finds the table as the queries to it do, so it is refused if the name of the table cannot be a name of a kdb+ table, or if the path is not a place for a table. If the table does not exist on disk yet, only an `INSERT` can use it, so the query is also refused if an `INSERT` could not create the table: a column has a type that is not stored in kdb+ tables or a name that cannot be the name of a file, the directory of the table has something that is not a table, or something on the way to the directory is not a directory (see "Inserting"). The directories of a partitioned table are in its partitions, so they are checked by the `INSERT` that creates them.

An `INSERT` creates the directories of the new partitions and appends rows to the tables in the partitions that exist. The partitions by year are from 0 to 9999, and the partitions by number are from 0 to 2147483647.

The values of the column of the partitions that an `INSERT` gets have to be of the type `Date` or `Date32` for `date` and `month`, and integers for `year` and `int`: convert the values of other types in the query. A value that cannot be a partition, such as the year 10000 or a negative number, is not inserted, and neither are the other rows of its block: the query fails.

A name of four digits is a year, and it is a number as well, so the names do not always tell if the partitions are years or numbers. If all names are numbers, `PARTITION BY year` or `PARTITION BY int` decides for the table: in the `CREATE TABLE` query of a `KDB` table, or in an `INSERT` into the `kdb` table function. A table that is partitioned by year has the partitions with the names of four digits only, and a table that is partitioned by number has all of them. Without `PARTITION BY`, the names decide, as they do for kdb+: a query that reads a table with the `kdb` table function gets the column `year` if all names have four digits, and the column `int` otherwise.

A partition has a table if the directory of the table has the file `.d` there. An `INSERT` writes this file last, under another name (`.d.tmp`), and gives it its name when it is complete, so a table in a partition that is being written for the first time is not seen until all of it is there. A file `.d` that is empty, lists no columns or ends in the middle of a name is an error, not a table without columns.

### Segmented databases {#segmented-databases}

If the directory of the database has the file `par.txt`, its lines are the directories of the segments, where the partitions are. A line is an absolute path or a path from the directory of the database. On a server every segment has to be inside of `user_files_path` as well. A directory that is listed twice, in whatever way it is written, is an error: the rows of its tables would be read twice.

A new partition is created in the segment with the number that is the remainder of the division of the value of the partition, as kdb+ counts it, by the number of the segments. It is what `.Q.par` of kdb+ does.

## Data types {#data-types}

### Reading {#data-types-reading}

| kdb+                                  | ClickHouse                                  |
|---------------------------------------|---------------------------------------------|
| `boolean`                             | `Bool`                                      |
| `guid`                                | `UUID`                                      |
| `byte`                                | `UInt8`                                     |
| `short`                               | `Int16`                                     |
| `int`                                 | `Int32`                                     |
| `long`                                | `Int64`                                     |
| `real`                                | `Float32`                                   |
| `float`                               | `Float64`                                   |
| `char`                                | `FixedString(1)`                            |
| `symbol`, an enumeration              | `LowCardinality(String)`                    |
| `timestamp`                           | `DateTime64(9, 'UTC')`                      |
| `month`                               | `Date32`, the first day of the month        |
| `date`                                | `Date32`                                    |
| `datetime`                            | `DateTime64(3, 'UTC')`                      |
| `timespan`                            | `Time64(9)`                                 |
| `minute`, `second`                    | `Time`                                      |
| `time`                                | `Time64(3)`                                 |
| A list of `char` (a string)           | `String`                                    |
| A list of values of another type      | `Array(T)`; a symbol in a list is a `String` |
| A list of lists                       | `Array(Array(T))`, `Array(String)`          |

A column whose rows are lists has to have lists of one type in all rows. The first list that has a type tells it, wherever it is in the column: a list with values, or an empty vector, which has the type of its values in kdb+ (an empty string is an empty vector of characters). The empty lists without a type (`()` in q) before it tell nothing: they are looked through, and they are read as the empty lists of the type that is found. In the rows after it, an empty vector of any type is read as an empty list as well. A column with rows of different types, with dictionaries or with tables in its rows cannot be read, but it does not prevent from reading the other columns of the table. Create a `KDB` table with the columns listed in the `CREATE TABLE` query: without that column, or with it, and do not select it then. The columns of a table with dictionaries or tables in the rows of a column are not found automatically, so the `kdb` table function does not read such table.

If all lists of a column are empty lists without a type, or the table has no rows, nothing tells what the lists are made of. In a partitioned table it is the latest partition that tells the columns, so it is enough that all lists of the column are such lists there: if the earlier partitions have lists with values, list the columns in a `CREATE TABLE` query. Such a column is a column of strings, unless the column is told to be an array: in the list of the columns of a `CREATE TABLE` query, or by the type of the column that an `INSERT` into the `kdb` table function inserts.

### Nulls and infinities {#nulls-and-infinities}

The nulls of kdb+ are values of the type: the smallest number of `short`, `int`, `long` and of the temporal types, a NaN of `real` and `float`, the empty symbol, the space of `char`, the zero `guid`. `boolean` and `byte` have no null.

- The types whose null is not a value of the type in ClickHouse are read as [Nullable](/reference/data-types/nullable): `short`, `int`, `long`, and the temporal types. This is controlled by the setting [schema_inference_make_columns_nullable](/reference/settings/formats/schema-inference#schema_inference_make_columns_nullable): if it is `0`, they are not `Nullable`, and a null is the default value of the type.
- `real`, `float`, `symbol`, `char` and `guid` are not read as `Nullable`: their null is a NaN, an empty string, a space and a zero UUID in ClickHouse as well. If a column of such type is declared as `Nullable` in a `CREATE TABLE` query, these values are read as `NULL`. The same holds for the values inside of the lists: an empty symbol of a list is a `NULL` in a column that is declared as `Array(Nullable(String))`. A string that is not a symbol is never a null.
- A `NULL` is written as the null of kdb+. A `NULL` of `Bool` and of `UInt8` is written as `false` and `0`, and a `NULL` of a `String` is written as an empty string.
- An integer or a value of a temporal type that is not a `NULL` is never written as the null of kdb+: the smallest value of `Int16`, `Int32` and `Int64` is written as the next one.
- The infinities of the temporal types of kdb+, and the other values out of the range of the type of ClickHouse, are read as the closest value of the type.

### Writing {#data-types-writing}

When an `INSERT` creates a table or a partition, the types of ClickHouse tell the types of kdb+:

| ClickHouse                                         | kdb+                              |
|----------------------------------------------------|-----------------------------------|
| `Bool`                                             | `boolean`                         |
| `UInt8`                                            | `byte`                            |
| `Int8`, `Int16`                                    | `short`                           |
| `UInt16`, `Int32`                                  | `int`                             |
| `UInt32`, `Int64`, `UInt64`                        | `long`                            |
| `Float32`                                          | `real`                            |
| `Float64`                                          | `float`                           |
| `UUID`                                             | `guid`                            |
| `LowCardinality(String)`, `Enum8`, `Enum16`        | `symbol`, enumerated over `sym`   |
| `LowCardinality(FixedString(N))`                   | `symbol`, enumerated over `sym`   |
| `String`, `FixedString(N)`                         | A list of `char`                  |
| `FixedString(1)`                                   | `char`                            |
| `Date`, `Date32`                                   | `date`                            |
| `DateTime`, `DateTime64`                           | `timestamp`                       |
| `Time`                                             | `second`                          |
| `Time64` with a scale up to 3                      | `time`                            |
| `Time64` with a larger scale                       | `timespan`                        |
| `Array(T)`                                         | A list of the values of `T`       |

`Nullable(T)` is written as `T`, and so is `LowCardinality(T)` of the types that are not strings. A table with a column of another type, such as `Decimal`, `Map` or `Tuple`, cannot be written. `Array(FixedString(1))` cannot be written either: a list of `char` is a string in kdb+, so it would not be read back as an array. Arrays can be nested up to 17 levels (16 levels for arrays of strings).

A value of `UInt64` that is larger than the largest `long` is not inserted: the query fails. A symbol cannot have a zero byte. A value of `Time64` that the `time` of kdb+ cannot hold (it is 32 bits of milliseconds, about 596 hours) is written as the closest value that it can hold.

When rows are appended to a table that exists, the files tell the types: the values are converted to the type of the file of the column. So a `datetime` or a `minute` column that kdb+ wrote stays what it is, although a new table gets `timestamp` and `second` for the same types of ClickHouse.

## Inserting {#inserting}

An `INSERT` appends rows to the files of the columns, and creates the table, the partitions and the file of symbols that do not exist yet. An `INSERT` of no rows creates an empty splayed table. It does not create a partitioned table: there is no partition for it to be in.

- The columns to insert have to be all columns of the kdb+ table, and nothing else. A new partition of a table that is in other partitions gets the columns of the table (of its latest partition), in their order.
- An `INSERT` into the `kdb` table function of a table that exists gives the columns of the query to the columns of the table by position, and converts the values as every `INSERT ... SELECT` does: an integer that does not fit into the type of the column wraps around. Insert the values of the types of the table, or insert into a `KDB` table whose columns are declared with the types of the query: then such a value is not inserted, and the query fails.
- The files of a column keep their format: a table that was written by an old version of kdb+ stays readable by it. New tables are written in the format of kdb+ 3.6 and newer versions.
- A new partition of a table is written like its latest partition. A column of symbols is enumerated over the same list of symbols, which can be another file than `sym`, and a column that is in a format of kdb+ before 3.6 there (an enumeration with indices of 32 bits, lists with their values in one file) gets the same format. A partition with a column in such a format cannot be created compressed.
- The attributes of the columns that have rows appended (`s#`, `u#`, `p#`, `g#`) are removed, with their indices, because the new rows can break them. Set them again in kdb+ if needed.
- Rows cannot be appended to a compressed column that has an attribute (`s#`, `u#`, `p#`, `g#`), to a compressed column in the format of kdb+ before 3.6, to a column that is stored as a serialized list, and to a table in one file. Rows are not appended to a file of a column that does not end where its last row ends either, such as a file that was cut in the middle of a row.
- A block of rows is written to all its partitions or to none. The columns of the block are converted and checked for all partitions before the files are changed, so the usual reasons of a failure, such as a value that cannot be converted or the limit of memory, leave the table as it was, with the attributes of its columns: the files and the directories that the block created are removed, and so is a list of symbols that it created. Only the new symbols stay in a list of symbols that was there before, where no row refers to them: a list of symbols only grows, as it does in kdb+, because another program can refer to its symbols at any time. But an `INSERT` is not atomic: the blocks that were written before a failure stay. If writing itself fails in the middle of a block, ClickHouse cuts the files back, in the partitions of the block that were already written as well; this can fail too, and the attributes with an index (`u#`, `p#`, `g#`) of the columns that were already written are not brought back.
- If the server is stopped in the middle of an `INSERT` that creates a table or a partition, the directory of the table can stay with files of columns and without the file `.d`. It is not a table: the queries that read the other partitions do not see it, and an `INSERT` there fails until the directory is removed. The files are not synced to the disk, so after a failure of the machine the last tables that were written can be incomplete.
- The inserts of one server into kdb+ tables are done one after another, and every block of rows is checked against the table and the database as they are when the block is written. So if two inserts create a table or its partitions at the same time, and their columns or the kinds of their partitions differ, the one that writes second fails, as it does when they are run one after another. Nothing coordinates the inserts with the other programs: do not insert into a table while kdb+ or another server writes to it. A kdb+ process that has a table mapped sees the new rows after it loads the database again.
- A query that reads a table is not isolated from an `INSERT` into it. While rows are appended, a query can see the columns with different numbers of rows, or a compressed file whose end is being written again: it fails then, and it succeeds when it is run again after the `INSERT`.

## Reading {#reading}

- Only the files of the columns that a query needs are read, and only the partitions that the conditions on the column of the partition allow.
- A table is read by several threads, and the rows of different parts of it come in any order. Use `ORDER BY`, or [max_threads](/reference/settings/session-settings/max-threads#max_threads) `= 1` to get the rows in the order of the table.
- kdb+ appends to a list in a file without changing the number of the items in the header of the file: the lists of symbols and the logs of a tickerplant are such files. So in a file with a serialized list, what follows the items of the list is more items of it, and they are read. What follows an object of another kind, such as a table in one file, is not a part of it: the file is incorrect, and the query fails.
- The files that kdb+ 3 and 4 and KDB-X write are read, compressed or not. The files in the format of kdb+ 2 are not supported, and an enumeration in the format of kdb+ before 3.6 is supported only if the name of its list of symbols is short, as `sym` is.

## Settings {#settings}

The settings are specified in the `SETTINGS` clause of the table. The settings of the compression are about the files that an `INSERT` creates: a file that exists keeps its compression, and rows are appended to it with its method.

### `compression_method` {#compression-method}

How to compress the files of the columns:

- `none` — do not compress.
- `q` — the compression of the IPC protocol of kdb+.
- `gzip`
- `snappy`
- `lz4`
- `zstd`

The files `.d` and `sym` are never compressed. Check that the version of kdb+ that will read the files supports the method.

Default value: `none`.

### `compression_level` {#compression-level}

The level of compression for `gzip` (from 1 to 9), `lz4` (from 1 to 16) and `zstd` (from 1 to 22). Zero is the default level of the method: 6, 9 and 3.

Default value: `0`.

### `compression_block_size` {#compression-block-size}

The size of the blocks that a compressed file is made of, in bytes: a power of two from 4096 to 1048576.

Default value: `131072`.

### `max_repeated_objects_size` {#max-repeated-objects-size}

In the format of kdb+ 3.6 and later, the rows of a column of lists refer to the objects of a file, and so do the items of a list. They can refer to the same object many times, and a column of ClickHouse has every row by itself, so the rows can be larger than the file. This setting is how many bytes larger than the file the rows that are read at once can be: an object takes the size of its values every time it is referred to. It prevents a small incorrect file from taking all the memory. If the rows are larger, the query fails: read fewer rows at once (the setting [max_block_size](/reference/settings/session-settings/max#max_block_size)) or increase this setting. Zero means no limit.

Default value: `1073741824`.

## Examples {#examples}

Reading a table of a partitioned database, with the columns that are found in its files:

```sql
SET enable_kdb = 1;

CREATE TABLE trade ENGINE = KDB('/var/lib/clickhouse/user_files/db', 'trade');

SELECT date, sym, sum(size) FROM trade WHERE date >= '2024-01-01' GROUP BY date, sym;
```

Writing a table that kdb+ loads with `\l db`:

```sql
CREATE TABLE quote (date Date32, time DateTime64(9, 'UTC'), sym LowCardinality(String), bid Float64, ask Float64)
ENGINE = KDB('db', 'quote') PARTITION BY date
SETTINGS compression_method = 'lz4';

INSERT INTO quote SELECT toDate32(time), time, sym, bid, ask FROM quotes_in_clickhouse;
```

## See also {#see-also}

- [The `kdb` table function](/reference/functions/table-functions/kdb)
)DOCS_MD"});
}

}
