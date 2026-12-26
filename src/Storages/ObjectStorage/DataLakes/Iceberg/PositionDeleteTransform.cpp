#include <Storages/ObjectStorage/Utils.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <Common/logger_useful.h>
#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>

#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/ReadSchemaUtils.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Planner/AnalyzeExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDeletionVectorReader.h>
#include <Storages/ObjectStorage/DataLakes/DeletionVectorTransform.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#if USE_PARQUET
#include <Processors/Formats/Impl/ParquetMetadataCache.h>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#endif

namespace DB::Setting
{
extern const SettingsNonZeroUInt64 max_block_size;
extern const SettingsBool use_parquet_metadata_cache;
}
namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int LOGICAL_ERROR;
}

namespace DB::Iceberg
{

namespace
{

/// The text after the last `/` of `path`, if it names a file. Every spelling of a file ends with its name.
std::optional<std::string_view> fileNameOf(std::string_view path)
{
    auto name = path.substr(path.rfind('/') + 1);
    if (name.empty() || name == "." || name == "..")
        return std::nullopt;
    return name;
}

#if USE_PARQUET

using CachedStatisticsFilters = std::vector<std::shared_ptr<const ParquetCachedStatisticsFilter>>;

/// A delete file keeps the ranges of `file_path` under the type that the column is read with, `String` or
/// `Nullable(String)`, as its schema and `schema_inference_make_columns_nullable` decide. One filter for each type
/// finds them without reading the schema.
CachedStatisticsFilters makeCachedStatisticsFilters(const ASTPtr & where_ast, const FormatSettings & format_settings, const ContextPtr & context)
{
    const DataTypePtr string_type = make_intrusive<DataTypeString>();
    CachedStatisticsFilters filters;
    for (const auto & file_path_type : {string_type, makeNullable(string_type)})
    {
        NamesAndTypesList columns;
        columns.emplace_back(IcebergPositionDeleteTransform::data_file_path_column_name, file_path_type);
        ColumnsWithTypeAndName header_columns;
        header_columns.emplace_back(file_path_type, IcebergPositionDeleteTransform::data_file_path_column_name);
        auto filter = ParquetCachedStatisticsFilter::create(
            std::make_shared<FormatFilterInfo>(
                std::make_shared<const ActionsDAG>(analyzeExpressionToActionsDAG(where_ast, columns, context, true)),
                context,
                nullptr,
                nullptr,
                nullptr),
            Block(header_columns),
            format_settings);
        if (filter)
            filters.push_back(std::move(filter));
    }
    return filters;
}

/// The number of row groups of the file version, if the ranges kept with its footer in the cache exclude the data file.
std::optional<size_t> canSkipDeleteFile(
    const CachedStatisticsFilters & filters, ParquetMetadataCache & metadata_cache, const String & path, const String & version)
{
    auto cell = metadata_cache.get(ParquetMetadataCache::createKey(path, version));
    if (!cell)
        return std::nullopt;
    for (const auto & filter : filters)
        if (auto num_row_groups = filter->canSkipFile(*cell))
            return num_row_groups;
    return std::nullopt;
}

#endif

}

Poco::JSON::Array::Ptr IcebergPositionDeleteTransform::getSchemaFields()
{
    Poco::JSON::Array::Ptr pos_delete_schema = new Poco::JSON::Array;
    Poco::JSON::Object::Ptr field_pos = new Poco::JSON::Object;
    field_pos->set(Iceberg::f_id, IcebergPositionDeleteTransform::positions_column_field_id);
    field_pos->set(Iceberg::f_name, IcebergPositionDeleteTransform::positions_column_name);
    field_pos->set(Iceberg::f_required, true);
    field_pos->set(Iceberg::f_type, "long");

    Poco::JSON::Object::Ptr field_filename = new Poco::JSON::Object;
    field_filename->set(Iceberg::f_id, IcebergPositionDeleteTransform::data_file_path_column_field_id);
    field_filename->set(Iceberg::f_name, IcebergPositionDeleteTransform::data_file_path_column_name);
    field_filename->set(Iceberg::f_required, true);
    field_filename->set(Iceberg::f_type, "string");

    pos_delete_schema->add(field_filename);
    pos_delete_schema->add(field_pos);
    return pos_delete_schema;
}

IcebergPositionDeletesReader::IcebergPositionDeletesReader(
    IcebergDataObjectInfoPtr iceberg_object_info_,
    ObjectStoragePtr object_storage_,
    const IcebergPathResolver & path_resolver_,
    const std::optional<FormatSettings> & format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    ContextPtr context_)
    : iceberg_object_info(std::move(iceberg_object_info_))
    , object_storage(std::move(object_storage_))
    , path_resolver(path_resolver_)
    , context(std::move(context_))
{
    data_file_identity = path_resolver.tryStorageIdentity(iceberg_object_info->info.data_object_file_path_key);

    /// Create filter on the data object to get interested rows
    auto iceberg_data_path = iceberg_object_info->info.data_object_file_path_key.serialize();
    if (auto name = fileNameOf(iceberg_data_path))
        data_file_name = String(*name);
    /// A row group is skipped only if all its `file_path` values continue the data file path's `canonicalPrefix` with a
    /// byte above `/` and its range excludes the raw path; another scheme, authority or number of leading slashes does not.
    ASTPtr where_ast;
    if (auto prefix = IcebergPathResolver::canonicalPrefix(iceberg_data_path))
    {
        String pruned_begin = String(*prefix) + '0';
        String pruned_end(*prefix);
        pruned_end.back() = '0';
        auto file_path_column = [] { return make_intrusive<ASTIdentifier>(IcebergPositionDeleteTransform::data_file_path_column_name); };
        where_ast = makeASTFunction(
            "or",
            makeASTFunction("equals", file_path_column(), make_intrusive<ASTLiteral>(Field(iceberg_data_path))),
            makeASTFunction("less", file_path_column(), make_intrusive<ASTLiteral>(Field(pruned_begin))),
            makeASTFunction("greaterOrEquals", file_path_column(), make_intrusive<ASTLiteral>(Field(pruned_end))));
    }

    /// Delete files usually share the same schema, so the filter is analyzed once per distinct header
    /// instead of once per file: a table with many delete files would otherwise spend noticeable time
    /// in the analysis of this trivial expression.
    std::optional<NamesAndTypesList> filter_header;
    std::shared_ptr<const ActionsDAG> filter_actions_dag;

#if USE_PARQUET
    auto metadata_cache = context->getSettingsRef()[Setting::use_parquet_metadata_cache] ? context->tryGetParquetMetadataCache() : nullptr;
    /// Built for the first delete file that can keep its ranges in the cache.
    std::optional<CachedStatisticsFilters> cached_statistics_filters;
#endif

    for (const auto & position_deletes_object : iceberg_object_info->info.position_deletes_objects)
    {
        if (auto query_status = context->getProcessListElementSafe())
            query_status->checkTimeLimit();

        if (position_deletes_object.reference_data_file_path.has_value()
            && position_deletes_object.reference_data_file_path != iceberg_data_path)
        {
            continue;
        }


        auto object_path = position_deletes_object.file_path;
        auto object_metadata = iceberg_object_info->position_delete_metadata_from_table(position_deletes_object);
        if (!object_metadata)
            object_metadata = getObjectMetadataForRead(*object_storage, RelativePathWithMetadata(object_path), /*with_tags=*/ false);
        auto object_info = RelativePathWithMetadata{object_path, object_metadata};


        String format = position_deletes_object.file_format;
        const String format_lower = boost::to_lower_copy(format);
        if (format_lower != "parquet" && format_lower != "orc" && format_lower != "avro")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Position delete files are only supported in Parquet, ORC and Avro formats, but got {}", format);

        bool keeps_statistics = false;
#if USE_PARQUET
        /// Only a file whose rows may name other data files can be skipped, and only such a file keeps its ranges in the cache.
        const auto content_token = object_info.metadata->getContentCacheToken();
        const bool may_be_skipped = where_ast && metadata_cache && format_lower == "parquet" && content_token
            && !position_deletes_object.reference_data_file_path.has_value();
        if (may_be_skipped && !cached_statistics_filters)
            cached_statistics_filters
                = makeCachedStatisticsFilters(where_ast, format_settings ? *format_settings : getFormatSettings(context), context);
        keeps_statistics = may_be_skipped && !cached_statistics_filters->empty();
        auto num_row_groups = keeps_statistics
            ? canSkipDeleteFile(*cached_statistics_filters, *metadata_cache, object_info.getPath(), *content_token)
            : std::nullopt;
        if (num_row_groups)
        {
            ParquetCachedStatisticsFilter::countSkippedFile(*num_row_groups);
            continue;
        }
#endif

        /// Parquet and ORC read the footer at the tail first, so hint the object-storage read buffer to
        /// skip the generic from-start prefetch that it would drop, unless seeks are disabled.
        auto read_settings = context->getReadSettings();
        read_settings.remote_fs_settings.random_access = FormatFactory::instance().checkIfFormatIsRandomAccessInput(format, context);

        Block initial_header;
        {
            std::unique_ptr<ReadBuffer> read_buf_schema = createReadBuffer(object_info, object_storage, context, log, read_settings);
            auto schema_reader = FormatFactory::instance().getSchemaReader(format, *read_buf_schema, context);
            auto columns_with_names = schema_reader->readSchema();
            ColumnsWithTypeAndName initial_header_data;
            for (const auto & elem : columns_with_names)
            {
                initial_header_data.push_back(ColumnWithTypeAndName(elem.type, elem.name));
            }
            initial_header = Block(initial_header_data);
        }

        for (const char * column_name : {IcebergPositionDeleteTransform::data_file_path_column_name, IcebergPositionDeleteTransform::positions_column_name})
            if (!initial_header.has(column_name))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Position delete file {} has no column '{}'",
                    position_deletes_object.file_path,
                    column_name);

        CompressionMethod compression_method = chooseCompressionMethod(object_path, "auto");

        delete_read_buffers.push_back(createReadBuffer(object_info, object_storage, context, log, read_settings));

        /// A delete file attached as `PositionDeleteScope::ThisFile` holds rows of this data file only.
        std::shared_ptr<const ActionsDAG> actions_dag_ptr;
        if (where_ast && !position_deletes_object.reference_data_file_path.has_value())
        {
            auto header_names_and_types = initial_header.getNamesAndTypesList();
            if (!filter_header || *filter_header != header_names_and_types)
            {
                std::optional<ActionsDAG> actions = analyzeExpressionToActionsDAG(where_ast, header_names_and_types, context, true);
                filter_actions_dag = actions ? std::make_shared<const ActionsDAG>(std::move(*actions)) : nullptr;
                filter_header = std::move(header_names_and_types);
            }
            actions_dag_ptr = filter_actions_dag;
        }

        auto delete_format_filter_info = std::make_shared<FormatFilterInfo>(actions_dag_ptr, context, nullptr, nullptr, nullptr);
        delete_format_filter_info->need_row_numbers = true;
        delete_format_filter_info->keep_filter_column_statistics = keeps_statistics;
        const UInt64 block_size = context->getSettingsRef()[DB::Setting::max_block_size];
        auto delete_format = keeps_statistics
            ? FormatFactory::instance().getInputWithMetadata(
                format, *delete_read_buffers.back(), initial_header, context, block_size, object_info, format_settings,
                parser_shared_resources, delete_format_filter_info, object_storage->isRemote(), compression_method)
            : FormatFactory::instance().getInput(
                format, *delete_read_buffers.back(), initial_header, context, block_size, format_settings,
                parser_shared_resources, delete_format_filter_info, object_storage->isRemote(), compression_method);

        const auto & delete_header = delete_format->getOutputs().back().getHeader();
        position_delete_files.push_back(PositionDeleteFile{
            .format = std::move(delete_format),
            .filename_index = delete_header.getPositionByName(IcebergPositionDeleteTransform::data_file_path_column_name),
            .position_index = delete_header.getPositionByName(IcebergPositionDeleteTransform::positions_column_name)});
    }
}

Chunk IcebergPositionDeletesReader::readPositionDeleteChunk(size_t file_index)
{
    auto & position_delete_file = position_delete_files[file_index];
    while (true)
    {
        if (auto query_status = context->getProcessListElementSafe())
            query_status->checkTimeLimit();

        auto chunk = position_delete_file.format->read();
        if (!chunk.hasRows())
            position_delete_file.format->cacheFilterColumnStatistics();
        if (!chunk.hasRows() || filterChunkToCurrentDataFile(chunk, position_delete_file.filename_index) != 0)
            return chunk;
    }
}

std::unique_ptr<roaring::Roaring64Map> IcebergPositionDeletesReader::readDeletionVector() const
{
    const auto & deletion_vector_object = iceberg_object_info->info.deletion_vector;
    if (!deletion_vector_object)
        return nullptr;
    return readIcebergDeletionVector(
        deletion_vector_object->file_path,
        deletion_vector_object->content_offset,
        deletion_vector_object->content_size_in_bytes,
        object_storage,
        context,
        log);
}

size_t IcebergPositionDeletesReader::filterChunkToCurrentDataFile(Chunk & chunk, size_t filename_column_index) const
{
    const size_t num_rows = chunk.getNumRows();
    if (num_rows == 0)
        return 0;

    const auto & filename_column = *chunk.getColumns()[filename_column_index];
    const auto iceberg_uri = iceberg_object_info->info.data_object_file_path_key.serialize();
    const auto storage_path = iceberg_object_info->getPath();

    IColumn::Filter filter(num_rows, 0);
    size_t num_matched = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        const auto file_to_delete = filename_column.getDataAt(i);
        if (file_to_delete == iceberg_uri || file_to_delete == "/" + iceberg_uri
            || file_to_delete == storage_path || file_to_delete == "/" + storage_path
            || namesDataFileInAnotherSpelling(file_to_delete))
        {
            filter[i] = 1;
            ++num_matched;
        }
    }

    if (num_matched == num_rows)
        return num_rows;

    if (num_matched == 0)
    {
        chunk.clear();
        return 0;
    }

    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->filter(filter, static_cast<ssize_t>(num_matched));
    chunk.setColumns(std::move(columns), num_matched);
    return num_matched;
}

bool IcebergPositionDeletesReader::namesDataFileInAnotherSpelling(std::string_view file_to_delete) const
{
    if (!data_file_identity)
        return false;
    if (auto name = fileNameOf(file_to_delete); data_file_name && name && *name != *data_file_name)
        return false;
    if (file_to_delete != last_checked_file)
    {
        last_checked_file = file_to_delete;
        last_checked_file_matches
            = path_resolver.tryStorageIdentity(IcebergPathFromMetadata::deserialize(last_checked_file)) == data_file_identity;
    }
    return last_checked_file_matches;
}

void IcebergBitmapPositionDeleteTransform::transform(Chunk & chunk)
{
    DeletionVectorTransform::transform(chunk, bitmap);
}

void IcebergBitmapPositionDeleteTransform::initialize()
{
    reader.forEachDeletedPosition([this](UInt64 position) { bitmap.add(position); });
}

roaring::Roaring64Map readDeletedPositions(
    IcebergDataObjectInfoPtr iceberg_object_info,
    ObjectStoragePtr object_storage,
    const IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context)
{
    IcebergPositionDeletesReader reader(
        std::move(iceberg_object_info),
        std::move(object_storage),
        path_resolver,
        format_settings,
        FormatParserSharedResources::singleThreaded(context->getSettingsRef()),
        context);
    roaring::Roaring64Map positions;
    reader.forEachDeletedPosition([&](UInt64 position) { positions.add(position); });
    return positions;
}

void IcebergStreamingPositionDeleteTransform::initialize()
{
    if (iceberg_object_info->info.deletion_vector.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Deletion vectors must be applied by IcebergBitmapPositionDeleteTransform");

    for (size_t i = 0; i < reader.numPositionDeleteFiles(); ++i)
    {
        iterator_at_latest_chunks.push_back(0);
        last_positions.push_back(0);
        pending_positions.emplace_back();
        if (!fetchNewChunkFromSource(i))
        {
            has_unordered_positions = true;
            return;
        }
    }
}

bool IcebergStreamingPositionDeleteTransform::fetchNewChunkFromSource(size_t position_delete_file_index)
{
    iterator_at_latest_chunks[position_delete_file_index] = 0;

    /// The position delete file is sorted by (file_path, pos), so positions for one data file
    /// arrive in ascending order, once the rows of other data files are dropped.
    auto chunk = reader.readPositionDeleteChunk(position_delete_file_index);
    ColumnPtr positions_column;
    if (chunk.hasRows())
    {
        positions_column = chunk.getColumns()[reader.positionColumnIndex(position_delete_file_index)];
        const auto & positions = *positions_column;
        auto & last_position = last_positions[position_delete_file_index];
        for (size_t row = 0; row < positions.size(); ++row)
        {
            const size_t position = positions.get64(row);
            if (position < last_position)
                return false;
            last_position = position;
        }
        latest_positions.emplace(positions.get64(0), position_delete_file_index);
    }
    pending_positions[position_delete_file_index] = std::move(positions_column);
    return true;
}

void IcebergStreamingPositionDeleteTransform::transform(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    IColumn::Filter filter(num_rows, true);
    size_t num_rows_after_filtration = chunk.getNumRows();
    auto chunk_info = chunk.getChunkInfos().get<ChunkInfoRowNumbers>();
    if (!chunk_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ChunkInfoRowNumbers does not exist");

    size_t num_indices = chunk_info->applied_filter.has_value() ? chunk_info->applied_filter->size() : chunk.getNumRows();

    /// We get chunks in order of increasing row number because:
    ///  * this transform should be immediately after the IInputFormat
    ///    (typically ParquetV3BlockInputFormat) in the pipeline,
    ///  * IInputFormat outputs chunks in order of row number even if it uses multiple threads
    ///    internally; for parquet StorageObjectStorageSource::createReader sets
    ///    `format_settings.parquet.preserve_order = true` for the files this transform is applied to
    ///    (see IcebergDataObjectInfo::usesStreamingPositionDeletes), other formats return
    ///    chunks in order by default.
    if (previous_chunk_end_offset && previous_chunk_end_offset.value() > chunk_info->row_num_offset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunks offsets should increase.");
    previous_chunk_end_offset = chunk_info->row_num_offset + num_indices;

    size_t idx_in_chunk = 0;
    for (size_t i = 0; i < num_indices; i++)
    {
        if (!chunk_info->applied_filter.has_value() || chunk_info->applied_filter.value()[i])
        {
            size_t row_idx = chunk_info->row_num_offset + i;

            while (!latest_positions.empty())
            {
                auto it = latest_positions.begin();
                if (it->first < row_idx)
                {
                    const size_t position_delete_file_index = it->second;
                    latest_positions.erase(it);
                    if (pending_positions[position_delete_file_index]
                        && iterator_at_latest_chunks[position_delete_file_index] + 1 >= pending_positions[position_delete_file_index]->size())
                    {
                        if (!fetchNewChunkFromSource(position_delete_file_index))
                            throw Exception(
                                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                "A position delete file lists the positions of data file '{}' out of order: it is not sorted "
                                "by file path and position, or names the data file in several spellings. Set "
                                "use_roaring_bitmap_iceberg_positional_deletes = 1 to apply it",
                                iceberg_object_info->info.data_object_file_path_key);
                    }
                    else
                    {
                        ++iterator_at_latest_chunks[position_delete_file_index];
                        const size_t next_position = pending_positions[position_delete_file_index]->get64(iterator_at_latest_chunks[position_delete_file_index]);
                        latest_positions.emplace(next_position, position_delete_file_index);
                    }
                }
                else if (it->first == row_idx)
                {
                    filter[idx_in_chunk] = false;

                    if (chunk_info->applied_filter.has_value())
                        chunk_info->applied_filter.value()[i] = false;

                    --num_rows_after_filtration;
                    break;
                }
                else
                    break;
            }

            idx_in_chunk += 1;
        }
    }
    chassert(idx_in_chunk == chunk.getNumRows());

    auto columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->filter(filter, -1);

    if (!chunk_info->applied_filter.has_value())
        chunk_info->applied_filter.emplace(std::move(filter));

    chunk.setColumns(std::move(columns), num_rows_after_filtration);
}

}

#endif
