#include <Storages/ObjectStorage/Utils.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <Common/logger_useful.h>
#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>

#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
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

namespace DB::Setting
{
extern const SettingsNonZeroUInt64 max_block_size;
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

void IcebergPositionDeleteTransform::initializeDeleteSources()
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

    for (const auto & position_deletes_object : iceberg_object_info->info.position_deletes_objects)
    {
        if (position_deletes_object.reference_data_file_path.has_value()
            && position_deletes_object.reference_data_file_path != iceberg_data_path)
        {
            continue;
        }


        auto object_path = position_deletes_object.file_path;
        auto object_metadata = getObjectMetadataForRead(*object_storage, RelativePathWithMetadata(object_path), /*with_tags=*/ false);
        auto object_info = RelativePathWithMetadata{object_path, object_metadata};


        String format = position_deletes_object.file_format;
        const String format_lower = boost::to_lower_copy(format);
        if (format_lower != "parquet" && format_lower != "orc" && format_lower != "avro")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Position delete files are only supported in Parquet, ORC and Avro formats, but got {}", format);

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

        for (const char * column_name : {data_file_path_column_name, positions_column_name})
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
        auto delete_format = FormatFactory::instance().getInput(
            format,
            *delete_read_buffers.back(),
            initial_header,
            context,
            context->getSettingsRef()[DB::Setting::max_block_size],
            format_settings,
            parser_shared_resources,
            delete_format_filter_info,
            object_storage->isRemote(),
            compression_method);

        position_delete_files.push_back(std::move(delete_format));
    }
}

size_t IcebergPositionDeleteTransform::getColumnIndex(const std::shared_ptr<IInputFormat> & delete_source, const String & column_name)
{
    const auto & delete_header = delete_source->getOutputs().back().getHeader();
    for (size_t i = 0; i < delete_header.getNames().size(); ++i)
    {
        if (delete_header.getNames()[i] == column_name)
        {
            return i;
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not find column {} in chunk", column_name);
}

size_t IcebergPositionDeleteTransform::filterChunkToCurrentDataFile(Chunk & chunk, size_t filename_column_index) const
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

bool IcebergPositionDeleteTransform::namesDataFileInAnotherSpelling(std::string_view file_to_delete) const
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
    if (const auto & deletion_vector_object = iceberg_object_info->info.deletion_vector)
    {
        auto deletion_vector = readIcebergDeletionVector(
            deletion_vector_object->file_path,
            deletion_vector_object->content_offset,
            deletion_vector_object->content_size_in_bytes,
            object_storage,
            context,
            log);
        for (const auto position : *deletion_vector)
            bitmap.add(position);
    }

    for (auto & position_delete_file : position_delete_files)
    {
        const auto position_index = getColumnIndex(position_delete_file, IcebergPositionDeleteTransform::positions_column_name);
        const auto filename_index = getColumnIndex(position_delete_file, IcebergPositionDeleteTransform::data_file_path_column_name);

        while (auto delete_chunk = position_delete_file->read())
        {
            if (filterChunkToCurrentDataFile(delete_chunk, filename_index) == 0)
                continue;

            const auto & position_column = *delete_chunk.getColumns()[position_index];
            for (size_t i = 0; i < delete_chunk.getNumRows(); ++i)
                bitmap.add(position_column.get64(i));
        }
    }
}


void IcebergStreamingPositionDeleteTransform::initialize()
{
    if (iceberg_object_info->info.deletion_vector.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Deletion vectors must be applied by IcebergBitmapPositionDeleteTransform");

    for (size_t i = 0; i < position_delete_files.size(); ++i)
    {
        auto & position_delete_file = position_delete_files[i];
        size_t position_index = getColumnIndex(position_delete_file, IcebergPositionDeleteTransform::positions_column_name);
        size_t filename_index = getColumnIndex(position_delete_file, IcebergPositionDeleteTransform::data_file_path_column_name);

        position_delete_file_column_indices.push_back(PositionDeleteFileIndexes{
            .filename_index = filename_index,
            .position_index = position_index
        });
        iterator_at_latest_chunks.push_back(0);
        last_positions.push_back(0);
        latest_chunks.emplace_back();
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
    /// arrive in ascending order. But a chunk read from the Parquet reader may still
    /// contain rows for other data files because filter_actions_dag is only used for
    /// row-group/page pruning, not row-level filtering. Drop those rows here so the
    /// streaming merge invariant (positions ascending per source) is preserved.
    /// Keep reading until we find a chunk with at least one matching row, or end of source.
    while (true)
    {
        auto chunk = position_delete_files[position_delete_file_index]->read();
        if (!chunk.hasRows())
        {
            latest_chunks[position_delete_file_index] = std::move(chunk);
            return true;
        }

        const auto filename_index = position_delete_file_column_indices[position_delete_file_index].filename_index;
        if (filterChunkToCurrentDataFile(chunk, filename_index) == 0)
            continue;

        const auto position_index = position_delete_file_column_indices[position_delete_file_index].position_index;
        const auto & positions = *chunk.getColumns()[position_index];
        auto & last_position = last_positions[position_delete_file_index];
        for (size_t row = 0; row < positions.size(); ++row)
        {
            const size_t position = positions.get64(row);
            if (position < last_position)
                return false;
            last_position = position;
        }
        latest_positions.emplace(positions.get64(0), position_delete_file_index);
        latest_chunks[position_delete_file_index] = std::move(chunk);
        return true;
    }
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
                    if (iterator_at_latest_chunks[position_delete_file_index] + 1 >= latest_chunks[position_delete_file_index].getNumRows()
                        && latest_chunks[position_delete_file_index].getNumRows() > 0)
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
                        const auto position_index = position_delete_file_column_indices[position_delete_file_index].position_index;
                        const size_t next_position = latest_chunks[position_delete_file_index].getColumns()[position_index]->get64(iterator_at_latest_chunks[position_delete_file_index]);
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
