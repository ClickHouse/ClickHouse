#include <Storages/ObjectStorage/DataLakes/DeltaLake/LogActions.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/Impl/Parquet/FooterMetadata.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/ObjectStorage/Utils.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DeltaLake
{

namespace
{

[[noreturn]] void throwNoMandatoryField(std::string_view action, std::string_view field)
{
    throw DB::Exception(
        DB::ErrorCodes::INCORRECT_DATA,
        "The transaction log of the Delta Lake table has a `{}` action without `{}`", action, field);
}

[[noreturn]] void throwNoDeletionVectorField(std::string_view field)
{
    throw DB::Exception(
        DB::ErrorCodes::INCORRECT_DATA,
        "The transaction log of the Delta Lake table has a deletion vector without `{}`", field);
}

constexpr auto DELETION_VECTOR_TYPE
    = "Tuple(storageType Nullable(String), pathOrInlineDv Nullable(String), offset Nullable(Int32), "
      "sizeInBytes Nullable(Int32), cardinality Nullable(Int64))";
constexpr auto STRING_MAP_TYPE = "Map(String, Nullable(String))";
constexpr auto STRING_ARRAY_TYPE = "Array(Nullable(String))";

/// The type of a mandatory list or map of the `metaData` or the `protocol` action (see `ActionsHeader`).
std::string getMandatoryType(std::string_view type, bool is_json)
{
    return is_json ? fmt::format("Variant({})", type) : std::string(type);
}

DB::ColumnWithTypeAndName makeActionColumn(const std::string & name, const std::string & type_name)
{
    auto type = DB::DataTypeFactory::instance().get(type_name);
    return DB::ColumnWithTypeAndName(type->createColumn(), type, name);
}

/// The settings of the formats must not depend on the settings of the query: the log has its own format.
DB::FormatSettings getLogFormatSettings(const DB::ContextPtr & context)
{
    auto settings = DB::getFormatSettings(context);

    /// The actions have the fields that are not needed for reading, and every row has only one action.
    settings.skip_unknown_fields = true;
    settings.null_as_default = true;
    settings.defaults_for_omitted_fields = true;
    settings.force_null_for_omitted_fields = false;
    settings.input_allow_errors_num = 0;
    settings.input_allow_errors_ratio = 0;

    /// None of the settings of JSON in the query applies to the log, e.g. `input_format_json_map_as_array_of_tuples`.
    settings.json = DB::JSONFormatSettings{};
    settings.json.read_named_tuples_as_objects = true;
    settings.json.defaults_for_missing_elements_in_named_tuple = true;
    settings.json.ignore_unknown_keys_in_named_tuple = true;
    settings.json.empty_as_default = false;

    /// Checkpoints do not have the fields of the features that the table does not use, e.g. `deletionVector`.
    settings.parquet.allow_missing_columns = true;
    settings.parquet.case_insensitive_column_matching = false;

    return settings;
}

/// The lists of the `protocol` action that the checkpoint in Parquet has (see `checkParquetSchema`).
struct ProtocolListsInParquet
{
    bool reader_features = true;
    bool writer_features = true;
};

/// A checkpoint in Parquet is read with `allow_missing_columns`, so a missing list or map of the `metaData` or the `protocol`
/// action would be read as an empty one (see `ActionsHeader`). The lists and the map of `metaData` are mandatory: check
/// that the schema of the file has them. The lists of `protocol` are mandatory only for the reader version 3 and
/// the writer version 7, so it is returned whether the file has them, and `Protocol::validate` checks it.
/// Only the footer is read: the inference of the schema of the whole file would fail on the fields that are not read,
/// e.g. on the names of the fields of `stats_parsed`, which are the names of the columns of the table.
ProtocolListsInParquet checkParquetSchema(
    DB::RelativePathWithMetadata & object,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log,
    const DB::FormatSettings & format_settings,
    bool check_metadata)
{
    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.random_access = true;
    auto footer_buf = DB::createReadBuffer(object, object_storage, context, log, read_settings);
    const auto footer = DB::Parquet::FooterMetadata::read(*footer_buf, format_settings);

    /// The paths of the leaf columns, e.g. `metaData.partitionColumns.list.element` and `metaData.configuration.key_value.key`.
    bool has_metadata = false;
    bool has_partition_columns = false;
    bool has_configuration = false;
    ProtocolListsInParquet protocol_lists{.reader_features = false, .writer_features = false};
    for (const auto & column : footer.columns())
    {
        has_metadata |= column.path.starts_with("metaData.");
        has_partition_columns |= column.path.starts_with("metaData.partitionColumns.");
        has_configuration |= column.path.starts_with("metaData.configuration.");
        protocol_lists.reader_features |= column.path.starts_with("protocol.readerFeatures.");
        protocol_lists.writer_features |= column.path.starts_with("protocol.writerFeatures.");
    }

    /// A file without the field `metaData` has no `metaData` action: the absence of the action is checked by the reader.
    if (!check_metadata || !has_metadata)
        return protocol_lists;

    for (const auto & [has, field] : {std::pair{has_partition_columns, "partitionColumns"}, std::pair{has_configuration, "configuration"}})
        if (!has)
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The checkpoint `{}` of the Delta Lake table has the field `metaData` without `{}`",
                object.relative_path,
                field);
    return protocol_lists;
}

/// A column of the type `Tuple` with named elements.
struct TupleView
{
    TupleView(const DB::ColumnPtr & column_, DB::DataTypePtr type_)
        : column(column_->convertToFullColumnIfConst())
        , type(std::move(type_))
    {
    }

    TupleView(const DB::Block & block, const std::string & name)
        : TupleView(block.getByName(name).column, block.getByName(name).type)
    {
    }

    [[nodiscard]] size_t getPosition(std::string_view name) const
    {
        return assert_cast<const DB::DataTypeTuple &>(*type).getPositionByName(name);
    }

    [[nodiscard]] DB::ColumnPtr getElement(std::string_view name) const
    {
        return assert_cast<const DB::ColumnTuple &>(*column).getColumnPtr(getPosition(name));
    }

    [[nodiscard]] DB::DataTypePtr getElementType(std::string_view name) const
    {
        return assert_cast<const DB::DataTypeTuple &>(*type).getElement(getPosition(name));
    }

    DB::ColumnPtr column;
    DB::DataTypePtr type;
};

std::pair<size_t, size_t> getArrayRange(const DB::IColumn & offsets, size_t row)
{
    return {row == 0 ? 0 : offsets.getUInt(row - 1), offsets.getUInt(row)};
}

/// The column of the lists or of the maps: the column itself, or the only alternative of a `Variant` (see `ActionsHeader`).
const DB::IColumn * getNestedOfVariant(const DB::IColumn * column, const DB::ColumnVariant *& variant)
{
    variant = typeid_cast<const DB::ColumnVariant *>(column);
    return variant ? &variant->getVariantByLocalDiscriminator(0) : column;
}

DB::Block makeActionsHeader(const ActionsToRead & actions, bool is_json)
{
    DB::Block header;
    if (actions.add)
        header.insert(makeActionColumn(
            "add",
            fmt::format(
                "Tuple(path Nullable(String), partitionValues {}, size Nullable(Int64), "
                "dataChange Nullable(Bool), stats Nullable(String), deletionVector {})",
                STRING_MAP_TYPE, DELETION_VECTOR_TYPE)));
    if (actions.remove)
        header.insert(makeActionColumn(
            "remove",
            fmt::format(
                "Tuple(path Nullable(String), dataChange Nullable(Bool), partitionValues {}, "
                "size Nullable(Int64), deletionVector {})",
                STRING_MAP_TYPE, DELETION_VECTOR_TYPE)));
    if (actions.cdc)
        header.insert(makeActionColumn(
            "cdc", fmt::format("Tuple(path Nullable(String), partitionValues {}, size Nullable(Int64))", STRING_MAP_TYPE)));
    if (actions.metadata)
        header.insert(makeActionColumn(
            "metaData",
            fmt::format(
                "Tuple(id Nullable(String), schemaString Nullable(String), partitionColumns {}, configuration {})",
                getMandatoryType(STRING_ARRAY_TYPE, is_json), getMandatoryType(STRING_MAP_TYPE, is_json))));
    if (actions.protocol)
        header.insert(makeActionColumn(
            "protocol",
            fmt::format(
                "Tuple(minReaderVersion Nullable(Int32), minWriterVersion Nullable(Int32), readerFeatures {}, writerFeatures {})",
                getMandatoryType(STRING_ARRAY_TYPE, is_json), getMandatoryType(STRING_ARRAY_TYPE, is_json))));
    if (actions.commit_info)
        header.insert(makeActionColumn("commitInfo", "Tuple(inCommitTimestamp Nullable(Int64))"));
    if (actions.sidecar)
        header.insert(makeActionColumn("sidecar", "Tuple(path Nullable(String), sizeInBytes Nullable(Int64))"));
    return header;
}

}

ActionsHeader::ActionsHeader(const ActionsToRead & actions)
    : json(makeActionsHeader(actions, /* is_json */ true))
    , parquet(makeActionsHeader(actions, /* is_json */ false))
{
}

ActionsReader::ActionsReader(
    const LogFile & file,
    const ActionsHeader & header,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log)
{
    DB::RelativePathWithMetadata object(file.path, file.metadata);
    const String format_name = file.is_json ? "JSONEachRow" : "Parquet";

    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.random_access = DB::FormatFactory::instance().checkIfFormatIsRandomAccessInput(format_name, context);
    const auto & file_header = header.get(file);
    auto format_settings = getLogFormatSettings(context);
    if (!file.is_json && (file_header.has("metaData") || file_header.has("protocol")))
    {
        const auto protocol_lists
            = checkParquetSchema(object, object_storage, context, log, format_settings, /* check_metadata */ file_header.has("metaData"));
        has_protocol_reader_features = protocol_lists.reader_features;
        has_protocol_writer_features = protocol_lists.writer_features;
    }

    buf = DB::createReadBuffer(object, object_storage, context, log, read_settings);

    auto input = DB::FormatFactory::instance().getInput(
        format_name,
        *buf,
        file_header,
        context,
        DB::DEFAULT_BLOCK_SIZE,
        format_settings,
        /// A log has many small files: they are parsed in the thread that reads the log, without pools of threads.
        DB::FormatParserSharedResources::singleThreaded(context->getSettingsRef()),
        /* format_filter_info */ nullptr,
        object_storage->isRemote());

    pipeline = std::make_unique<DB::QueryPipeline>(std::move(input));
    executor = std::make_unique<DB::PullingPipelineExecutor>(*pipeline);
}

ActionsReader::~ActionsReader() = default;

bool ActionsReader::pull(DB::Block & block)
{
    while (executor->pull(block))
    {
        if (block.rows() > 0)
            return true;
    }
    return false;
}

OptionalStringColumn::OptionalStringColumn(DB::ColumnPtr column_)
    : column(column_->convertToFullColumnIfConst())
    , nested(&assert_cast<const DB::ColumnNullable &>(*column).getNestedColumn())
{
}

bool OptionalStringColumn::has(size_t row) const
{
    return !column->isNullAt(row);
}

std::string_view OptionalStringColumn::get(size_t row) const
{
    return nested->getDataAt(row);
}

std::optional<std::string> OptionalStringColumn::getOptional(size_t row) const
{
    if (!has(row))
        return {};
    return std::string(get(row));
}

OptionalIntColumn::OptionalIntColumn(DB::ColumnPtr column_)
    : column(column_->convertToFullColumnIfConst())
    , nested(&assert_cast<const DB::ColumnNullable &>(*column).getNestedColumn())
{
}

bool OptionalIntColumn::has(size_t row) const
{
    return !column->isNullAt(row);
}

Int64 OptionalIntColumn::get(size_t row) const
{
    return nested->getInt(row);
}

std::optional<Int64> OptionalIntColumn::getOptional(size_t row) const
{
    if (!has(row))
        return {};
    return get(row);
}

StringMapColumn::StringMapColumn(DB::ColumnPtr column_, std::string_view action_, std::string_view field_, bool allow_null_values_)
    : column(column_->convertToFullColumnIfConst())
    , action(action_)
    , field(field_)
    , allow_null_values(allow_null_values_)
{
    const auto & array = assert_cast<const DB::ColumnMap &>(*getNestedOfVariant(column.get(), variant)).getNestedColumn();
    const auto & tuple = assert_cast<const DB::ColumnTuple &>(array.getData());
    offsets = &array.getOffsetsColumn();
    keys = &tuple.getColumn(0);
    values = &tuple.getColumn(1);
}

bool StringMapColumn::has(size_t row) const
{
    return !variant || !variant->isNullAt(row);
}

std::vector<std::pair<std::string, std::string>> StringMapColumn::get(size_t row) const
{
    if (!has(row))
        return {};

    const auto & values_nested = assert_cast<const DB::ColumnNullable &>(*values).getNestedColumn();
    const auto [begin, end] = getArrayRange(*offsets, variant ? variant->offsetAt(row) : row);

    std::vector<std::pair<std::string, std::string>> result;
    result.reserve(end - begin);
    for (size_t i = begin; i < end; ++i)
    {
        if (!values->isNullAt(i))
            result.emplace_back(keys->getDataAt(i), values_nested.getDataAt(i));
        else if (!allow_null_values)
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The transaction log of the Delta Lake table has a `{}` action with a NULL value of the key `{}` in `{}`",
                action, keys->getDataAt(i), field);
    }
    return result;
}

bool StringMapColumn::isEmpty(size_t row) const
{
    if (!has(row))
        return true;

    const auto [begin, end] = getArrayRange(*offsets, variant ? variant->offsetAt(row) : row);
    return begin == end;
}

StringArrayColumn::StringArrayColumn(DB::ColumnPtr column_, std::string_view action_, std::string_view field_, bool in_file_)
    : column(column_->convertToFullColumnIfConst())
    , action(action_)
    , field(field_)
    , in_file(in_file_)
{
    const auto & array = assert_cast<const DB::ColumnArray &>(*getNestedOfVariant(column.get(), variant));
    offsets = &array.getOffsetsColumn();
    values = &array.getData();
}

bool StringArrayColumn::has(size_t row) const
{
    return in_file && (!variant || !variant->isNullAt(row));
}

std::vector<std::string> StringArrayColumn::get(size_t row) const
{
    if (!has(row))
        return {};

    const auto & values_nested = assert_cast<const DB::ColumnNullable &>(*values).getNestedColumn();
    const auto [begin, end] = getArrayRange(*offsets, variant ? variant->offsetAt(row) : row);

    std::vector<std::string> result;
    result.reserve(end - begin);
    for (size_t i = begin; i < end; ++i)
    {
        /// E.g. `partitionColumns` = [null] must not be read as a table without partition columns.
        if (values->isNullAt(i))
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The transaction log of the Delta Lake table has a `{}` action with a NULL element in `{}`", action, field);
        result.emplace_back(values_nested.getDataAt(i));
    }
    return result;
}

bool StringArrayColumn::isEmpty(size_t row) const
{
    if (!has(row))
        return true;

    const auto [begin, end] = getArrayRange(*offsets, variant ? variant->offsetAt(row) : row);
    return begin == end;
}

DeletionVectorColumns::DeletionVectorColumns(const DB::ColumnPtr & tuple, const DB::DataTypePtr & type)
{
    const TupleView view(tuple, type);
    storage_type = OptionalStringColumn(view.getElement("storageType"));
    path_or_inline_dv = OptionalStringColumn(view.getElement("pathOrInlineDv"));
    offset = OptionalIntColumn(view.getElement("offset"));
    size_in_bytes = OptionalIntColumn(view.getElement("sizeInBytes"));
    cardinality = OptionalIntColumn(view.getElement("cardinality"));
}

std::optional<DeletionVectorDescriptor> DeletionVectorColumns::get(size_t row) const
{
    if (!storage_type.has(row))
    {
        if (hasAny(row))
            throwNoDeletionVectorField("storageType");
        return {};
    }
    if (!path_or_inline_dv.has(row))
        throwNoDeletionVectorField("pathOrInlineDv");
    if (!size_in_bytes.has(row))
        throwNoDeletionVectorField("sizeInBytes");
    /// All of the fields of a deletion vector are mandatory, except `offset`.
    if (!cardinality.has(row))
        throwNoDeletionVectorField("cardinality");

    DeletionVectorDescriptor descriptor;
    descriptor.storage_type = storage_type.get(row);
    descriptor.path_or_inline_dv = path_or_inline_dv.get(row);
    if (offset.has(row))
        descriptor.offset = static_cast<Int32>(offset.get(row));
    descriptor.size_in_bytes = static_cast<Int32>(size_in_bytes.get(row));
    descriptor.cardinality = cardinality.get(row);
    return descriptor;
}

bool DeletionVectorColumns::hasAny(size_t row) const
{
    return storage_type.has(row) || path_or_inline_dv.has(row) || offset.has(row) || size_in_bytes.has(row) || cardinality.has(row);
}

AddColumns::AddColumns(const DB::Block & block)
{
    const TupleView view(block, "add");
    path = OptionalStringColumn(view.getElement("path"));
    partition_values = StringMapColumn(view.getElement("partitionValues"), "add", "partitionValues", /* allow_null_values */ true);
    size = OptionalIntColumn(view.getElement("size"));
    data_change = OptionalIntColumn(view.getElement("dataChange"));
    stats = OptionalStringColumn(view.getElement("stats"));
    deletion_vector = DeletionVectorColumns(view.getElement("deletionVector"), view.getElementType("deletionVector"));
}

bool AddColumns::has(size_t row) const
{
    if (!path.has(row))
    {
        if (size.has(row) || data_change.has(row) || stats.has(row) || !partition_values.isEmpty(row) || deletion_vector.hasAny(row))
            throwNoMandatoryField("add", "path");
        return false;
    }
    if (!size.has(row))
        throwNoMandatoryField("add", "size");
    return true;
}

bool AddColumns::isDataChange(size_t row) const
{
    if (!data_change.has(row))
        throwNoMandatoryField("add", "dataChange");
    return data_change.get(row) != 0;
}

RemoveColumns::RemoveColumns(const DB::Block & block)
{
    const TupleView view(block, "remove");
    path = OptionalStringColumn(view.getElement("path"));
    data_change = OptionalIntColumn(view.getElement("dataChange"));
    partition_values = StringMapColumn(view.getElement("partitionValues"), "remove", "partitionValues", /* allow_null_values */ true);
    size = OptionalIntColumn(view.getElement("size"));
    deletion_vector = DeletionVectorColumns(view.getElement("deletionVector"), view.getElementType("deletionVector"));
}

bool RemoveColumns::has(size_t row) const
{
    if (path.has(row))
        return true;
    if (size.has(row) || data_change.has(row) || !partition_values.isEmpty(row) || deletion_vector.hasAny(row))
        throwNoMandatoryField("remove", "path");
    return false;
}

bool RemoveColumns::isDataChange(size_t row) const
{
    if (!data_change.has(row))
        throwNoMandatoryField("remove", "dataChange");
    return data_change.get(row) != 0;
}

CDCColumns::CDCColumns(const DB::Block & block)
{
    const TupleView view(block, "cdc");
    path = OptionalStringColumn(view.getElement("path"));
    partition_values = StringMapColumn(view.getElement("partitionValues"), "cdc", "partitionValues", /* allow_null_values */ true);
    size = OptionalIntColumn(view.getElement("size"));
}

bool CDCColumns::has(size_t row) const
{
    if (!path.has(row))
    {
        if (size.has(row) || !partition_values.isEmpty(row))
            throwNoMandatoryField("cdc", "path");
        return false;
    }
    if (!size.has(row))
        throwNoMandatoryField("cdc", "size");
    return true;
}

MetadataColumns::MetadataColumns(const DB::Block & block)
{
    const TupleView view(block, "metaData");
    id = OptionalStringColumn(view.getElement("id"));
    schema_string = OptionalStringColumn(view.getElement("schemaString"));
    partition_columns = StringArrayColumn(view.getElement("partitionColumns"), "metaData", "partitionColumns");
    /// A property with a NULL value is not a property without a value: e.g. `delta.enableInCommitTimestamps` = null
    /// would be read as disabled in-commit timestamps.
    configuration = StringMapColumn(view.getElement("configuration"), "metaData", "configuration", /* allow_null_values */ false);
}

bool MetadataColumns::has(size_t row) const
{
    if (!id.has(row))
    {
        if (schema_string.has(row) || !partition_columns.isEmpty(row) || !configuration.isEmpty(row))
            throwNoMandatoryField("metaData", "id");
        return false;
    }
    if (!schema_string.has(row))
        throwNoMandatoryField("metaData", "schemaString");
    /// Without them, the table would be read as a table without partition columns and without properties
    /// (e.g. without column mapping), and the values of its columns would be read from the wrong places.
    if (!partition_columns.has(row))
        throwNoMandatoryField("metaData", "partitionColumns");
    if (!configuration.has(row))
        throwNoMandatoryField("metaData", "configuration");
    return true;
}

ProtocolColumns::ProtocolColumns(const DB::Block & block, const ActionsReader & reader)
{
    const TupleView view(block, "protocol");
    min_reader_version = OptionalIntColumn(view.getElement("minReaderVersion"));
    min_writer_version = OptionalIntColumn(view.getElement("minWriterVersion"));
    reader_features = StringArrayColumn(view.getElement("readerFeatures"), "protocol", "readerFeatures", reader.hasProtocolReaderFeatures());
    writer_features = StringArrayColumn(view.getElement("writerFeatures"), "protocol", "writerFeatures", reader.hasProtocolWriterFeatures());
}

bool ProtocolColumns::has(size_t row) const
{
    if (!min_reader_version.has(row))
    {
        if (min_writer_version.has(row) || !reader_features.isEmpty(row) || !writer_features.isEmpty(row))
            throwNoMandatoryField("protocol", "minReaderVersion");
        return false;
    }
    if (!min_writer_version.has(row))
        throwNoMandatoryField("protocol", "minWriterVersion");
    return true;
}

CommitInfoColumns::CommitInfoColumns(const DB::Block & block)
{
    const TupleView view(block, "commitInfo");
    in_commit_timestamp = OptionalIntColumn(view.getElement("inCommitTimestamp"));
}

SidecarColumns::SidecarColumns(const DB::Block & block)
{
    const TupleView view(block, "sidecar");
    path = OptionalStringColumn(view.getElement("path"));
    size_in_bytes = OptionalIntColumn(view.getElement("sizeInBytes"));
}

bool SidecarColumns::has(size_t row) const
{
    if (path.has(row))
        return true;
    if (size_in_bytes.has(row))
        throwNoMandatoryField("sidecar", "path");
    return false;
}

}

#endif
