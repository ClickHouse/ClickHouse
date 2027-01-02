#include <Processors/Formats/Impl/Parquet/SchemaConverter.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFilterInfo.h>
#include <Functions/DateTimeTransforms.h>
#include <Processors/Formats/Impl/Parquet/Decoding.h>
#include <Processors/Formats/Impl/Parquet/VariantUtils.h>
#include <Processors/Formats/Impl/Parquet/FileLogicalType.h>

#include <Poco/Dynamic/Var.h>
#include <Poco/Exception.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/String.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstring>
#include <boost/algorithm/string/predicate.hpp>
#include <fmt/ranges.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int DUPLICATE_COLUMN;
    extern const int COLUMN_QUERIED_MORE_THAN_ONCE;
    extern const int LOGICAL_ERROR;
    extern const int TYPE_MISMATCH;
    extern const int TOO_DEEP_RECURSION;
    extern const int NOT_IMPLEMENTED;
    extern const int THERE_IS_NO_COLUMN;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Parquet
{

namespace
{

bool isVariantLikeType(const IDataType * type)
{
    if (!type)
        return false;

    if (typeid_cast<const DataTypeDynamic *>(type))
        return true;
    if (typeid_cast<const DataTypeString *>(type))
        return true;
    if (typeid_cast<const DataTypeObject *>(type))
        return true;
    if (typeid_cast<const DataTypeVariant *>(type))
        return true;
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type))
        return isVariantLikeType(nullable->getNestedType().get());
    return false;
}

bool startsWithCaseInsensitiveASCII(std::string_view value, std::string_view prefix)
{
    if (value.size() < prefix.size())
        return false;

    for (size_t i = 0; i < prefix.size(); ++i)
    {
        if (std::tolower(static_cast<unsigned char>(value[i])) != std::tolower(static_cast<unsigned char>(prefix[i])))
            return false;
    }

    return true;
}

DataTypePtr makeExplicitParsedObjectTypeFromMetadataHint(std::string_view hint, bool primitive_output_nullable)
{
    DataTypePtr type;

    if (hint == "Dynamic" || hint == "Nullable(Dynamic)")
    {
        type = make_intrusive<DataTypeDynamic>();
    }
    else if (isStoredJSONVariantTypeHint(hint))
    {
        type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
    }
    else
    {
        return {};
    }

    /// `makeNullableSafe` rather than `DataTypeNullable`: `Dynamic` cannot be wrapped in
    /// `Nullable`, and it already represents missing values on its own.
    if (hint.starts_with("Nullable(") || primitive_output_nullable)
        type = makeNullableSafe(type);

    return type;
}

DataTypePtr makeExplicitParsedObjectTypeFromTypeHint(const DataTypePtr & type_hint, bool primitive_output_nullable)
{
    if (!type_hint)
        return {};

    bool nullable = false;
    DataTypePtr unwrapped = type_hint;
    while (unwrapped)
    {
        if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(unwrapped.get()))
        {
            unwrapped = low_cardinality->getDictionaryType();
            continue;
        }

        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(unwrapped.get()))
        {
            nullable = true;
            unwrapped = nullable_type->getNestedType();
            continue;
        }

        break;
    }

    DataTypePtr type;
    if (typeid_cast<const DataTypeDynamic *>(unwrapped.get()))
    {
        type = make_intrusive<DataTypeDynamic>();
    }
    else if (const auto * object_type = typeid_cast<const DataTypeObject *>(unwrapped.get()))
    {
        if (object_type->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON)
            return {};

        type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
    }
    else
    {
        return {};
    }

    if (nullable || primitive_output_nullable)
        type = makeNullableSafe(type);

    return type;
}

}

SchemaConverter::SchemaConverter(
    const FileFooter & file_footer_, const ReadOptions & options_,
    const Block * sample_block_, std::optional<UnorderedMapWithMemoryTracking<String, GeoColumnMetadata>> precomputed_geo_columns)
    : file_footer(file_footer_), file_metadata(file_footer_.metadata), options(options_), sample_block(sample_block_)
    , levels {LevelInfo {.def = 0, .rep = 0, .is_array = true}}
{
    if (precomputed_geo_columns.has_value())
        geo_columns = std::move(*precomputed_geo_columns);
    else if (options.format.parquet.allow_geoparquet_parser)
    {
        for (const auto & kv : file_metadata.key_value_metadata)
        {
            if (kv.key == "geo")
            {
                geo_columns = parseGeoMetadataEncoding(&kv.value);
                break;
            }
        }
    }

    for (const auto & kv : file_metadata.key_value_metadata)
    {
        if (kv.key == CLICKHOUSE_VARIANT_TYPE_HINTS_METADATA_KEY)
        {
            try
            {
                Poco::JSON::Parser parser;
                auto parsed = parser.parse(kv.value);
                const auto & object = *parsed.extract<Poco::JSON::Object::Ptr>();
                for (const auto & [column_name, raw_hint] : object)
                {
                    String hint = raw_hint.convert<String>();
                    if (hint.empty())
                        continue;

                    clickhouse_variant_type_hints.emplace(column_name, std::move(hint));
                }
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Malformed `Parquet` footer metadata key {}: {}",
                    kv.key,
                    e.displayText());
            }
        }
        else if (kv.key == CLICKHOUSE_VARIANT_WRAPPER_PATHS_METADATA_KEY)
        {
            has_clickhouse_variant_wrapper_paths_metadata = true;
            try
            {
                Poco::JSON::Parser parser;
                auto parsed = parser.parse(kv.value);
                const auto & array = *parsed.extract<Poco::JSON::Array::Ptr>();
                for (size_t i = 0; i < array.size(); ++i)
                    clickhouse_variant_wrapper_paths.emplace(array.getElement<String>(static_cast<UInt32>(i)));
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Malformed `Parquet` footer metadata key {}: {}",
                    kv.key,
                    e.displayText());
            }
        }
    }
}

void SchemaConverter::initVariantMetadataPathTracking(TraversalNode & node) const
{
    node.track_schema_path = has_clickhouse_variant_wrapper_paths_metadata;
    /// The type hints are used only by schema inference.
    node.track_type_hint_path = !sample_block && !clickhouse_variant_type_hints.empty();
}

void SchemaConverter::checkSchemaReadDepth(size_t depth) const
{
    /// max_parser_depth == 0 means unlimited (matching the SQL parser), leaving only checkStackSize.
    if (options.format.max_parser_depth != 0 && depth > options.format.max_parser_depth)
    {
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Maximum parse depth ({}) exceeded while traversing `Parquet` schema. Consider raising `max_parser_depth` setting.",
            options.format.max_parser_depth);
    }
    /// Every recursive schema traversal (including the pre-scans `collectSchemaElementPaths`,
    /// `schemaIdxAfterSubtree` and `skipSchemaSubtree`) goes through this helper, so the stack
    /// backstop here protects all of them when the depth limit is disabled or raised.
    checkStackSize();
}

bool SchemaConverter::isAbsentFromFile(const String & path) const
{
    const auto & encoding = column_mapper->getStorageColumnEncoding();
    auto field_id = encoding.find(path);
    if (field_id == encoding.end())
        return false;

    const std::optional<UnorderedSetWithMemoryTracking<Int64>> * level_field_ids = &top_level_field_ids;
    if (const String parent = column_mapper->getIcebergParentPath(path); !parent.empty())
    {
        auto it = struct_field_ids.find(parent);
        if (it == struct_field_ids.end())
        {
            /// The struct is not in the file either: the field has a value only if the struct has a default. The struct is
            /// the one that has this field, not a column that has its dot-joined name.
            const Field * parent_default = column_mapper->getIcebergInitialDefault(parent, column_mapper->getIcebergParentKind(path));
            return parent_default && parent_default->getType() == Field::Types::Tuple && isAbsentFromFile(parent);
        }
        level_field_ids = &it->second;
    }
    return level_field_ids->has_value() && !(*level_field_ids)->contains(field_id->second);
}

std::optional<Field>
SchemaConverter::getAbsentFieldDefault(const String & field, const String & path, const DataTypePtr & type, bool is_struct_field) const
{
    const auto kind = is_struct_field ? ColumnMapper::IcebergPathKind::StructField : ColumnMapper::IcebergPathKind::Column;
    if (!column_mapper || !column_mapper->getIcebergInitialDefault(field, kind) || !isAbsentFromFile(field))
        return {};
    return column_mapper->getIcebergInitialDefault(field, path, type, kind);
}

std::optional<SchemaConverter::AbsentField> SchemaConverter::getAbsentField(
    const TraversalNode & node, std::string_view name, const parq::SchemaElement & element) const
{
    /// A map or a list that is not a field of the table has no key, value or element of the table.
    if (!column_mapper || node.not_in_datalake_schema)
        return {};
    /// The field id of the file or the one the name mapping assigns. In a file read through a name mapping, a field that
    /// the mapping gives no field id is not the field of the table; in a file without field ids and a name mapping, the
    /// fields are taken by position.
    const std::optional<Int64> field_id_in_file = getFieldId(element);
    if (!field_id_in_file && name_mapped_field_ids.empty())
        return {};
    String field = fmt::format("{}.{}", node.getColumnMapperPath(), name);
    const auto & encoding = column_mapper->getStorageColumnEncoding();
    auto field_id = encoding.find(field);
    if (field_id == encoding.end() || field_id->second == field_id_in_file)
        return {};

    AbsentField res;
    res.required = !column_mapper->isIcebergOptionalPath(field);
    res.field = std::move(field);
    res.field_id = field_id->second;
    res.name_in_file = element.name;
    res.field_id_in_file = field_id_in_file;
    res.column_name = node.getNameForLogging();
    return res;
}

void SchemaConverter::AbsentField::throwIfRequired() const
{
    /// By the column projection rules (https://iceberg.apache.org/spec/#column-projection) a field absent from a data file
    /// is NULL: a map key, a map value and a list element are not partition values and have no `initial-default`, and a name
    /// mapping is for the fields without ids.
    if (required)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Required Iceberg field `{}` (field id {}) is missing from the Parquet file: `{}` in its place in column {} has {}",
            field, field_id, name_in_file, column_name,
            field_id_in_file ? fmt::format("field id {}", *field_id_in_file) : String("no field id in the name mapping"));
}

void SchemaConverter::checkHasColumns()
{
    if (file_metadata.schema.size() < 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet file has no columns");
    if (file_metadata.schema.at(0).num_children <= 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Schema root has no children");
}

void SchemaConverter::prepareForReading()
{
    chassert(sample_block);
    checkHasColumns();
    assignFieldIdsFromNameMapping();

    for (const auto & column : *sample_block)
        max_requested_name_size = std::max(max_requested_name_size, column.name.size());

    /// With a data lake column mapper, names that differ only by case are different fields.
    if (options.format.parquet.case_insensitive_column_matching && !column_mapper)
    {
        VectorWithMemoryTracking<std::string_view> names;
        for (const auto & column : *sample_block)
            names.push_back(column.name);
        std::sort(names.begin(), names.end(), [](std::string_view a, std::string_view b) { return boost::ilexicographical_compare(a, b); });
        requested_case_variants
            = std::adjacent_find(names.begin(), names.end(), [](std::string_view a, std::string_view b) { return boost::iequals(a, b); })
            != names.end();
    }

    size_t top_level_columns = size_t(file_metadata.schema.at(0).num_children);

    bool has_dotted_requested_column = false;
    for (const auto & column : *sample_block)
        has_dotted_requested_column |= column.name.contains('.');
    if (has_dotted_requested_column)
    {
        size_t idx = 1;
        for (size_t i = 0; i < top_level_columns; ++i)
            idx = collectSchemaElementPaths(idx, "", 1);
    }

    /// DFS the schema tree.
    top_level_field_ids.emplace();
    for (size_t i = 0; i < top_level_columns; ++i)
    {
        TraversalNode node;
        initVariantMetadataPathTracking(node);
        processSubtree(node, 1);
        addFieldIdOfLevel(*node.element, top_level_field_ids);
    }

    /// Check that all requested columns were found.
    VectorWithMemoryTracking<UInt8> found_columns(sample_block->columns());
    for (const auto & col : output_columns)
    {
        if (!col.idx_in_output_block.has_value())
            continue;
        size_t idx = col.idx_in_output_block.value();
        if (found_columns.at(idx))
            throw Exception(
                ErrorCodes::DUPLICATE_COLUMN,
                "There are multiple columns with name `{}` in the parquet file. Note that a nested element is addressed by "
                "its flattened path, so it collides with a top-level column that has a dot in its name",
                sample_block->getByPosition(idx).name);
        found_columns[idx] = true;

        if (col.primitive_dependencies.empty())
            continue;

        for (size_t primitive_idx : col.primitive_dependencies)
        {
            PrimitiveColumnInfo & primitive = primitive_columns.at(primitive_idx);
            primitive.dependent_output_idxs_in_block.push_back(idx);
            if (primitive.idx_in_output_block == UINT64_MAX)
                primitive.idx_in_output_block = idx;
        }
    }
    for (const String & name : external_columns)
    {
        size_t idx = sample_block->getPositionByName(name, /* case_insensitive= */ false);
        /// Note: it may already be true, if PREWHERE expression passes a column through.
        found_columns[idx] = true;
    }

    for (size_t i = 0; i < found_columns.size(); ++i)
    {
        if (found_columns[i])
            continue;
        /// Before the defaults of absent fields: the field that the file has in the place of a list element says nothing about
        /// the fields of the element.
        if (addMissingColumnOfAbsentListElement(i))
            continue;
        const auto & missing_column = sample_block->getByPosition(i);
        const String field = column_mapper ? column_mapper->getIcebergFieldPath(missing_column.name) : String{};
        auto missing_column_default = getAbsentFieldDefault(field, missing_column.name, missing_column.type, /*is_struct_field=*/ false);
        /// A column of the data lake schema named `arr.x` is not an element of the tuples of an array `arr`.
        const bool is_column_of_schema = column_mapper && column_mapper->isIcebergColumnName(missing_column.name);
        if (!missing_column_default && !is_column_of_schema && addMissingElementOfTupleInArray(i))
            continue;
        if (!options.format.parquet.allow_missing_columns && !missing_column_default)
            throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column {} was not found in parquet schema", missing_column.name);

        OutputColumnInfo & missing_output = output_columns.emplace_back();
        missing_output.idx_in_output_block = i;
        missing_output.name = missing_column.name;
        missing_output.input_type = missing_column.type;
        missing_output.output_type = missing_output.input_type;
        missing_output.is_missing_column = true;
        missing_output.missing_column_default = std::move(missing_column_default);
    }

}

NamesAndTypesList SchemaConverter::inferSchema()
{
    chassert(!sample_block);
    checkHasColumns();
    size_t top_level_columns = size_t(file_metadata.schema.at(0).num_children);
    NamesAndTypesList res;
    for (size_t i = 0; i < top_level_columns; ++i)
    {
        TraversalNode node;
        node.requested = true;
        initVariantMetadataPathTracking(node);
        processSubtree(node, 1);
        if (node.output_idx.has_value())
        {
            const OutputColumnInfo & col = output_columns.at(node.output_idx.value());
            res.emplace_back(col.name, col.output_type);
        }
    }
    return res;
}

bool SchemaConverter::requestedNameHasPrefix(std::string_view name, std::string_view full_prefix, size_t case_insensitive_prefix_size) const
{
    if (name.size() < full_prefix.size())
        return false;

    if (!options.format.parquet.case_insensitive_column_matching)
        return name.starts_with(full_prefix);

    const size_t insensitive_size = std::min(case_insensitive_prefix_size, full_prefix.size());
    return startsWithCaseInsensitiveASCII(name, full_prefix.substr(0, insensitive_size))
        && name.substr(insensitive_size, full_prefix.size() - insensitive_size) == full_prefix.substr(insensitive_size);
}

bool SchemaConverter::hasRequestedDescendantColumn(const String & prefix, size_t case_insensitive_prefix_size) const
{
    if (!sample_block || prefix.empty())
        return false;

    String full_prefix = prefix + ".";
    for (const auto & column : *sample_block)
    {
        if (requestedNameHasPrefix(column.name, full_prefix, case_insensitive_prefix_size))
            return true;
    }

    return false;
}

VectorWithMemoryTracking<std::pair<size_t, String>> SchemaConverter::collectRequestedSubcolumns(
    const String & prefix, size_t case_insensitive_prefix_size) const
{
    if (!sample_block || prefix.empty())
        return {};

    VectorWithMemoryTracking<std::pair<size_t, String>> requested_subcolumns;
    String full_prefix = prefix + ".";
    for (size_t i = 0; i < sample_block->columns(); ++i)
    {
        const auto & requested_column = sample_block->getByPosition(i);
        if (!requestedNameHasPrefix(requested_column.name, full_prefix, case_insensitive_prefix_size))
            continue;

        requested_subcolumns.emplace_back(i, requested_column.name.substr(full_prefix.size()));
    }

    return requested_subcolumns;
}

size_t SchemaConverter::collectSchemaElementPaths(size_t idx, const String & prefix, size_t depth)
{
    checkSchemaReadDepth(depth);

    if (idx >= file_metadata.schema.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

    const auto & element = file_metadata.schema.at(idx);
    String path = prefix.empty() ? element.name : prefix + "." + element.name;
    if (options.format.parquet.case_insensitive_column_matching)
        path = Poco::toLower(path);

    size_t next_idx = idx + 1;
    if (element.__isset.num_children)
        for (Int32 i = 0; i < element.num_children; ++i)
            next_idx = collectSchemaElementPaths(next_idx, path, depth + 1);

    schema_element_paths.insert(std::move(path));
    return next_idx;
}

size_t SchemaConverter::schemaIdxAfterSubtree(size_t idx, size_t depth) const
{
    checkSchemaReadDepth(depth);

    if (idx >= file_metadata.schema.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

    const auto & element = file_metadata.schema.at(idx);
    size_t next_idx = idx + 1;

    if (!element.__isset.num_children || element.num_children <= 0)
        return next_idx;

    for (Int32 i = 0; i < element.num_children; ++i)
        next_idx = schemaIdxAfterSubtree(next_idx, depth + 1);

    return next_idx;
}

std::string_view SchemaConverter::useColumnMapperIfNeeded(
    const parq::SchemaElement & element, const String & current_path, bool & out_not_in_schema) const
{
    out_not_in_schema = false;
    if (!column_mapper)
        return element.name;
    const auto & map = column_mapper->getFieldIdToClickHouseName();
    const std::optional<Int64> field_id = getFieldId(element);
    if (!field_id)
    {
        /// In a file read through a name mapping, a field that the mapping gives no field id is not in the table.
        out_not_in_schema = !name_mapped_field_ids.empty();
        return element.name;
    }
    auto it = map.find(*field_id);
    if (it == map.end())
    {
        /// Reserved field ids (https://iceberg.apache.org/spec/#reserved-field-ids) are not part of
        /// the table schema, e.g. the v3 row-lineage fields `_row_id` (2147483540) and
        /// `_last_updated_sequence_number` (2147483539) that spec-compliant writers materialize
        /// into data files. Those are requested by their physical name, so they are matched by name.
        if (ColumnMapper::isReservedIcebergFieldId(*field_id))
            return element.name;

        /// A reader projects by field id, so a file column whose id is not in the read schema is
        /// not selected (https://iceberg.apache.org/spec/#column-projection). This covers a column
        /// dropped from the table, since `DROP COLUMN` is metadata-only and data files keep the
        /// column, and a private column of the writer, e.g. `_CHANGE_TIMESTAMP` (2147483345) that
        /// BigQuery writes into the files of its managed Iceberg tables but keeps out of the schema.
        out_not_in_schema = true;
        return element.name;
    }

    /// At top level (empty path), return the full mapped name. For nested
    /// elements, strip the parent path prefix to get the child name.
    if (current_path.empty())
        return it->second;

    /// Strip "current_path." prefix to get the child name (preserves dots in child names)
    std::string_view mapped = it->second;
    if (mapped.starts_with(current_path) && mapped.size() > current_path.size()
        && mapped[current_path.size()] == '.')
        return mapped.substr(current_path.size() + 1);

    return it->second;
}

bool SchemaConverter::canLendPath(const TraversalNode & node) const
{
    /// `ColumnMapper` can replace a path with a shorter one (`setListElementColumnMapperPath`).
    return sample_block && !column_mapper && !node.requested && node.name.size() >= max_requested_name_size;
}

void SchemaConverter::setListElementColumnMapperPath(TraversalNode & subnode) const
{
    if (!column_mapper)
        return;
    if (const std::optional<Int64> field_id = getFieldId(file_metadata.schema.at(schema_idx)))
    {
        const auto & field_id_map = column_mapper->getFieldIdToClickHouseName();
        if (auto it = field_id_map.find(*field_id); it != field_id_map.end())
            subnode.column_mapper_path = std::string(it->second);
    }
}

bool SchemaConverter::matchesCaseInsensitively(const parq::SchemaElement & element) const
{
    if (!options.format.parquet.case_insensitive_column_matching)
        return false;
    if (!column_mapper)
        return true;
    const std::optional<Int64> field_id = getFieldId(element);
    return !(field_id && column_mapper->getFieldIdToClickHouseName().contains(*field_id));
}

static bool isPrimitiveNode(const parq::SchemaElement & elem)
{
    /// `parquet.thrift` says "[num_children] is not set when the element is a primitive type".
    /// If it's set but has value 0, logically it should be an empty tuple/struct.
    /// But in practice some writers are sloppy about it and set this field to 0 (rather than unset)
    /// for primitive columns. E.g.
    /// tests/queries/0_stateless/data_hive/partitioning/non_existing_column=Elizabeth/sample.parquet
    return !elem.__isset.num_children || (elem.num_children == 0 && elem.__isset.type);
}

static void checkSchemaDepth(size_t depth, size_t max_parser_depth)
{
    if (max_parser_depth != 0 && depth > max_parser_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Parquet schema is nested deeper than the limit ({}). It can be raised with the setting "
            "'max_parser_depth', but a very deeply nested schema is rarely intentional",
            max_parser_depth);
}

/// Whether the repeated child of a LIST group is the middle level of a three-level list, whose only child is the element.
/// Otherwise the repeated child is the element itself (a two-level list): a primitive, a group with several fields,
/// an unannotated group named `array` or `<list name>_tuple` even if it has only one field (rule 4 of the LIST
/// backward-compatibility rules), and a group annotated with `FILE`, since the middle level has no annotation.
/// The traversal that reads the file and the one that assigns the field ids of a name mapping both ask this, so that
/// they take the same schema element for the element of the list.
static bool listHasMiddleLevel(const parq::SchemaElement & list, const parq::SchemaElement & repeated)
{
    if (repeated.num_children != 1)
        return false;
    /// An annotated repeated group (like `MAP`, `LIST` or `FILE`) is the element itself (a two-level list), even if
    /// it has only one field: the middle level of a three-level list has no annotation.
    /// So is an unannotated one named `array` or `<list name>_tuple` (rule 4 of the LIST backward-compatibility rules).
    const bool is_two_level_element = repeated.__isset.logicalType || repeated.__isset.converted_type
        || repeated.name == "array" || repeated.name == list.name + "_tuple";
    return !is_two_level_element;
}

/// Assigns the ids of the subtree at `schema[idx]` like Iceberg's `ApplyNameMapping`, looking the element up in `scope`
/// as `lookup_name` (its own name if not set). Returns the index after the subtree.
/// An entry of the mapping without a field id names a field of the data files that is not in the table
/// (https://iceberg.apache.org/spec/#column-projection). Nothing under such a field is in the table either: a reader
/// selects the fields of a struct by their ids, so it does not get to what is under a field without one. So the entries
/// nested in an entry without a field id are not used, and no element under it gets an id.
static size_t assignNameMappedFieldIds(
    const std::vector<parq::SchemaElement> & schema, // STYLE_CHECK_ALLOW_STD_CONTAINERS -- thrift `parq::FileMetaData::schema`
    size_t idx,
    std::optional<std::string_view> lookup_name,
    const IcebergNameMapping * scope,
    size_t depth,
    size_t max_parser_depth,
    VectorWithMemoryTracking<std::optional<Int64>> & out)
{
    checkStackSize();
    checkSchemaDepth(depth, max_parser_depth);
    if (idx >= schema.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

    const parq::SchemaElement & element = schema[idx];
    const IcebergNameMapping * child_scope = nullptr;
    if (scope)
    {
        auto it = scope->fields.find(String(lookup_name.value_or(element.name)));
        if (it != scope->fields.end() && it->second.field_id)
        {
            out[idx] = it->second.field_id;
            child_scope = it->second.nested.get();
        }
    }

    size_t next = idx + 1;
    if (isPrimitiveNode(element))
        return next;
    if (element.num_children < 0 || size_t(element.num_children) > schema.size() - next)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Parquet schema element {} declares {} children, but only {} schema elements remain in the file",
            element.name,
            element.num_children,
            schema.size() - next);

    const bool is_list = element.converted_type == parq::ConvertedType::LIST || element.logicalType.__isset.LIST;
    const bool is_map = element.converted_type == parq::ConvertedType::MAP || element.converted_type == parq::ConvertedType::MAP_KEY_VALUE
        || element.logicalType.__isset.MAP;
    if (is_list && element.num_children == 1 && schema[next].repetition_type == parq::FieldRepetitionType::REPEATED)
    {
        if (listHasMiddleLevel(element, schema[next]))
            return assignNameMappedFieldIds(schema, next + 1, "element", child_scope, depth + 2, max_parser_depth, out);
        return assignNameMappedFieldIds(schema, next, "element", child_scope, depth + 1, max_parser_depth, out);
    }
    if (is_map && element.num_children == 1 && schema[next].repetition_type == parq::FieldRepetitionType::REPEATED
        && schema[next].num_children == 2)
    {
        next = assignNameMappedFieldIds(schema, next + 1, "key", child_scope, depth + 2, max_parser_depth, out);
        return assignNameMappedFieldIds(schema, next, "value", child_scope, depth + 2, max_parser_depth, out);
    }
    for (size_t i = 0; i < size_t(element.num_children); ++i)
        next = assignNameMappedFieldIds(schema, next, std::nullopt, child_scope, depth + 1, max_parser_depth, out);
    return next;
}

void SchemaConverter::assignFieldIdsFromNameMapping()
{
    const auto & schema = file_metadata.schema;
    /// Like Iceberg readers, use the name mapping only for a file in which no element has a field id.
    if (!name_mapped_field_ids.empty() || !column_mapper || !column_mapper->getIcebergNameMapping() || schema.size() < 2
        || std::any_of(schema.begin() + 1, schema.end(), [](const auto & e) { return e.__isset.field_id; }))
        return;
    name_mapped_field_ids.assign(schema.size(), std::nullopt);
    size_t idx = 1;
    for (size_t i = 0; i < size_t(schema.at(0).num_children); ++i)
        idx = assignNameMappedFieldIds(
            schema, idx, std::nullopt, column_mapper->getIcebergNameMapping().get(), /*depth=*/ 1, options.format.max_parser_depth,
            name_mapped_field_ids);
}

std::optional<Int64> SchemaConverter::getFieldId(const parq::SchemaElement & element) const
{
    if (element.__isset.field_id)
        return element.field_id;
    if (name_mapped_field_ids.empty())
        return std::nullopt;
    return name_mapped_field_ids.at(static_cast<size_t>(&element - file_metadata.schema.data()));
}

void SchemaConverter::addFieldIdOfLevel(const parq::SchemaElement & element, std::optional<UnorderedSetWithMemoryTracking<Int64>> & level_field_ids) const
{
    if (const std::optional<Int64> field_id = getFieldId(element))
    {
        if (level_field_ids)
            level_field_ids->insert(*field_id);
    }
    else if (name_mapped_field_ids.empty())
        level_field_ids.reset();
}

/// Checks that the children of a group annotated with the `FILE` logical type are the fields
/// defined by the specification, with the specified physical and logical types and `OPTIONAL`
/// repetition. Apart from this, the group is read as an ordinary `Tuple`.
///
/// The values are not validated: a row whose fields do not form a valid reference (e.g. `offset`
/// without `uri`, or no fields set at all) is returned as is, with each field as stored. The
/// specification allows a reader to return a null reference for such rows, and returning the
/// stored fields is not less informative than that (a reference with all fields null is the null
/// reference), while avoiding a pass over the values.
static void validateFileLogicalTypeGroup(const parq::FileMetaData & file_metadata, size_t group_schema_idx, const std::function<String()> & get_name_for_logging)
{
    const parq::SchemaElement & group = file_metadata.schema.at(group_schema_idx);
    const size_t first_child_idx = group_schema_idx + 1;

    UnorderedSetWithMemoryTracking<std::string_view> seen_names;
    for (size_t i = 0; i < size_t(group.num_children); ++i)
    {
        /// Every child must be a primitive node (checked below), so the children are consecutive.
        const parq::SchemaElement & field = file_metadata.schema[first_child_idx + i];
        const std::optional<FileLogicalTypeFieldKind> kind = getFileLogicalTypeFieldKind(field.name);
        if (!kind.has_value())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but contains unrecognized field `{}`. Valid fields are: {}",
                get_name_for_logging(), field.name, file_logical_type_field_names);
        if (!seen_names.insert(field.name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but contains field `{}` more than once", get_name_for_logging(), field.name);
        if (!isPrimitiveNode(field))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but its field `{}` is a group", get_name_for_logging(), field.name);
        if (field.repetition_type != parq::FieldRepetitionType::OPTIONAL)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but its field `{}` is not OPTIONAL", get_name_for_logging(), field.name);

        const parq::LogicalType & logical = field.logicalType;
        const bool has_annotation = field.__isset.logicalType || field.__isset.converted_type;
        bool valid_type = false;
        std::string_view expected_type;
        switch (*kind)
        {
            case FileLogicalTypeFieldKind::String:
                expected_type = "BYTE_ARRAY annotated with STRING";
                valid_type = field.type == parq::Type::BYTE_ARRAY
                    && (field.__isset.logicalType ? logical.__isset.STRING
                                                  : field.__isset.converted_type && field.converted_type == parq::ConvertedType::UTF8);
                break;
            case FileLogicalTypeFieldKind::Int64:
                /// An `INTEGER(64, true)` annotation means the same as no annotation.
                expected_type = "INT64";
                valid_type = field.type == parq::Type::INT64
                    && (!has_annotation
                        || (field.__isset.logicalType && logical.__isset.INTEGER && logical.INTEGER.bitWidth == 64 && logical.INTEGER.isSigned)
                        || (!field.__isset.logicalType && field.converted_type == parq::ConvertedType::INT_64));
                break;
            case FileLogicalTypeFieldKind::Binary:
                expected_type = "BYTE_ARRAY without annotation";
                valid_type = field.type == parq::Type::BYTE_ARRAY && !has_annotation;
                break;
        }
        if (!field.__isset.type || !valid_type)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but its field `{}` has unexpected type (expected {}): {}",
                get_name_for_logging(), field.name, expected_type, thriftToString(field));
    }
}

void SchemaConverter::processSubtree(TraversalNode & node, size_t depth)
{
    checkSchemaReadDepth(depth);

    /// A non-empty path of this size gets longer than every requested name, so it matches no column.
    if (!requested_case_variants || (!node.name.empty() && node.name.size() >= max_requested_name_size))
    {
        processSubtreeImpl(node, depth);
        return;
    }

    /// Columns whose names differ only by case can match one element: it is read for each, with its own type.
    const TraversalNode unbound = node;
    const size_t schema_idx_before = schema_idx;
    const size_t primitive_column_idx_before = primitive_column_idx;
    processSubtreeImpl(node, depth);
    for (size_t match = 1; match < node.matches; ++match)
    {
        const size_t leaves_in_arrays_size = leaves_in_arrays.size();
        const size_t tuples_in_arrays_size = tuples_in_arrays.size();
        schema_idx = schema_idx_before;
        primitive_column_idx = primitive_column_idx_before;
        TraversalNode again = unbound;
        again.match = match;
        processSubtreeImpl(again, depth);
        leaves_in_arrays.resize(leaves_in_arrays_size);
        tuples_in_arrays.resize(tuples_in_arrays_size);
    }
}

void SchemaConverter::processSubtreeImpl(TraversalNode & node, size_t depth)
{
    /// Reject deeply nested schemas before recursing. The def-level guard below (def == UINT8_MAX)
    /// only counts OPTIONAL/REPEATED nodes, so a chain of REQUIRED groups would bypass it and
    /// overflow the native stack. Track the real recursion depth unconditionally and reject early;
    /// checkStackSize is a last-resort backstop if max_parser_depth is raised.
    /// max_parser_depth == 0 means unlimited (matching the SQL parser), leaving only checkStackSize.
    checkStackSize();
    ++recursion_depth;
    SCOPE_EXIT({ --recursion_depth; });
    checkSchemaDepth(recursion_depth, options.format.max_parser_depth);

    if (node.type_hint)
        chassert(node.requested);
    node.element = &file_metadata.schema.at(schema_idx);
    schema_idx += 1;
    node.appendSchemaPathComponent(node.element->name);
    const size_t leaves_start = leaves_in_arrays.size();

    std::optional<size_t> idx_in_output_block;
    size_t wrap_in_arrays = 0;
    DataTypePtr outer_type_hint;
    auto applyTypeHintFromMetadata = [&]()
    {
        if (!sample_block && !node.type_hint && !node.type_hint_path.empty())
        {
            auto it = clickhouse_variant_type_hints.find(node.type_hint_path);
            if (it != clickhouse_variant_type_hints.end())
                node.type_hint = DB::Parquet::getVariantTypeHintFromMetadata(it->second, options.format.parquet.enable_json_parsing);
        }
    };

    if (node.schema_context == SchemaContext::None || node.schema_context == SchemaContext::MapKey)
    {
        const bool is_top_level = node.name.empty();
        bool not_in_schema = false;
        if (!node.variant || !node.variant->suppress_name_component)
            node.appendNameComponent(node.element->name, useColumnMapperIfNeeded(*node.element, node.getColumnMapperPath(), not_in_schema));
        else
            node.variant->suppress_name_component = false;
        node.not_in_datalake_schema |= not_in_schema;

        applyTypeHintFromMetadata();

        outer_type_hint = node.type_hint;

        /// The name of an element inside a column is its dot-joined path, in which the arrays are not named, and a column
        /// of the data lake schema can have this name too (a column `a.b` beside a struct `a`, or a list `a` of structs,
        /// with a field `b`). A requested column with this name is that column, which the file has at the top level or
        /// does not have, so this element is not requested by it: a column name is resolved before a subcolumn.
        const bool has_name_of_column = !is_top_level && column_mapper && column_mapper->isIcebergColumnName(node.name);

        /// A column that is not in the data lake schema is never requested, and its physical name
        /// may coincide with an unrelated column of the current schema (e.g. a dropped `x` and a
        /// later re-added `x` have different field ids), so it must not be matched by name.
        /// Neither must anything under it, whatever field id it has: a reader gets to a field through the fields it
        /// is in, so a subcolumn requested alone is the one that reading the whole column gives.
        /// Neither is a field in the place of an absent map key, map value or list element, even if its field id is of the table.
        if (sample_block && !node.not_in_datalake_schema && !has_name_of_column && !node.inside_absent_field
            && (!node.variant || !node.variant->skip_requested_lookup) && node.name.size() <= max_requested_name_size)
        {
            /// Doing this lookup on each schema element to support reading individual tuple elements.
            /// E.g.:
            ///   insert into function file('t.parquet') select [(10,20,30)] as x;
            ///   select * from file('t.parquet', Parquet, '`x.2` Array(UInt8)'); -- outputs [20]
            std::optional<size_t> pos;
            if (node.variant && node.variant->inside_typed_value && matchesCaseInsensitively(*node.element))
            {
                /// The fields of a shredded `VARIANT` object are object keys, which are case-sensitive (as the `JSON`
                /// paths of the whole value are), so only the name of the column is matched case-insensitively.
                /// Otherwise a projected path would differ from the same path of the whole value.
                const size_t root_size = std::min(node.variant->typed_value_root_name_size, node.name.size());
                const std::string_view root = std::string_view(node.name).substr(0, root_size);
                const std::string_view keys = std::string_view(node.name).substr(root_size);
                for (size_t i = 0; i < sample_block->columns(); ++i)
                {
                    const std::string_view candidate = sample_block->getByPosition(i).name;
                    if (candidate.size() != node.name.size() || candidate.substr(root_size) != keys
                        || !boost::iequals(candidate.substr(0, root_size), root))
                        continue;
                    if (!requested_case_variants)
                    {
                        pos = i;
                        break;
                    }
                    /// Columns whose names differ only by the case of the root can match one element.
                    if (node.matches == node.match)
                        pos = i;
                    ++node.matches;
                }
            }
            else if (!requested_case_variants)
                pos = sample_block->findPositionByName(node.name, matchesCaseInsensitively(*node.element));
            else
            {
                for (size_t i = 0; i < sample_block->columns(); ++i)
                {
                    if (!boost::iequals(sample_block->getByPosition(i).name, node.name))
                        continue;
                    if (node.matches == node.match)
                        pos = i;
                    ++node.matches;
                }
            }
            if (pos.has_value())
            {
                const auto & sample_column = sample_block->getByPosition(pos.value());
                if ((node.requested
                     && (!sample_column.name.contains('.') || !node.type_hint || !node.type_hint->equals(*sample_column.type)))
                    || node.inside_skipped_map_element)
                {
                    throw Exception(
                        ErrorCodes::COLUMN_QUERIED_MORE_THAN_ONCE,
                        "Requested column {} is part of another requested column",
                        node.getNameForLogging());
                }

                node.requested = true;
                node.is_requested_column = true;
                /// Match case. Keep the name according to the parquet schema, it is used to look up
                /// the GeoParquet metadata.
                const String & requested_name = sample_column.name;
                if (!node.parquet_name.has_value() && requested_name != node.name)
                    node.parquet_name = node.name;
                node.name = requested_name;
                node.type_hint = sample_column.type;
                outer_type_hint = node.type_hint; // before unwrapping arrays

                if (options.map_columns_read_by_keys.contains(node.name))
                    node.map_element_to_skip = 1;
                else if (options.map_columns_read_by_values.contains(node.name))
                    node.map_element_to_skip = 0;

                for (size_t i = 1; i < levels.size(); ++i)
                {
                    if (levels[i].is_array)
                    {
                        const DataTypeArray * array = typeid_cast<const DataTypeArray *>(node.type_hint.get());
                        if (!array)
                            throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of nested column {} doesn't match parquet schema: parquet type is Array, requested type is {}", node.getNameForLogging(), node.type_hint->getName());
                        node.type_hint = array->getNestedType();
                        wrap_in_arrays += 1;
                    }
                }
                chassert(wrap_in_arrays == levels.back().rep);

                idx_in_output_block = pos;
            }
        }
        else
        {
            if (node.variant)
                node.variant->skip_requested_lookup = false;
        }
    }
    else
    {
        if (node.schema_context == SchemaContext::ListElement)
            node.appendTypeHintPathComponent("element");

        outer_type_hint = node.type_hint;
    }

    /// GeoParquet geometry column with a native (GeoArrow) encoding: nested lists of
    /// `struct<x, y>` with the same layout as the corresponding geo type. Read it as a regular
    /// nested column, requesting the geo type (so that it is also the inferred type). If `Geometry`
    /// is requested, read the specific geo type and convert it at the end.
    /// Only top-level columns, because geometry columns must be at the root of the schema.
    DataTypePtr native_geo_type;
    if (node.requested && levels.size() == 1 && node.schema_context == SchemaContext::None
        && options.format.parquet.allow_geoparquet_parser && !isPrimitiveNode(*node.element))
    {
        auto geo_it = geo_columns.find(node.getParquetName());
        if (geo_it != geo_columns.end() && geo_it->second.encoding == GeoEncoding::Native)
        {
            DataTypePtr geo_type = getGeoDataType(geo_it->second.type);
            if (!node.type_hint)
            {
                node.type_hint = geo_type;
                outer_type_hint = geo_type;
                native_geo_type = geo_type;
            }
            else if (node.type_hint->getName() == "Geometry")
            {
                node.type_hint = geo_type;
                native_geo_type = geo_type;
            }
        }
    }

    size_t prev_levels_size = levels.size();
    SCOPE_EXIT(
        {
            chassert(levels.size() >= prev_levels_size);
            levels.resize(prev_levels_size);
        });

    if (node.element->repetition_type != parq::FieldRepetitionType::REQUIRED)
    {
        LevelInfo prev = levels.back();
        if (prev.def == UINT8_MAX)
            throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "Parquet column {} has extremely deeply nested (>255 levels) arrays or nullables", node.getNameForLogging());
        auto level = LevelInfo {.def = UInt8(prev.def + 1), .rep = prev.rep};
        if (node.element->repetition_type == parq::FieldRepetitionType::REPEATED)
        {
            level.rep += 1; // no overflow, rep <= def
            level.is_array = true;

            /// We'll first process schema for array element type, then wrap it in Array type.
            if (node.type_hint)
            {
                const DataTypeArray * array_type = typeid_cast<const DataTypeArray *>(node.type_hint.get());
                if (!array_type)
                    throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of column {} doesn't match parquet schema: parquet type is Array, requested type is {}", node.getNameForLogging(), node.type_hint->getName());
                node.type_hint = array_type->getNestedType();
            }
        }
        chassert(level.def == levels.size());
        levels.push_back(level);
    }

    if (node.schema_context == SchemaContext::ListElement)
        applyTypeHintFromMetadata();

    /// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md

    /// A `FILE` group is validated regardless of whether it is requested (even partially, like
    /// `file.uri`), because a schema that violates the specification makes the file invalid.
    /// After that it is read as a `Tuple`, which is what processSubtreeTuple below produces for it.
    if (node.element->logicalType.__isset.FILE)
    {
        if (isPrimitiveNode(*node.element))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Parquet column {} has `FILE` logical type, but it is a primitive column rather than a group", node.getNameForLogging());
        validateFileLogicalTypeGroup(file_metadata, schema_idx - 1, [&] { return node.getNameForLogging(); });
    }

    if (!processSubtreePrimitive(node) &&
        !processSubtreeVariant(node, depth) &&
        !processSubtreeVariantTypedWrapper(node, depth) &&
        !processSubtreeMap(node, depth) &&
        !processSubtreeArrayOuter(node, depth) &&
        !processSubtreeArrayInner(node, depth) &&
        !processSubtreeDynamic(node, depth))
    {
        processSubtreeTuple(node, depth);
    }

    if (!node.output_idx.has_value())
        return;
    if (!node.requested)
        return; // we just needed to recurse to children, not interested in output_idx

    auto make_array = [&](UInt8 rep)
    {
        size_t array_idx = output_columns.size();
        OutputColumnInfo & array = output_columns.emplace_back();
        const OutputColumnInfo & array_element = output_columns.at(node.output_idx.value());
        array.name = node.name;
        array.primitive_start = array_element.primitive_start;
        array.primitive_end = primitive_columns.size();
        array.input_type = make_intrusive<DataTypeArray>(array_element.output_type);
        array.output_type = array.input_type;
        array.nested_columns = {*node.output_idx};
        array.primitive_dependencies = array_element.primitive_dependencies;
        array.rep = rep;
        array.variant_preserve_empty_typed_fields = array_element.variant_preserve_empty_typed_fields;
        node.output_idx = array_idx;
    };

    /// E.g. `Array(Tuple(missing_element Int64))`: no requested element has a leaf to take the sizes from.
    auto add_levels_only_primitive_if_no_leaves = [&]
    {
        if (sample_block && output_columns[*node.output_idx].primitive_start == primitive_columns.size())
        {
            /// The arrays made below take the dependencies of their element, so the levels-only
            /// primitive is decoded before the column is formed, e.g. in a `PREWHERE` step.
            if (auto primitive_idx = addLevelsOnlyPrimitive(leaves_start, leaves_in_arrays.size(), levels.back().rep, node.name))
                addPrimitiveDependency(output_columns[*node.output_idx], *primitive_idx);
        }
    };

    if (node.element->repetition_type == parq::FieldRepetitionType::REPEATED)
    {
        /// Array of some kind. Can be a child of List or Map, or a standalone repeated field.
        /// We dispatch all 3 cases to this one code path to minimize probability of bugs.
        chassert(levels.size() == prev_levels_size + 1);
        add_levels_only_primitive_if_no_leaves();
        make_array(levels.back().rep);
    }

    if (idx_in_output_block.has_value())
    {
        /// If the requested column is inside some arrays of tuples (requested using `arr.elem`
        /// syntax), add intermediate OutputColumnInfo-s to create those arrays.
        if (wrap_in_arrays > 0)
            add_levels_only_primitive_if_no_leaves();
        for (size_t i = 0; i < wrap_in_arrays; ++i)
            make_array(static_cast<UInt8>(levels[prev_levels_size - 1].rep - i));

        output_columns[node.output_idx.value()].idx_in_output_block = idx_in_output_block;
    }

    if (native_geo_type)
    {
        /// The type assembled from the nested columns has the same structure, but loses the custom
        /// names of the geo types (e.g. `Array(Ring)` instead of `Polygon`), which matter for the
        /// conversion to `Geometry`.
        OutputColumnInfo & output = output_columns.at(node.output_idx.value());
        chassert(output.input_type->equals(*native_geo_type));
        output.input_type = native_geo_type;
    }

    if (outer_type_hint)
    {
        OutputColumnInfo & output = output_columns.at(node.output_idx.value());
        output.output_type = outer_type_hint;
        output.needs_cast = !output.output_type->equals(*output.input_type);
    }
}

void SchemaConverter::skipSchemaSubtree(size_t depth)
{
    checkSchemaReadDepth(depth);

    if (schema_idx >= file_metadata.schema.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

    const auto & element = file_metadata.schema.at(schema_idx);
    ++schema_idx;

    if (isPrimitiveNode(element))
    {
        ++primitive_column_idx;
        return;
    }

    if (!element.__isset.num_children || element.num_children < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

    for (Int32 i = 0; i < element.num_children; ++i)
        skipSchemaSubtree(depth + 1);
}

size_t SchemaConverter::addVariantPrimitiveColumnAt(
    const parq::SchemaElement & element,
    size_t parquet_column_idx,
    size_t parquet_schema_idx,
    const VectorWithMemoryTracking<LevelInfo> & parent_levels,
    const String & name,
    bool output_nullable,
    bool preserve_unexpanded_nullable)
{
    if (!isPrimitiveNode(element) || !element.__isset.type || element.type != parq::Type::BYTE_ARRAY)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: primitive payload must be `BYTE_ARRAY`", name);

    /// If any ancestor (including the VARIANT group itself) is OPTIONAL, the leaf
    /// must also be nullable — rows where the whole VARIANT is absent need to
    /// produce NULL.  The root level starts with is_array=true, so
    /// !levels.back().is_array detects at least one OPTIONAL ancestor.
    if (!output_nullable && !parent_levels.back().is_array)
        output_nullable = true;

    size_t primitive_idx = primitive_columns.size();
    PrimitiveColumnInfo & primitive = primitive_columns.emplace_back();
    primitive.column_idx = parquet_column_idx;
    primitive.schema_idx = parquet_schema_idx;
    primitive.name = name;
    primitive.levels = parent_levels;
    primitive.output_nullable = output_nullable;
    primitive.preserve_unexpanded_nullable = preserve_unexpanded_nullable;
    primitive.decoder.physical_type = element.type;
    primitive.decoder.allow_stats = true;
    primitive.decoder.string_converter = std::make_shared<TrivialStringConverter>();
    primitive.decoded_type = make_intrusive<DataTypeString>();
    primitive.output_type = primitive.output_nullable ? makeNullable(primitive.decoded_type) : primitive.decoded_type;

    for (const auto & level : parent_levels)
        if (level.is_array)
            primitive.max_array_def = level.def;

    if (element.repetition_type != parq::FieldRepetitionType::REQUIRED)
    {
        LevelInfo level = parent_levels.back();
        ++level.def;
        level.is_array = false;
        primitive.levels.push_back(level);
    }

    if (!primitive.levels.empty())
    {
        primitive.max_array_def = 0;
        for (const auto & level : primitive.levels)
            if (level.is_array)
                primitive.max_array_def = level.def;
    }

    return primitive_idx;
}

size_t SchemaConverter::addVariantPrimitiveColumn(
    const parq::SchemaElement & element,
    const String & name,
    bool output_nullable,
    bool preserve_unexpanded_nullable)
{
    size_t primitive_idx = addVariantPrimitiveColumnAt(
        element,
        primitive_column_idx,
        schema_idx,
        levels,
        name,
        output_nullable,
        preserve_unexpanded_nullable);

    ++primitive_column_idx;
    ++schema_idx;
    return primitive_idx;
}

size_t SchemaConverter::addParsedObjectSource(size_t primitive_idx, String storage_name, DataTypePtr parsed_object_type)
{
    size_t source_idx = parsed_object_sources.size();
    auto & source = parsed_object_sources.emplace_back();
    source.primitive_idx = primitive_idx;
    source.storage_name = std::move(storage_name);
    source.parsed_object_type = std::move(parsed_object_type);
    return source_idx;
}

size_t SchemaConverter::addVariantSource(
    size_t metadata_primitive_idx,
    size_t value_primitive_idx,
    size_t typed_value_output_idx,
    bool string_output_uses_json,
    bool typed_value_requires_parent_metadata_mapping,
    bool rows_deeper_than_metadata)
{
    std::optional<size_t> state_slot_idx;
    std::optional<size_t> metadata_state_slot_idx;

    for (size_t source_idx = 0; source_idx < variant_sources.size(); ++source_idx)
    {
        const auto & source = variant_sources[source_idx];
        if (source.metadata_primitive_idx != metadata_primitive_idx)
            continue;

        if (!metadata_state_slot_idx.has_value())
            metadata_state_slot_idx = source.metadata_state_slot_idx;

        if (source.value_primitive_idx != value_primitive_idx)
            continue;

        if (!state_slot_idx.has_value())
            state_slot_idx = source.state_slot_idx;

        if (source.typed_value_output_idx == typed_value_output_idx
            && source.string_output_uses_json == string_output_uses_json
            && source.typed_value_requires_parent_metadata_mapping == typed_value_requires_parent_metadata_mapping
            && source.rows_deeper_than_metadata == rows_deeper_than_metadata)
        {
            return source_idx;
        }
    }

    if (!metadata_state_slot_idx.has_value())
    {
        metadata_state_slot_idx = variant_metadata_state_slots;
        ++variant_metadata_state_slots;
    }
    if (!state_slot_idx.has_value())
    {
        state_slot_idx = variant_source_state_slots;
        ++variant_source_state_slots;
    }

    size_t source_idx = variant_sources.size();
    auto & source = variant_sources.emplace_back();
    source.metadata_primitive_idx = metadata_primitive_idx;
    source.value_primitive_idx = value_primitive_idx;
    source.typed_value_output_idx = typed_value_output_idx;
    source.state_slot_idx = *state_slot_idx;
    source.metadata_state_slot_idx = *metadata_state_slot_idx;
    source.string_output_uses_json = string_output_uses_json;
    source.typed_value_requires_parent_metadata_mapping = typed_value_requires_parent_metadata_mapping;
    source.rows_deeper_than_metadata = rows_deeper_than_metadata;
    return source_idx;
}

void SchemaConverter::addPrimitiveDependency(OutputColumnInfo & output, size_t primitive_idx)
{
    if (primitive_idx == UINT64_MAX)
        return;

    if (std::find(output.primitive_dependencies.begin(), output.primitive_dependencies.end(), primitive_idx) == output.primitive_dependencies.end())
        output.primitive_dependencies.push_back(primitive_idx);
}

void SchemaConverter::addOutputDependencies(OutputColumnInfo & output, const OutputColumnInfo & dependency_output)
{
    for (size_t primitive_idx : dependency_output.primitive_dependencies)
        addPrimitiveDependency(output, primitive_idx);
}

size_t SchemaConverter::getOrAddVariantMetadataPrimitive(const TraversalNode & node, const String & name)
{
    if (!node.variant || !node.variant->shared_metadata_primitive || node.variant->metadata_schema_idx == UINT64_MAX || node.variant->metadata_column_idx == UINT64_MAX)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing shared `Parquet` `VARIANT` metadata dependency for column {}", node.getNameForLogging());

    if (node.variant->shared_metadata_primitive->has_value())
        return node.variant->shared_metadata_primitive->value();

    const auto & element = file_metadata.schema.at(node.variant->metadata_schema_idx);
    chassert(isPrimitiveNode(element));
    chassert(element.__isset.type && element.type == parq::Type::BYTE_ARRAY);

    size_t primitive_idx = primitive_columns.size();
    PrimitiveColumnInfo & primitive = primitive_columns.emplace_back();
    primitive.column_idx = node.variant->metadata_column_idx;
    primitive.schema_idx = node.variant->metadata_schema_idx;
    primitive.name = name;
    primitive.levels = node.variant->metadata_levels;
    primitive.output_nullable = element.repetition_type != parq::FieldRepetitionType::REQUIRED
        || !primitive.levels.back().is_array;
    primitive.decoder.physical_type = element.type;
    primitive.decoder.allow_stats = true;
    primitive.decoder.string_converter = std::make_shared<TrivialStringConverter>();
    primitive.decoded_type = make_intrusive<DataTypeString>();
    primitive.output_type = primitive.output_nullable ? makeNullable(primitive.decoded_type) : primitive.decoded_type;

    for (const auto & level : primitive.levels)
        if (level.is_array)
            primitive.max_array_def = level.def;

    if (element.repetition_type != parq::FieldRepetitionType::REQUIRED)
    {
        LevelInfo level = primitive.levels.back();
        ++level.def;
        level.is_array = false;
        primitive.levels.push_back(level);
    }

    if (!primitive.levels.empty())
    {
        primitive.max_array_def = 0;
        for (const auto & level : primitive.levels)
            if (level.is_array)
                primitive.max_array_def = level.def;
    }

    *node.variant->shared_metadata_primitive = primitive_idx;
    return primitive_idx;
}

bool SchemaConverter::processSubtreePrimitive(TraversalNode & node)
{
    if (!isPrimitiveNode(*node.element))
        return false;

    primitive_column_idx += 1;
    if (sample_block && (levels.back().rep > 0 || group_null_map_leaves_depth > 0))
        leaves_in_arrays.push_back({.schema_idx = schema_idx - 1, .column_idx = primitive_column_idx - 1, .levels = levels});
    if (!node.element->__isset.type)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet metadata is missing physical type for column {}", node.getNameForLogging());

    VectorWithMemoryTracking<std::pair<size_t, String>> requested_object_subcolumns;
    if (!node.requested && sample_block && node.element->type == parq::Type::BYTE_ARRAY && levels.back().rep == 0)
    {
        requested_object_subcolumns = collectRequestedSubcolumns(node.name);
        /// A requested name like `s.a.b` may be both a path `b` of the `JSON` string `s.a` and an
        /// element `a.b` of the tuple `s`. It is the element, as when the whole `s` is read.
        std::erase_if(requested_object_subcolumns, [&](const auto & requested_subcolumn)
        {
            String name = sample_block->getByPosition(requested_subcolumn.first).name;
            if (options.format.parquet.case_insensitive_column_matching)
                name = Poco::toLower(name);
            return schema_element_paths.contains(name);
        });
    }

    if (!node.requested && requested_object_subcolumns.empty())
        return true;

    DataTypePtr primitive_type_hint = node.type_hint;
    DataTypePtr low_cardinality_dictionary_type_hint;
    bool output_nullable = false;
    bool output_nullable_requested = false;
    bool output_nullable_if_not_json = false;
    if (primitive_type_hint)
    {
        if (primitive_type_hint->lowCardinality())
        {
            low_cardinality_dictionary_type_hint = assert_cast<const DataTypeLowCardinality &>(*primitive_type_hint).getDictionaryType();
            primitive_type_hint = low_cardinality_dictionary_type_hint;
        }
        if (primitive_type_hint->isNullable())
        {
            output_nullable = true;
            output_nullable_requested = true;
            primitive_type_hint = assert_cast<const DataTypeNullable &>(*primitive_type_hint).getNestedType();
        }
        /// `Dynamic` and `Variant` hold NULL themselves: read an optional field as Nullable, the cast to the hint keeps the NULLs.
        else if (canContainNull(*primitive_type_hint) && !levels.back().is_array)
            output_nullable = true;
    }
    /// Force map key to be non-nullable because clickhouse Map doesn't support nullable map key.
    /// A `typed_value` leaf of a `VARIANT` keeps its null map whatever `schema_inference_make_columns_nullable` is:
    /// it is the presence of the shredded value, which distinguishes a missing value from a present default.
    else if ((!options.schema_inference_force_not_nullable || (node.variant && node.variant->inside_typed_value))
        && node.schema_context != SchemaContext::MapKey)
    {
        if (levels.back().is_array == false)
        {
            /// This schema element is OPTIONAL or inside an OPTIONAL tuple.
            output_nullable = true;
        }
        else if (options.schema_inference_force_nullable)
        {
            if (options.format.schema_inference_make_json_columns_nullable)
                output_nullable = true;
            else
                /// Historically, the setting schema_inference_make_columns_nullable wasn't applied
                /// to JSON columns (presumably because Nullable(Object) used to not be allowed).
                /// Keep this behavior for compatibility.
                output_nullable_if_not_json = true;
        }
    }

    auto geo_it = geo_columns.find(node.getParquetName());
    auto geo_metadata = geo_it == geo_columns.end() ? std::nullopt : std::optional(geo_it->second);

    /// Iceberg stores only `time` as Parquet TIME, so a column of a file without field ids needs no lookup.
    bool time_as_stored_integer = false;
    if (column_mapper && primitive_type_hint && WhichDataType(primitive_type_hint).isInt64())
    {
        const std::optional<Int64> field_id = getFieldId(*node.element);
        time_as_stored_integer = field_id ? column_mapper->isIcebergTimeFieldId(*field_id) : column_mapper->hasIcebergTimeFieldIds();
    }

    DataTypePtr inferred_type;
    DataTypePtr decoded_type;
    PageDecoderInfo decoder;
    try
    {
        processPrimitiveColumn(
            *node.element, primitive_type_hint, time_as_stored_integer, decoder, decoded_type, inferred_type, geo_metadata,
            primitive_column_idx - 1);
    }
    catch (Exception & e)
    {
        if (!sample_block && options.format.parquet.skip_columns_with_unsupported_types_in_schema_inference &&
            (e.code() == ErrorCodes::INCORRECT_DATA || e.code() == ErrorCodes::NOT_IMPLEMENTED))
        {
            if (node.variant && node.variant->inside_typed_value)
            {
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot skip unsupported `typed_value` branch while reading `Parquet` `VARIANT` column {}: skipping it would lose shredded data",
                    node.getNameForLogging());
            }
            return true;
        }
        else
        {
            e.addMessage("column '" + node.getNameForLogging() + "'");
            throw;
        }
    }

    /// Geo types based on arrays, like Polygon, can't be inside Nullable.
    /// Geometry (Variant) is also not Nullable-compatible.
    /// Point (Tuple) can be inside Nullable, but it is inferred as non-nullable. If `Nullable(Point)`
    /// is requested explicitly, keep the null map, otherwise NULLs would silently become (0, 0).
    bool output_holds_null = false;
    if (typeid_cast<const DataTypeArray *>(inferred_type.get())
        || (typeid_cast<const DataTypeTuple *>(inferred_type.get()) && !output_nullable_requested)
        || typeid_cast<const DataTypeVariant *>(inferred_type.get()))
    {
        output_nullable = false;
        output_nullable_if_not_json = false;
        /// Inside a requested tuple, a REQUIRED leaf has no NULL of its own: its null rows are NULLs of an enclosing group.
        output_holds_null = (node.is_requested_column || node.element->repetition_type == parq::FieldRepetitionType::OPTIONAL)
            && canContainNull(node.type_hint ? *node.type_hint : *inferred_type);
    }

    const bool primitive_output_nullable = output_nullable || (output_nullable_if_not_json && !typeid_cast<const DataTypeObject *>(inferred_type.get()));
    const DataTypePtr primitive_decoded_type = decoded_type ? decoded_type : inferred_type;
    DataTypePtr primitive_column_type = primitive_decoded_type;
    DataTypePtr primitive_output_type = primitive_decoded_type;
    DataTypePtr low_cardinality_dictionary_type;
    /// An integer column read as `Bool` is decoded as `UInt8` (which `equals` `Bool`) and keeps its
    /// stored values (e.g. 2); only the cast into `LowCardinality(Bool)` normalizes them to 0 and 1.
    /// Inserting the decoded values directly into the `LowCardinality` dictionary would skip that
    /// cast, so it is done only for `BOOLEAN` columns.
    const bool decoded_bool_needs_normalization = low_cardinality_dictionary_type_hint
        && isBool(removeNullable(low_cardinality_dictionary_type_hint)) && node.element->type != parq::Type::BOOLEAN;
    if (low_cardinality_dictionary_type_hint && low_cardinality_dictionary_type_hint->equals(*primitive_decoded_type)
        && !decoded_bool_needs_normalization)
    {
        low_cardinality_dictionary_type = primitive_decoded_type;
        if (primitive_output_nullable)
            low_cardinality_dictionary_type = make_intrusive<DataTypeNullable>(low_cardinality_dictionary_type);

        primitive_column_type = make_intrusive<DataTypeLowCardinality>(low_cardinality_dictionary_type);
        primitive_output_type = primitive_column_type;
    }
    else if (primitive_output_nullable)
    {
        primitive_output_type = make_intrusive<DataTypeNullable>(primitive_output_type);
    }

    auto add_primitive = [&](const String & output_name) -> size_t
    {
        size_t primitive_idx = primitive_columns.size();
        PrimitiveColumnInfo & primitive = primitive_columns.emplace_back();
        primitive.column_idx = primitive_column_idx - 1;
        primitive.schema_idx = schema_idx - 1;
        primitive.name = output_name;
        primitive.levels = levels;
        primitive.output_nullable = primitive_output_nullable;
        primitive.output_holds_null = output_holds_null;
        primitive.is_requested_column = node.is_requested_column;
        /// Leaf of a physically-nullable struct read as Nullable(Tuple(...)): its def-level null map is
        /// the group null map. Keep that null map (don't throw on the group-null rows) and fill defaults
        /// there; the group null map wraps the ColumnTuple in Reader::formOutputColumn.
        primitive.group_nullable = nullable_tuple_group_depth > 0;
        primitive.decoder = decoder;
        primitive.decoded_type = primitive_column_type;
        primitive.output_type = primitive_output_type;
        primitive.low_cardinality_dictionary_type = low_cardinality_dictionary_type;
        for (const auto & level : levels)
            if (level.is_array)
                primitive.max_array_def = level.def;
        return primitive_idx;
    };

    if (!requested_object_subcolumns.empty())
    {
        auto get_parsed_object_type = [&]() -> DataTypePtr
        {
            /// An explicit object-like type hint from the query wins over the type recorded by the
            /// writer, so that reading `j.a` agrees with reading the whole `j`: the full-column
            /// path also parses the payload into the requested type. Otherwise a file written from
            /// a `Dynamic` column and read back as `JSON(...)` would extract its subcolumns from a
            /// `Dynamic`, which has no such subcolumns.
            if (node.type_hint)
            {
                if (auto type_from_hint = makeExplicitParsedObjectTypeFromTypeHint(node.type_hint, primitive_output_nullable))
                    return type_from_hint;
            }

            if (auto it = clickhouse_variant_type_hints.find(node.name); it != clickhouse_variant_type_hints.end())
                return makeExplicitParsedObjectTypeFromMetadataHint(it->second, primitive_output_nullable);

            /// Compatibility fallback for projected subcolumn reads from opaque `BYTE_ARRAY`.
            /// When the query only requests `j.a`, the parent `j JSON(...)` type hint is not
            /// available on this path, but historically the reader still treated the payload as
            /// parsed `JSON`.
            DataTypePtr type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
            if (primitive_output_nullable)
                type = make_intrusive<DataTypeNullable>(std::move(type));
            return type;
        };

        DataTypePtr parsed_object_type = get_parsed_object_type();
        if (!parsed_object_type)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot read subcolumns of `Parquet` column {} because explicit object-like metadata or type hint is incompatible. "
                "Expected `{}` metadata or an explicit `Dynamic`/`JSON` type hint.",
                node.getNameForLogging(),
                CLICKHOUSE_VARIANT_TYPE_HINTS_METADATA_KEY);
        }

        size_t parsed_object_primitive_idx = add_primitive(node.name);
        size_t parsed_object_source_idx = addParsedObjectSource(parsed_object_primitive_idx, node.name, parsed_object_type);

        for (const auto & [idx_in_output_block, subcolumn_name] : requested_object_subcolumns)
        {
            const auto & requested_column = sample_block->getByPosition(idx_in_output_block);

            OutputColumnInfo & output = output_columns.emplace_back();
            output.idx_in_output_block = idx_in_output_block;
            output.name = requested_column.name;
            output.primitive_start = parsed_object_primitive_idx;
            output.primitive_end = parsed_object_primitive_idx + 1;
            output.input_type = requested_column.type;
            output.output_type = requested_column.type;
            output.source_kind = OutputColumnInfo::SourceKind::ParsedObject;
            output.source_idx = parsed_object_source_idx;
            output.source_subcolumn_name = subcolumn_name;
            addPrimitiveDependency(output, parsed_object_primitive_idx);
        }

        return true;
    }

    size_t primitive_idx = add_primitive(node.name);

    node.output_idx = output_columns.size();
    OutputColumnInfo & output = output_columns.emplace_back();
    output.name = node.name;
    output.primitive_start = primitive_idx;
    output.primitive_end = primitive_idx + 1;
    output.is_primitive = true;
    output.input_type = primitive_output_type;
    output.output_type = node.type_hint
        ? node.type_hint
        : (primitive_output_nullable ? make_intrusive<DataTypeNullable>(inferred_type) : inferred_type);
    output.needs_cast = !output.output_type->equals(*output.input_type);
    addPrimitiveDependency(output, primitive_idx);

    return true;
}

bool SchemaConverter::processSubtreeVariant(TraversalNode & node, size_t depth)
{
    if (isPrimitiveNode(*node.element))
        return false;

    /// Only recognize VARIANT columns with an explicit logical type annotation.
    /// Without it, a struct with children named "metadata"/"value" would be
    /// incorrectly hijacked from the normal tuple path.
    if (!node.element->logicalType.__isset.VARIANT)
        return false;

    /// A requested `Tuple` of the children of the group reads the group as is, e.g.
    /// `Tuple(metadata String, value String)` for the encoded `metadata` and `value` blobs.
    if (node.type_hint)
    {
        if (const auto * tuple_hint = typeid_cast<const DataTypeTuple *>(removeNullable(node.type_hint).get());
            tuple_hint && tuple_hint->hasExplicitNames()
            && std::ranges::all_of(tuple_hint->getElementNames(), [](const String & element_name)
                { return element_name == "metadata" || element_name == "value" || element_name == "typed_value"; }))
        {
            return false;
        }
    }

    /// Descendant requests remain valid below repeated `VARIANT` nodes. `processSubtree` has
    /// already normalized `node.name` to the element path while unwrapping the array type hint.
    const VectorWithMemoryTracking<std::pair<size_t, String>> requested_variant_subcolumns = collectRequestedSubcolumns(node.name);

    if (!node.element->__isset.num_children || node.element->num_children < 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: expected at least `metadata` and `value` children", node.getNameForLogging());

    const auto & variant_logical_type = node.element->logicalType.VARIANT;
    if ((node.requested || !requested_variant_subcolumns.empty())
        && variant_logical_type.__isset.specification_version && variant_logical_type.specification_version != 1)
    {
        /// Like for unsupported primitive types, schema inference can skip the column. When reading,
        /// a requested column must not silently come out empty.
        if (!sample_block && options.format.parquet.skip_columns_with_unsupported_types_in_schema_inference)
        {
            for (Int32 i = 0; i < node.element->num_children; ++i)
                skipSchemaSubtree(depth + 1);
            return true;
        }
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Parquet column {} is a variant with specification version {}, but only version 1 is supported",
            node.getNameForLogging(),
            Int16(variant_logical_type.specification_version));
    }

    bool has_metadata = false;
    bool has_value = false;
    size_t metadata_primitive_idx = UINT64_MAX;
    size_t value_primitive_idx = UINT64_MAX;
    size_t value_column_idx = UINT64_MAX;
    size_t value_schema_idx = UINT64_MAX;
    VectorWithMemoryTracking<LevelInfo> value_levels;
    bool value_output_nullable = false;
    size_t typed_value_output_idx = UINT64_MAX;
    size_t primitive_start = primitive_columns.size();
    size_t output_start = output_columns.size();

    /// The shredding spec requires the children to be accessed by name, so `typed_value` may precede
    /// `metadata`. Nested wrappers inside `typed_value` need the location of `metadata` to merge their
    /// residual `value`, so locate it before descending into any child.
    {
        size_t child_schema_idx = schema_idx;
        size_t child_column_idx = primitive_column_idx;
        for (Int32 i = 0; i < node.element->num_children; ++i)
        {
            if (child_schema_idx >= file_metadata.schema.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

            const auto & child = file_metadata.schema.at(child_schema_idx);
            const size_t next_child_schema_idx = schemaIdxAfterSubtree(child_schema_idx, depth + 1);

            if (child.name == "metadata")
            {
                if (has_metadata)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: duplicate `metadata` child", node.getNameForLogging());
                if (!isPrimitiveNode(child) || !child.__isset.type || child.type != parq::Type::BYTE_ARRAY
                    || child.repetition_type == parq::FieldRepetitionType::REPEATED || child.__isset.logicalType || child.__isset.converted_type)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: `metadata` must be an unannotated `BYTE_ARRAY` leaf", node.getNameForLogging());

                if (!node.variant)
                    node.variant.emplace();
                /// This `VARIANT` has its own dictionary: do not share the primitive slot of an enclosing one.
                node.variant->shared_metadata_primitive = std::make_shared<std::optional<size_t>>();
                node.variant->metadata_column_idx = child_column_idx;
                node.variant->metadata_schema_idx = child_schema_idx;
                node.variant->metadata_levels = levels;
                has_metadata = true;
            }

            for (size_t idx = child_schema_idx; idx < next_child_schema_idx; ++idx)
                if (isPrimitiveNode(file_metadata.schema.at(idx)))
                    ++child_column_idx;
            child_schema_idx = next_child_schema_idx;
        }
    }

    for (Int32 i = 0; i < node.element->num_children; ++i)
    {
        if (schema_idx >= file_metadata.schema.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

        const auto & child = file_metadata.schema.at(schema_idx);

        if (child.name == "metadata")
        {
            /// Already validated and located above.
            chassert(node.variant && node.variant->metadata_schema_idx == schema_idx);
            if (node.requested && node.variant->shared_metadata_primitive->has_value())
            {
                /// A nested wrapper inside a preceding `typed_value` has already added the primitive.
                metadata_primitive_idx = node.variant->shared_metadata_primitive->value();
                skipSchemaSubtree(depth + 1);
            }
            else if (node.requested)
            {
                metadata_primitive_idx = addVariantPrimitiveColumn(child, node.name + ".metadata", /*output_nullable=*/ false);
                *node.variant->shared_metadata_primitive = metadata_primitive_idx;
            }
            else
                skipSchemaSubtree(depth + 1);
        }
        else if (child.name == "value")
        {
            if (has_value)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: duplicate `value` child", node.getNameForLogging());
            if (!isPrimitiveNode(child) || !child.__isset.type || child.type != parq::Type::BYTE_ARRAY
                || child.repetition_type == parq::FieldRepetitionType::REPEATED || child.__isset.logicalType || child.__isset.converted_type)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: `value` must be an unannotated `BYTE_ARRAY` leaf", node.getNameForLogging());

            value_column_idx = primitive_column_idx;
            value_schema_idx = schema_idx;
            value_levels = levels;
            value_output_nullable = child.repetition_type != parq::FieldRepetitionType::REQUIRED;
            if (node.requested)
                value_primitive_idx = addVariantPrimitiveColumn(child, node.name + ".value", value_output_nullable);
            else
                skipSchemaSubtree(depth + 1);
            has_value = true;
        }
        else if (child.name == "typed_value")
        {
            if (node.requested || !requested_variant_subcolumns.empty())
            {
                /// Not lent: the name of `node` is used after the recursion and by the other children.
                auto typed_node = node.prepareToRecurse(SchemaContext::None, nullptr, /* lend_path= */ false);
                if (!typed_node.variant)
                    typed_node.variant.emplace();
                if (!typed_node.variant->inside_typed_value)
                    typed_node.variant->typed_value_root_name_size = node.name.size();
                typed_node.variant->inside_typed_value = true;
                typed_node.variant->suppress_name_component = !node.requested && !requested_variant_subcolumns.empty();
                if (node.variant)
                {
                    typed_node.variant->metadata_column_idx = node.variant->metadata_column_idx;
                    typed_node.variant->metadata_schema_idx = node.variant->metadata_schema_idx;
                    typed_node.variant->metadata_levels = node.variant->metadata_levels;
                    typed_node.variant->shared_metadata_primitive = node.variant->shared_metadata_primitive;
                }
                processSubtree(typed_node, depth + 1);
                if (typed_node.output_idx.has_value())
                    typed_value_output_idx = *typed_node.output_idx;
            }
            else
            {
                skipSchemaSubtree(depth + 1);
            }
        }
        else
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: unexpected child `{}`", node.getNameForLogging(), child.name);
        }
    }

    if (!has_metadata || !has_value)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT` column {}: missing `metadata` or `value` child", node.getNameForLogging());

    VectorWithMemoryTracking<std::pair<size_t, String>> residual_variant_subcolumns;
    for (const auto & [idx_in_output_block, subcolumn_name] : requested_variant_subcolumns)
    {
        bool covered_by_typed_value = false;
        if (!node.requested)
        {
            for (size_t output_idx = output_start; output_idx < output_columns.size(); ++output_idx)
            {
                if (output_columns[output_idx].idx_in_output_block == idx_in_output_block)
                {
                    covered_by_typed_value = true;
                    break;
                }
            }
        }

        if (!covered_by_typed_value)
            residual_variant_subcolumns.emplace_back(idx_in_output_block, subcolumn_name);
    }

    const bool need_variant_subcolumn_outputs = !residual_variant_subcolumns.empty();

    if (!node.requested && !need_variant_subcolumn_outputs)
        return true;

    if (need_variant_subcolumn_outputs)
    {
        if (metadata_primitive_idx == UINT64_MAX)
            metadata_primitive_idx = getOrAddVariantMetadataPrimitive(node, node.name + ".metadata");

        if (value_primitive_idx == UINT64_MAX)
        {
            if (value_schema_idx == UINT64_MAX || value_column_idx == UINT64_MAX)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing shared `Parquet` `VARIANT` value dependency for column {}", node.getNameForLogging());

            value_primitive_idx = addVariantPrimitiveColumnAt(
                file_metadata.schema.at(value_schema_idx),
                value_column_idx,
                value_schema_idx,
                value_levels,
                node.name + ".value",
                value_output_nullable);
        }
    }

    if (node.requested)
    {
        /// Without a type hint, a variant is read as `Dynamic`, not `JSON`, because a top-level
        /// variant value is not necessarily an object. `Dynamic` can represent `NULL` by itself.
        DataTypePtr output_type = node.type_hint ? node.type_hint : make_intrusive<DataTypeDynamic>();
        if (!isVariantLikeType(output_type.get()))
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of column {} doesn't match parquet schema: parquet type is `VARIANT`, requested type is {}", node.getNameForLogging(), output_type->getName());

        node.output_idx = output_columns.size();
        OutputColumnInfo & output = output_columns.emplace_back();
        output.name = node.name;
        output.primitive_start = primitive_start;
        output.primitive_end = primitive_columns.size();
        output.input_type = output_type;
        output.output_type = output_type;
        output.source_kind = OutputColumnInfo::SourceKind::Variant;
        output.source_idx = addVariantSource(
            metadata_primitive_idx,
            value_primitive_idx,
            typed_value_output_idx,
            /*string_output_uses_json=*/ true,
            /*typed_value_requires_parent_metadata_mapping=*/ false,
            /*rows_deeper_than_metadata=*/ false);
        addPrimitiveDependency(output, metadata_primitive_idx);
        addPrimitiveDependency(output, value_primitive_idx);
        if (typed_value_output_idx != UINT64_MAX)
            addOutputDependencies(output, output_columns.at(typed_value_output_idx));
        if (typed_value_output_idx != UINT64_MAX)
            output.variant_preserve_empty_typed_fields = output_columns.at(typed_value_output_idx).variant_preserve_empty_typed_fields;
    }

    if (need_variant_subcolumn_outputs)
    {
        size_t source_idx = addVariantSource(
            metadata_primitive_idx,
            value_primitive_idx,
            typed_value_output_idx,
            /*string_output_uses_json=*/ false,
            /*typed_value_requires_parent_metadata_mapping=*/ false,
            /*rows_deeper_than_metadata=*/ false);
        for (const auto & [idx_in_output_block, subcolumn_name] : residual_variant_subcolumns)
        {
            const auto & requested_column = sample_block->getByPosition(idx_in_output_block);

            OutputColumnInfo & output = output_columns.emplace_back();
            output.idx_in_output_block = idx_in_output_block;
            output.name = requested_column.name;
            output.primitive_start = primitive_start;
            output.primitive_end = primitive_columns.size();
            output.input_type = requested_column.type;
            output.output_type = requested_column.type;
            output.source_kind = OutputColumnInfo::SourceKind::Variant;
            output.source_idx = source_idx;
            output.source_subcolumn_name = subcolumn_name;
            addPrimitiveDependency(output, metadata_primitive_idx);
            addPrimitiveDependency(output, value_primitive_idx);
            if (typed_value_output_idx != UINT64_MAX)
            {
                addOutputDependencies(output, output_columns.at(typed_value_output_idx));
                output.variant_preserve_empty_typed_fields = output_columns.at(typed_value_output_idx).variant_preserve_empty_typed_fields;
            }
        }
    }

    return true;
}

bool SchemaConverter::processSubtreeVariantTypedWrapper(TraversalNode & node, size_t depth)
{
    if (isPrimitiveNode(*node.element) || !node.variant || !node.variant->inside_typed_value)
        return false;

    if (!node.element->__isset.num_children || node.element->num_children < 1 || node.element->num_children > 2)
        return false;

    /// The name of the column is matched case-insensitively, but the keys of the shredded object below it are not:
    /// otherwise the residual of `v.a` would answer `v.A.b`, which is not a path of the whole value.
    const size_t case_insensitive_prefix_size
        = matchesCaseInsensitively(*node.element) ? node.variant->typed_value_root_name_size : 0;

    bool has_value_child = false;
    bool has_typed_value_child = false;
    const parq::SchemaElement * value_child = nullptr;
    size_t child_idx = schema_idx;
    for (Int32 i = 0; i < node.element->num_children; ++i)
    {
        if (child_idx >= file_metadata.schema.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

        const auto & child = file_metadata.schema.at(child_idx);
        if (child.name == "value")
        {
            if (has_value_child)
                return false;
            has_value_child = true;
            value_child = &child;
        }
        else if (child.name == "typed_value")
        {
            if (has_typed_value_child)
                return false;
            has_typed_value_child = true;
        }
        else
        {
            return false;
        }

        child_idx = schemaIdxAfterSubtree(child_idx, depth + 1);
    }

    const bool metadata_is_known
        = (node.variant->shared_metadata_primitive && node.variant->shared_metadata_primitive->has_value())
        || node.variant->metadata_schema_idx != UINT64_MAX;

    if (!has_typed_value_child)
    {
        /// The object shredding rules permit omitting the `typed_value` of a field: such a residual-only
        /// wrapper is decoded with the dictionary of the enclosing `VARIANT`, when it or a path inside it is
        /// requested. A group inside `typed_value` whose only child is a `BYTE_ARRAY` leaf named `value` cannot
        /// be a shredded object, because the fields of a shredded object are groups.
        if ((!node.requested && !hasRequestedDescendantColumn(node.name, case_insensitive_prefix_size)) || !metadata_is_known
            || !value_child || !isPrimitiveNode(*value_child) || !value_child->__isset.type || value_child->type != parq::Type::BYTE_ARRAY
            || value_child->repetition_type == parq::FieldRepetitionType::REPEATED)
        {
            return false;
        }
    }

    /// Wrapper-shaped `typed_value` groups are part of the standard shredded
    /// `VARIANT` encoding, so files written by other implementations may not
    /// carry ClickHouse-specific footer metadata. Use
    /// `ClickHouse.variant_wrapper_paths` only as an optional narrowing hint
    /// when it is present.
    if (has_clickhouse_variant_wrapper_paths_metadata
        && !clickhouse_variant_wrapper_paths.contains(node.schema_path))
    {
        return false;
    }

    /// Without the footer metadata, `{value, typed_value}` child names alone don't prove this
    /// group is a wrapper: they are also legal object keys, so a foreign file can have an
    /// ordinary payload group with exactly these names. A wrapper's `value` child is always the
    /// standard residual — a non-repeated `BYTE_ARRAY` primitive. Any other shape (a group, or a
    /// typed primitive like `INT32`) is decidable: it must be object payload, so decline the
    /// wrapper interpretation and let the group be read as an object. When the shape *is*
    /// residual-like the ambiguity is undecidable and we keep the spec-first wrapper reading.
    if (!has_clickhouse_variant_wrapper_paths_metadata && value_child
        && (!isPrimitiveNode(*value_child) || !value_child->__isset.type || value_child->type != parq::Type::BYTE_ARRAY
            || value_child->repetition_type == parq::FieldRepetitionType::REPEATED))
    {
        return false;
    }

    const bool has_requested_descendants = !node.requested && hasRequestedDescendantColumn(node.name, case_insensitive_prefix_size);
    const IDataType * unwrapped_type_hint = unwrapVariantTypeHint(node.type_hint).get();
    const bool direct_exact_request
        = node.requested
        && node.type_hint
        && !typeid_cast<const DataTypeObject *>(unwrapped_type_hint)
        && !typeid_cast<const DataTypeDynamic *>(unwrapped_type_hint);
    const bool dynamic_or_json_request
        = node.requested
        && node.type_hint
        && (typeid_cast<const DataTypeObject *>(unwrapped_type_hint)
            || typeid_cast<const DataTypeDynamic *>(unwrapped_type_hint));
    const bool implicit_dynamic_request
        = node.requested
        && !node.type_hint;
    const bool can_read_wrapper_directly = !has_value_child;
    const bool can_use_exact_typed_value_output
        = direct_exact_request
        && node.type_hint
        && !isComplexVariantExactOutputType(node.type_hint);
    /// A scalar type hint does not imply that every row is stored in `typed_value`: rows of other types
    /// stay in the residual `value`, so both children are merged before the conversion to the requested type.
    const bool need_wrapper_variant_merge
        = (direct_exact_request || dynamic_or_json_request || implicit_dynamic_request)
        && !can_read_wrapper_directly
        && metadata_is_known;

    if (!has_requested_descendants && !direct_exact_request && !dynamic_or_json_request && !implicit_dynamic_request && !can_read_wrapper_directly)
        return false;

    /// This wrapper has no `metadata` child of its own: it reuses the enclosing `VARIANT`'s
    /// dictionary. When it also sits at a deeper repetition level, its rows are elements of a
    /// repeated group and need a parent-row mapping onto that dictionary.
    const bool rows_deeper_than_metadata
        = node.variant && !node.variant->metadata_levels.empty() && levels.back().rep > node.variant->metadata_levels.back().rep;

    /// Requested descendants of a wrapper that is not requested itself are produced by its `typed_value` subtree.
    /// A descendant that the subtree does not produce can still be stored in the residual `value` of this wrapper:
    /// e.g. `a.b` when the scalar majority of `a` is shredded and `{"b":3}` stays in the residual of `a`, or when `b`
    /// is not a shredded field of `a`. Such a descendant is read from the merged `value` and `typed_value` of this
    /// wrapper, like the enclosing `VARIANT` reads the descendants that its `typed_value` does not cover.
    VectorWithMemoryTracking<std::pair<size_t, String>> requested_wrapper_subcolumns;
    if (has_requested_descendants && has_value_child && metadata_is_known && !rows_deeper_than_metadata)
        requested_wrapper_subcolumns = collectRequestedSubcolumns(node.name, case_insensitive_prefix_size);

    size_t primitive_start = primitive_columns.size();
    size_t output_start = output_columns.size();
    size_t value_primitive_idx = UINT64_MAX;
    size_t typed_value_output_idx = UINT64_MAX;
    size_t value_column_idx = UINT64_MAX;
    size_t value_schema_idx = UINT64_MAX;
    VectorWithMemoryTracking<LevelInfo> value_levels;
    bool value_output_nullable = false;

    for (Int32 i = 0; i < node.element->num_children; ++i)
    {
        if (schema_idx >= file_metadata.schema.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parquet schema tree");

        const auto & child = file_metadata.schema.at(schema_idx);
        if (child.name == "typed_value")
        {
            /// A merge with the residual `value` needs to see which rows have no `typed_value`, but a
            /// non-`Nullable` scalar type hint would turn them into the default of the type. Read
            /// `typed_value` in its own type then: the merged value is converted to the requested type.
            DataTypePtr typed_value_type_hint = node.type_hint;
            if (need_wrapper_variant_merge && can_use_exact_typed_value_output)
                typed_value_type_hint = nullptr;
            /// Not lent: the name of `node` is used after the recursion and by the other children.
            auto typed_node = node.prepareToRecurse(SchemaContext::None, typed_value_type_hint, /* lend_path= */ false);
            if (!typed_node.variant)
                typed_node.variant.emplace();
            typed_node.variant->suppress_name_component = true;
            typed_node.variant->skip_requested_lookup = direct_exact_request || need_wrapper_variant_merge;
            processSubtree(typed_node, depth + 1);
            typed_value_output_idx = typed_node.output_idx.value_or(UINT64_MAX);
            if (!need_wrapper_variant_merge)
            {
                if ((can_read_wrapper_directly || can_use_exact_typed_value_output) && typed_node.output_idx.has_value())
                    output_columns.at(*typed_node.output_idx).variant_preserve_empty_typed_fields = true;
                node.output_idx = typed_node.output_idx;
            }
        }
        else if (child.name == "value")
        {
            value_column_idx = primitive_column_idx;
            value_schema_idx = schema_idx;
            value_levels = levels;
            value_output_nullable = child.repetition_type != parq::FieldRepetitionType::REQUIRED;
            if (need_wrapper_variant_merge)
            {
                bool preserve_unexpanded_nullable = node.type_hint && node.type_hint->lowCardinality();
                value_primitive_idx = addVariantPrimitiveColumn(child, node.name + ".value", value_output_nullable, preserve_unexpanded_nullable);
            }
            else
            {
                skipSchemaSubtree(depth + 1);
            }
        }
        else
        {
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Malformed nested `Parquet` `VARIANT` field {}: unexpected child `{}`",
                node.getNameForLogging(),
                child.name);
        }
    }

    if (need_wrapper_variant_merge && (value_primitive_idx != UINT64_MAX || typed_value_output_idx != UINT64_MAX))
    {
        size_t metadata_primitive_idx = UINT64_MAX;
        if (node.variant->shared_metadata_primitive && node.variant->shared_metadata_primitive->has_value())
            metadata_primitive_idx = node.variant->shared_metadata_primitive->value();
        else
            metadata_primitive_idx = getOrAddVariantMetadataPrimitive(node, node.name + ".__variant_metadata");

        const bool typed_value_requires_parent_metadata_mapping = typed_value_output_idx != UINT64_MAX && rows_deeper_than_metadata;

        node.output_idx = output_columns.size();
        OutputColumnInfo & output = output_columns.emplace_back();
        DataTypePtr output_type = node.type_hint ? node.type_hint : make_intrusive<DataTypeDynamic>();
        output.name = node.name;
        output.primitive_start = primitive_start;
        output.primitive_end = primitive_columns.size();
        output.input_type = output_type;
        output.output_type = output_type;
        output.source_kind = OutputColumnInfo::SourceKind::Variant;
        output.source_idx = addVariantSource(
            metadata_primitive_idx,
            value_primitive_idx,
            typed_value_output_idx,
            /*string_output_uses_json=*/ false,
            typed_value_requires_parent_metadata_mapping,
            rows_deeper_than_metadata);
        addPrimitiveDependency(output, metadata_primitive_idx);
        addPrimitiveDependency(output, value_primitive_idx);
        if (typed_value_output_idx != UINT64_MAX)
        {
            addOutputDependencies(output, output_columns.at(typed_value_output_idx));
            output.variant_preserve_empty_typed_fields = true;
        }
    }

    VectorWithMemoryTracking<std::pair<size_t, String>> residual_wrapper_subcolumns;
    for (const auto & [idx_in_output_block, subcolumn_name] : requested_wrapper_subcolumns)
    {
        bool covered_by_typed_value = false;
        for (size_t output_idx = output_start; output_idx < output_columns.size(); ++output_idx)
        {
            if (output_columns[output_idx].idx_in_output_block == idx_in_output_block)
            {
                covered_by_typed_value = true;
                break;
            }
        }

        if (!covered_by_typed_value)
            residual_wrapper_subcolumns.emplace_back(idx_in_output_block, subcolumn_name);
    }

    if (!residual_wrapper_subcolumns.empty())
    {
        size_t metadata_primitive_idx = getOrAddVariantMetadataPrimitive(node, node.name + ".__variant_metadata");

        if (value_primitive_idx == UINT64_MAX)
        {
            if (value_schema_idx == UINT64_MAX || value_column_idx == UINT64_MAX)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing `Parquet` `VARIANT` residual dependency for column {}", node.getNameForLogging());

            value_primitive_idx = addVariantPrimitiveColumnAt(
                file_metadata.schema.at(value_schema_idx),
                value_column_idx,
                value_schema_idx,
                value_levels,
                node.name + ".value",
                value_output_nullable);
        }

        size_t source_idx = addVariantSource(
            metadata_primitive_idx,
            value_primitive_idx,
            typed_value_output_idx,
            /*string_output_uses_json=*/ false,
            /*typed_value_requires_parent_metadata_mapping=*/ false,
            /*rows_deeper_than_metadata=*/ false);
        for (const auto & [idx_in_output_block, subcolumn_name] : residual_wrapper_subcolumns)
        {
            const auto & requested_column = sample_block->getByPosition(idx_in_output_block);

            OutputColumnInfo & output = output_columns.emplace_back();
            output.idx_in_output_block = idx_in_output_block;
            output.name = requested_column.name;
            output.primitive_start = primitive_start;
            output.primitive_end = primitive_columns.size();
            output.input_type = requested_column.type;
            output.output_type = requested_column.type;
            output.source_kind = OutputColumnInfo::SourceKind::Variant;
            output.source_idx = source_idx;
            output.source_subcolumn_name = subcolumn_name;
            addPrimitiveDependency(output, metadata_primitive_idx);
            addPrimitiveDependency(output, value_primitive_idx);
            if (typed_value_output_idx != UINT64_MAX)
            {
                addOutputDependencies(output, output_columns.at(typed_value_output_idx));
                output.variant_preserve_empty_typed_fields = output_columns.at(typed_value_output_idx).variant_preserve_empty_typed_fields;
            }
        }
    }

    return true;
}

bool SchemaConverter::processSubtreeMap(TraversalNode & node, size_t depth)
{
    /// Map, aka Array(Tuple(2)).
    ///   required group `name` (MAP or MAP_KEY_VALUE):
    ///     repeated group "key_value" (maybe MAP_KEY_VALUE):
    ///       reqiured <recurse> "key"
    ///       <recurse> "value"

    if (node.element->converted_type != parq::ConvertedType::MAP && node.element->converted_type != parq::ConvertedType::MAP_KEY_VALUE && !node.element->logicalType.__isset.MAP)
        return false;
    /// If an element is declared as MAP, but doesn't have the expected structure of children
    /// and grandchildren, we fall back to interpreting it as array of tuples, as if there were
    /// no MAP annotation on it. Also fall back if a positional Tuple or one naming the repeated group was requested
    /// (presumably `Tuple(Array(Tuple(key, value))` - a literal interpretation of the schema tree)
    /// (not to be confused with the case when `Array(Tuple(key, value))` was requested).
    if (node.schema_context != SchemaContext::None && node.schema_context != SchemaContext::ListElement
        && node.schema_context != SchemaContext::MapKey)
        return false;
    if (node.element->num_children != 1)
        return false;
    const parq::SchemaElement & child = file_metadata.schema.at(schema_idx);
    if (child.repetition_type != parq::FieldRepetitionType::REPEATED || child.num_children != 2)
        return false;
    if (const auto * tuple_type_hint = typeid_cast<const DataTypeTuple *>(node.type_hint.get()))
    {
        /// Names are matched as in processSubtreeTuple; any other Tuple is rejected below.
        bool literal = !tuple_type_hint->hasExplicitNames() || tuple_type_hint->getElements().empty();
        if (!literal)
        {
            bool not_in_schema = false;
            std::string_view child_name = useColumnMapperIfNeeded(child, node.getColumnMapperPath(), not_in_schema);
            literal = !not_in_schema
                && tuple_type_hint->tryGetPositionByName(child_name, options.format.parquet.case_insensitive_column_matching).has_value();
        }
        if (literal)
            return false;
    }

    DataTypePtr array_type_hint;
    bool no_map = false; // return plain Array(Tuple) instead of Map
    if (node.type_hint)
    {
        if (const DataTypeMap * map_type = typeid_cast<const DataTypeMap *>(node.type_hint.get()))
        {
            array_type_hint = map_type->getNestedType();
        }
        else if (typeid_cast<const DataTypeArray *>(node.type_hint.get()))
        {
            /// Support explicitly requesting Array(Tuple) type for map columns. Useful e.g. if the map
            /// key type is something that's not allowed as Map key in clickhouse.
            array_type_hint = node.type_hint;
            no_map = true;
        }
        else if (typeid_cast<const DataTypeObject *>(node.type_hint.get()))
        {
            // (We'll produce Map, then do castColumn to JSON.)
        }
        else
        {
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of column {} doesn't match parquet schema: parquet type is Map, requested type is {}", node.getNameForLogging(), node.type_hint->getName());
        }
    }
    /// (MapTupleAsPlainTuple is needed to skip a level in the column name: it changes
    /// `my_map.key_value.key` to `my_map.key`.
    TraversalNode subnode = node.prepareToRecurse(no_map ? SchemaContext::MapTupleAsPlainTuple : SchemaContext::MapTuple, array_type_hint, canLendPath(node));
    if (!no_map)
        subnode.map_element_to_skip = node.map_element_to_skip;
    const size_t schema_idx_before_map = schema_idx;
    const size_t primitive_column_idx_before_map = primitive_column_idx;
    const size_t primitive_columns_before_map = primitive_columns.size();
    const size_t parsed_object_sources_before_map = parsed_object_sources.size();
    const size_t variant_sources_before_map = variant_sources.size();
    const size_t variant_source_state_slots_before_map = variant_source_state_slots;
    const size_t variant_metadata_state_slots_before_map = variant_metadata_state_slots;
    const size_t output_columns_before_map = output_columns.size();
    const size_t leaves_in_arrays_before_map = leaves_in_arrays.size();
    const size_t tuples_in_arrays_before_map = tuples_in_arrays.size();
    const size_t absent_list_elements_before_map = absent_list_elements.size();
    processSubtree(subnode, depth + 1);
    node.takeBackPath(subnode);

    /// The offsets of a map come from a leaf of the side that is read. If that side has no leaf in the file, read the whole map.
    if (!no_map && node.map_element_to_skip.has_value() && subnode.output_idx.has_value()
        && output_columns.at(*subnode.output_idx).primitive_start == output_columns.at(*subnode.output_idx).primitive_end)
    {
        schema_idx = schema_idx_before_map;
        primitive_column_idx = primitive_column_idx_before_map;
        primitive_columns.resize(primitive_columns_before_map);
        parsed_object_sources.resize(parsed_object_sources_before_map);
        variant_sources.resize(variant_sources_before_map);
        variant_source_state_slots = variant_source_state_slots_before_map;
        variant_metadata_state_slots = variant_metadata_state_slots_before_map;
        output_columns.resize(output_columns_before_map);
        leaves_in_arrays.resize(leaves_in_arrays_before_map);
        tuples_in_arrays.resize(tuples_in_arrays_before_map);
        absent_list_elements.resize(absent_list_elements_before_map);
        subnode = node.prepareToRecurse(SchemaContext::MapTuple, array_type_hint, canLendPath(node));
        processSubtree(subnode, depth + 1);
        node.takeBackPath(subnode);
    }

    if (!node.requested || !subnode.output_idx.has_value())
        return true;
    size_t array_idx = subnode.output_idx.value();

    if (no_map)
    {
        node.output_idx = array_idx;
    }
    else
    {
        /// Add an OutputColumnInfo to wrap the Array in a Map.
        /// (Why not just use `needs_cast` to cast Array to Map? Because we may need two cast steps:
        //   Array -> Map -> JSON, if node.type_hint is DataTypeObject.)

        node.output_idx = output_columns.size();
        OutputColumnInfo & output = output_columns.emplace_back();
        const OutputColumnInfo & array = output_columns.at(array_idx);

        output.name = node.name;
        output.primitive_start = array.primitive_start;
        output.primitive_end = array.primitive_end;
        output.input_type = make_intrusive<DataTypeMap>(array.output_type);
        output.output_type = output.input_type;
        output.nested_columns = {array_idx};
        output.primitive_dependencies = array.primitive_dependencies;
        output.rep = array.rep;
        output.variant_preserve_empty_typed_fields = array.variant_preserve_empty_typed_fields;
    }

    return true;
}

bool SchemaConverter::processSubtreeArrayOuter(TraversalNode & node, size_t depth)
{
    /// Array:
    ///   required/optional group `name` (List):
    ///     repeated group "list":
    ///       <recurse> "element"
    ///
    /// I.e. it's a double-wrapped burrito. To unwrap it into one Array, we have to coordinate
    /// across two levels of recursion: processSubtreeArrayOuter for the outer wrapper,
    /// processSubtreeArrayInner for the inner wrapper.
    ///
    /// But hudi writes arrays differently, without the inner group:
    ///   required/optional group `name` (List):
    ///     repeated <recurse> "array"

    if (node.element->converted_type != parq::ConvertedType::LIST && !node.element->logicalType.__isset.LIST)
        return false;
    if (node.schema_context != SchemaContext::None && node.schema_context != SchemaContext::ListElement
        && node.schema_context != SchemaContext::MapKey)
        return false;
    /// A LIST map key requested as `Tuple` or `JSON` is read as the tuple of its children.
    if (node.schema_context == SchemaContext::MapKey
        && (typeid_cast<const DataTypeTuple *>(node.type_hint.get()) || typeid_cast<const DataTypeObject *>(node.type_hint.get())))
        return false;
    if (node.element->num_children != 1)
        return false;
    const parq::SchemaElement & child = file_metadata.schema.at(schema_idx);
    if (child.repetition_type != parq::FieldRepetitionType::REPEATED)
        return false;

    bool has_inner_group = listHasMiddleLevel(*node.element, child);

    /// The element of an Iceberg list is a field with its own id, like a field of a struct, so the field that the file has in
    /// its place is not the element, whatever is requested of the list.
    if (const auto absent_element = getAbsentField(node, "element", has_inner_group ? file_metadata.schema.at(schema_idx + 1) : child))
    {
        processSubtreeOfAbsentListElement(node, *absent_element, has_inner_group, depth);
        return true;
    }

    TraversalNode subnode = node.prepareToRecurse(has_inner_group ? SchemaContext::ListTuple : SchemaContext::ListElement, node.type_hint, canLendPath(node));
    if (!has_inner_group)
        setListElementColumnMapperPath(subnode);
    processSubtree(subnode, depth + 1);
    node.takeBackPath(subnode);

    if (!node.requested || !subnode.output_idx.has_value())
        return true;

    node.output_idx = subnode.output_idx;

    return true;
}

void SchemaConverter::processSubtreeOfAbsentListElement(TraversalNode & node, const AbsentField & absent_element, bool has_inner_group, size_t depth)
{
    DataTypePtr element_type;
    if (node.requested)
    {
        absent_element.throwIfRequired();
        if (!node.type_hint)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot read list {} without its type: Iceberg field `{}` (field id {}) is missing from the Parquet file",
                node.getNameForLogging(), absent_element.field, absent_element.field_id);
        const auto * array_type = typeid_cast<const DataTypeArray *>(node.type_hint.get());
        if (!array_type)
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Requested type of column {} doesn't match parquet schema: parquet type is Array, requested type is {}",
                node.getNameForLogging(), node.type_hint->getName());
        if (!options.format.parquet.allow_missing_columns)
            throw Exception(
                ErrorCodes::THERE_IS_NO_COLUMN, "Requested element of list {} was not found in parquet schema", node.getNameForLogging());
        element_type = array_type->getNestedType();
    }

    /// The field in the place of the element is not read, but the sizes of the lists are in its leaves.
    const size_t leaves_start = leaves_in_arrays.size();
    TraversalNode skipped = node.prepareToRecurse(has_inner_group ? SchemaContext::ListTuple : SchemaContext::ListElement, nullptr, false);
    skipped.requested = false;
    skipped.not_in_datalake_schema = true;
    skipped.inside_absent_field = true;
    processSubtree(skipped, depth + 1);
    const size_t leaves_end = leaves_in_arrays.size();

    /// With the level of the repeated field of the list, which processSubtree had for it.
    VectorWithMemoryTracking<LevelInfo> list_levels = levels;
    list_levels.push_back(LevelInfo {.def = UInt8(levels.back().def + 1), .rep = UInt8(levels.back().rep + 1), .is_array = true});
    const UInt8 rep = list_levels.back().rep;

    if (!node.requested)
    {
        /// A column inside the elements can still be requested, see addMissingColumnOfAbsentListElement.
        if (sample_block)
            absent_list_elements.push_back(
                {.name = node.name, .element = absent_element, .leaves_start = leaves_start, .leaves_end = leaves_end,
                 .levels = std::move(list_levels)});
        return;
    }

    /// The lists have only NULL elements.
    const size_t element_idx = output_columns.size();
    OutputColumnInfo & missing_output = output_columns.emplace_back();
    missing_output.name = node.name;
    missing_output.primitive_start = primitive_columns.size();
    missing_output.primitive_end = primitive_columns.size();
    missing_output.input_type = element_type;
    missing_output.output_type = element_type;
    missing_output.is_missing_column = true;

    /// The array below takes its sizes from the levels-only primitive, so it must be decoded
    /// before the column is formed, e.g. in a `PREWHERE` step.
    if (auto levels_only_primitive = addLevelsOnlyPrimitive(leaves_start, leaves_end, rep, node.name))
        addPrimitiveDependency(output_columns[element_idx], *levels_only_primitive);

    node.output_idx = output_columns.size();
    OutputColumnInfo & array = output_columns.emplace_back();
    array.name = node.name;
    array.primitive_start = output_columns[element_idx].primitive_start;
    array.primitive_end = primitive_columns.size();
    array.input_type = node.type_hint;
    array.output_type = array.input_type;
    array.nested_columns = {element_idx};
    array.primitive_dependencies = output_columns[element_idx].primitive_dependencies;
    array.rep = rep;
}

bool SchemaConverter::processSubtreeArrayInner(TraversalNode & node, size_t depth)
{
    if (node.schema_context != SchemaContext::ListTuple)
        return false;

    /// Array (middle schema element).
    chassert(node.element->repetition_type == parq::FieldRepetitionType::REPEATED &&
             node.element->num_children == 1); // caller checked this
    /// (type_hint is already unwrapped to be element type, because of REPEATED)
    TraversalNode subnode = node.prepareToRecurse(SchemaContext::ListElement, node.type_hint, canLendPath(node));
    chassert(!column_mapper || !subnode.lent_path);
    setListElementColumnMapperPath(subnode);

    processSubtree(subnode, depth + 1);
    node.takeBackPath(subnode);

    if (!node.requested || !subnode.output_idx.has_value())
        return true;

    node.output_idx = subnode.output_idx;

    return true;
}

/// Whether the subtree rooted at `schema[root_idx]` (a group) contains only REQUIRED, non-repeated
/// elements below the root. If so, none of its descendants add a definition level, so every leaf's
/// definition-level null map is exactly the root group's null map. This lets us reconstruct the
/// group null map from any leaf and read a physically nullable struct (OPTIONAL group) as
/// Nullable(Tuple(...)) losslessly. Returns false for any OPTIONAL/REPEATED descendant.
static bool tupleSubtreeIsAllRequired(const std::vector<parq::SchemaElement> & schema, size_t root_idx) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- reads thrift `parq::FileMetaData::schema`
{
    /// schema is a flattened pre-order tree; num_children counts direct children, laid out
    /// contiguously in pre-order. Walk the root's subtree with an explicit stack of
    /// remaining-children counters for the groups we descended into.
    VectorWithMemoryTracking<size_t> stack;
    stack.push_back(size_t(schema.at(root_idx).num_children));
    size_t idx = root_idx + 1;
    while (!stack.empty())
    {
        if (stack.back() == 0)
        {
            stack.pop_back();
            continue;
        }
        stack.back() -= 1;
        const parq::SchemaElement & elem = schema.at(idx);
        if (elem.repetition_type != parq::FieldRepetitionType::REQUIRED)
            return false;
        idx += 1;
        if (elem.__isset.num_children && elem.num_children > 0)
            stack.push_back(size_t(elem.num_children));
    }
    return true;
}

/// The index after the subtree of `schema[idx]`, or `std::nullopt` if the subtree does not fit in `schema`.
static std::optional<size_t> subtreeEnd(const std::vector<parq::SchemaElement> & schema, size_t idx) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `parq::FileMetaData::schema` is a thrift-generated std::vector
{
    size_t remaining = 1;
    while (remaining > 0)
    {
        if (idx >= schema.size() || remaining > schema.size())
            return std::nullopt;
        const parq::SchemaElement & element = schema[idx];
        remaining -= 1;
        if (!isPrimitiveNode(element))
        {
            if (element.num_children < 0 || size_t(element.num_children) > schema.size())
                return std::nullopt;
            remaining += size_t(element.num_children);
        }
        idx += 1;
    }
    return idx;
}

void checkSchemaTree(const parq::FileMetaData & file_metadata)
{
    /// A file without a schema is rejected later, by `SchemaConverter::checkHasColumns`.
    /// Elements after the tree are ignored, as in Arrow.
    if (!file_metadata.schema.empty() && !subtreeEnd(file_metadata.schema, 0).has_value())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Parquet schema tree: the numbers of children do not match the {} schema elements in the file", file_metadata.schema.size());
}

/// The index of the first element of the schema with this path: of a primitive column if `leaf`, of any element otherwise.
static std::optional<size_t> findSchemaElementImpl(const parq::FileMetaData & file_metadata, std::string_view path, bool leaf)
{
    const auto & schema = file_metadata.schema;
    if (schema.size() < 2 || schema[0].num_children <= 0)
        return std::nullopt;
    /// Only the groups whose path is a prefix of `path` are entered, so the stack is not deeper
    /// than `path` has components, and each element is visited or skipped once.
    struct Group
    {
        size_t remaining_children;
        /// The length of the prefix of `path` that the path of the group and the '.' after it match.
        size_t matched;
    };
    VectorWithMemoryTracking<Group> stack{{size_t(schema[0].num_children), 0}};
    size_t idx = 1;
    while (!stack.empty())
    {
        Group & group = stack.back();
        if (group.remaining_children == 0)
        {
            stack.pop_back();
            continue;
        }
        group.remaining_children -= 1;
        const parq::SchemaElement & element = schema.at(idx);
        const std::string_view rest = path.substr(group.matched);
        if (rest.starts_with(element.name))
        {
            const bool is_primitive = isPrimitiveNode(element);
            if (rest.size() == element.name.size() && (is_primitive || !leaf))
                return idx;
            if (!is_primitive && rest.size() > element.name.size() && rest[element.name.size()] == '.')
            {
                const size_t matched = group.matched + element.name.size() + 1;
                stack.push_back({size_t(element.num_children), matched});
                idx += 1;
                continue;
            }
        }
        idx = subtreeEnd(schema, idx).value();
    }
    return std::nullopt;
}

bool schemaHasLeaf(const parq::FileMetaData & file_metadata, std::string_view path)
{
    return findSchemaElementImpl(file_metadata, path, /*leaf=*/ true).has_value();
}

std::optional<size_t> findSchemaElement(const parq::FileMetaData & file_metadata, std::string_view path)
{
    return findSchemaElementImpl(file_metadata, path, /*leaf=*/ false);
}

bool SchemaConverter::processSubtreeDynamic(TraversalNode & node, size_t depth)
{
    if (node.element->num_children != 2 && node.element->num_children != 3)
        return false;
    const size_t num_children = size_t(node.element->num_children);

    /// Groups annotated with the `VARIANT` logical type are read by `processSubtreeVariant`, which
    /// runs before this function. This one only reads variants recognized by structure.
    if (node.element->logicalType.__isset.VARIANT)
        return false;

    enum ChildRole : size_t { Metadata = 0, Value = 1, TypedValue = 2, NumRoles = 3 };

    std::array<std::optional<size_t>, NumRoles> schema_idx_of_role;
    VectorWithMemoryTracking<size_t> role_of_child(num_children);
    size_t child_schema_idx = schema_idx;
    for (size_t i = 0; i < num_children; ++i)
    {
        const parq::SchemaElement & child = file_metadata.schema[child_schema_idx];
        size_t role = 0;
        if (child.name == "metadata")
            role = Metadata;
        else if (child.name == "value")
            role = Value;
        else if (child.name == "typed_value")
            role = TypedValue;
        else
            return false;

        if (schema_idx_of_role[role].has_value())
            return false;
        schema_idx_of_role[role] = child_schema_idx;
        role_of_child[i] = role;

        child_schema_idx = subtreeEnd(file_metadata.schema, child_schema_idx).value();
    }

    if (!schema_idx_of_role[Metadata].has_value())
        return false;
    if (!schema_idx_of_role[Value].has_value() && !schema_idx_of_role[TypedValue].has_value())
        return false;

    /// `metadata` and `value` hold variant-encoded blobs: unannotated BYTE_ARRAY, not an array.
    auto is_variant_blob_leaf = [&](size_t idx)
    {
        const parq::SchemaElement & element = file_metadata.schema[idx];
        const bool is_blob = isPrimitiveNode(element)
            && element.type == parq::Type::BYTE_ARRAY
            && element.repetition_type != parq::FieldRepetitionType::REPEATED
            && !element.__isset.logicalType
            && !element.__isset.converted_type;
        return is_blob;
    };

    if (!is_variant_blob_leaf(*schema_idx_of_role[Metadata]))
        return false;
    if (schema_idx_of_role[Value].has_value() && !is_variant_blob_leaf(*schema_idx_of_role[Value]))
        return false;

    const DataTypePtr type_hint = node.type_hint ? removeNullable(node.type_hint) : nullptr;
    const bool read_as_json = type_hint && isObject(type_hint);
    const bool read_as_variant = type_hint && isVariant(type_hint) && !type_hint->getCustomName();
    if (type_hint && !read_as_json && !read_as_variant && !isDynamic(type_hint))
        return false;

    /// Spark 4.0 writes variant columns without the `VARIANT` logical type, so they can only be
    /// recognized by structure. Before this was supported, such groups were read as `Tuple`, hence
    /// the setting. An explicit `Dynamic`/`JSON`/`Variant` request is not ambiguous and bypasses it.
    if (!node.type_hint && !options.format.parquet.detect_variant_by_structure)
        return false;

    std::optional<String> unsupported;
    if (schema_idx_of_role[TypedValue].has_value())
        unsupported = "a shredded variant (it has a `typed_value` field), which is not supported yet";

    /// Typed paths of a `JSON` column, such as `v.a` of `v JSON(a Int64)`, are requested from the
    /// format directly, without the parent column (see `filterTupleColumnsToRead`).
    VectorWithMemoryTracking<std::pair<size_t, String>> requested_subcolumns;
    if (!node.requested)
        requested_subcolumns = collectRequestedSubcolumns(node.name);
    const bool read_column = node.requested || !requested_subcolumns.empty();

    size_t primitive_start = primitive_columns.size();
    size_t output_start = output_columns.size();

    /// Recurse even when the column is unsupported or not requested, to advance the traversal
    /// past the group's children.
    std::array<std::optional<size_t>, NumRoles> output_idx_of_role;
    for (size_t i = 0; i < num_children; ++i)
    {
        TraversalNode subnode = node.prepareToRecurse(SchemaContext::None, nullptr, canLendPath(node));
        subnode.requested = read_column && !unsupported.has_value();
        processSubtree(subnode, depth + 1);
        node.takeBackPath(subnode);
        output_idx_of_role[role_of_child[i]] = subnode.output_idx;
    }

    if (!read_column)
        return true;

    if (unsupported.has_value())
    {
        /// Like for unsupported primitive types, schema inference can skip the column. When reading,
        /// a requested column must not silently come out empty.
        if (!sample_block && options.format.parquet.skip_columns_with_unsupported_types_in_schema_inference)
            return true;
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Parquet column {} is {}", node.getNameForLogging(), *unsupported);
    }

    if (!output_idx_of_role[Metadata].has_value() || !output_idx_of_role[Value].has_value())
    {
        primitive_columns.resize(primitive_start);
        output_columns.resize(output_start);
        return true;
    }

    /// Only subcolumns are requested, so the type of the parent column is not known here. Read it
    /// as `JSON` (only `JSON` subcolumns are requested directly) and extract the subcolumns from it.
    DataTypePtr type;
    if (node.requested)
        type = read_as_json || read_as_variant ? node.type_hint : make_intrusive<DataTypeDynamic>();
    else
        type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);

    size_t whole_column_output_idx = output_columns.size();
    OutputColumnInfo & output = output_columns.emplace_back();
    output.name = node.name;
    output.primitive_start = primitive_start;
    output.primitive_end = primitive_columns.size();
    output.input_type = type;
    output.output_type = type;
    output.nested_columns = {output_idx_of_role[Metadata].value(), output_idx_of_role[Value].value()};
    for (size_t primitive_idx = primitive_start; primitive_idx < primitive_columns.size(); ++primitive_idx)
        addPrimitiveDependency(output, primitive_idx);

    if (node.requested)
    {
        node.output_idx = whole_column_output_idx;
        return true;
    }

    for (const auto & [idx_in_output_block, subcolumn_name] : requested_subcolumns)
    {
        const auto & requested_column = sample_block->getByPosition(idx_in_output_block);

        OutputColumnInfo & subcolumn_output = output_columns.emplace_back();
        subcolumn_output.idx_in_output_block = idx_in_output_block;
        subcolumn_output.name = requested_column.name;
        subcolumn_output.primitive_start = primitive_start;
        subcolumn_output.primitive_end = primitive_columns.size();
        subcolumn_output.input_type = requested_column.type;
        subcolumn_output.output_type = requested_column.type;
        subcolumn_output.source_kind = OutputColumnInfo::SourceKind::OutputSubcolumn;
        subcolumn_output.source_idx = whole_column_output_idx;
        subcolumn_output.source_subcolumn_name = subcolumn_name;
        addOutputDependencies(subcolumn_output, output_columns.at(whole_column_output_idx));
    }
    return true;
}

void SchemaConverter::processSubtreeTuple(TraversalNode & node, size_t depth)
{
    /// Tuple (possibly a Map key_value tuple):
    ///   (required|optional) group `name`:
    ///     <recurse> `name1`
    ///     <recurse> `name2`
    ///     ...

    /// Not a Map's key_value tuple: `map.keys` and `map.values` are the names of the subcolumns of a Map.
    /// Only a name at least 2 shorter than a requested name can be its path prefix in `addMissingElementOfTupleInArray`.
    const bool is_tuple_in_array = sample_block && !node.requested && !node.not_in_datalake_schema && levels.back().rep > 0
        && node.schema_context != SchemaContext::MapTuple && node.name.size() + 1 < max_requested_name_size;
    const size_t tuple_schema_idx = schema_idx - 1;
    const size_t leaves_start = leaves_in_arrays.size();

    /// The requested type may wrap the tuple in Nullable (e.g. `Nullable(Tuple(...))` is a legal
    /// type). Unwrap it, match elements against the inner Tuple, and restore the wrapper below.
    ///
    /// Two eligible cases, both requiring no optional/nullable STRUCT-group ancestor. Only Nullable
    /// levels nested below the innermost array count: a Nullable level at or before it is the
    /// optional wrapper of a LIST/MAP, whose nulls are normalized to empty collections by
    /// processRepDefLevelsForArray and never reach the inner tuple null-map.
    ///  1. REQUIRED or REPEATED group: always defined, so the outer Nullable is always-non-null.
    ///     Restored via outer_type_hint (needs_cast) as an all-non-null wrapper.
    ///  2. OPTIONAL group with an all-REQUIRED, non-array subtree: physically nullable struct. No
    ///     descendant adds a definition level, so every leaf's def-level null map equals the group
    ///     null map. We mark the leaves and the output so the assembled ColumnTuple is wrapped in
    ///     ColumnNullable using that reconstructed null map (see OutputColumnInfo::nullable_group).
    /// Otherwise keep the hint wrapped and let the check below reject it with TYPE_MISMATCH rather
    /// than lose nulls. For an OPTIONAL group, processSubtree has already pushed this group's own
    /// (non-array) level as levels.back(); exclude it when scanning for an ancestor.
    size_t innermost_array_idx = 0;
    for (size_t i = 0; i < levels.size(); ++i)
        if (levels[i].is_array)
            innermost_array_idx = i;
    const bool group_is_optional = node.element->repetition_type == parq::FieldRepetitionType::OPTIONAL;
    const size_t ancestor_end = levels.size() - (group_is_optional ? 1 : 0);
    bool has_optional_ancestor = false;
    for (size_t i = innermost_array_idx + 1; i < ancestor_end; ++i)
        has_optional_ancestor |= !levels[i].is_array;
    bool nullable_group = false;
    if (node.type_hint && node.type_hint->isNullable() && !has_optional_ancestor)
    {
        if (!group_is_optional)
            node.type_hint = assert_cast<const DataTypeNullable &>(*node.type_hint).getNestedType();
        else if (group_is_optional && tupleSubtreeIsAllRequired(file_metadata.schema, schema_idx - 1))
        {
            node.type_hint = assert_cast<const DataTypeNullable &>(*node.type_hint).getNestedType();
            nullable_group = true;
        }
    }
    /// Case 2 in schema inference mode (sample_block is null only there), where only the type is
    /// named: the read gets that type as its hint and re-derives nullable_group above. Excluded: a
    /// Map key_value tuple (DataTypeMap requires Tuple(keys, values)) and a Map key (never Nullable).
    const bool infer_nullable_group =
        !sample_block
        && !node.type_hint
        && node.requested
        && group_is_optional
        && !has_optional_ancestor
        && node.schema_context != SchemaContext::MapTuple
        && node.schema_context != SchemaContext::MapKey
        && options.format.schema_inference_allow_nullable_tuple_type
        && !options.schema_inference_force_not_nullable
        && tupleSubtreeIsAllRequired(file_metadata.schema, schema_idx - 1);

    /// Mark leaves recursed below as belonging to a physically-nullable group (case 2 above).
    nullable_tuple_group_depth += nullable_group ? 1 : 0;
    SCOPE_EXIT({ nullable_tuple_group_depth -= nullable_group ? 1 : 0; });

    /// In an all-REQUIRED subtree each leaf's definition levels are the null map of its root group, a parent's NULL included.
    /// A Tuple read with input_format_null_as_default = 0 needs it where it can be NULL, unless an enclosing group reads it.
    const bool group_null_map_from_leaf = sample_block && node.requested
        && (nullable_group
            || (!options.format.null_as_default && group_null_map_leaves_depth == 0 && levels.size() > 1 && !levels.back().is_array
                && tupleSubtreeIsAllRequired(file_metadata.schema, tuple_schema_idx)));
    group_null_map_leaves_depth += group_null_map_from_leaf ? 1 : 0;
    SCOPE_EXIT({ group_null_map_leaves_depth -= group_null_map_from_leaf ? 1 : 0; });

    const DataTypeTuple * tuple_type_hint = typeid_cast<const DataTypeTuple *>(node.type_hint.get());
    if (node.type_hint && !tuple_type_hint && !typeid_cast<const DataTypeObject *>(node.type_hint.get()))
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of column {} doesn't match parquet schema: parquet type is Tuple, requested type is {}", node.getNameForLogging(), node.type_hint->getName());

    /// 3 modes:
    ///  * If type_hint has element names, we match elements from parquet to elements from type
    ///    hint tuple by name. If some elements are not in type hint, we skip them.
    ///    If elements are in different order, we reorder them to match type_hint.
    ///  * If type_hint has no names, we match elements sequentially and preserve order.
    ///  * If there's no type_hint, we preserve order, produce tuple with names.
    ///    Only in this mode, we allow skipping unsupported elements if
    ///    skip_columns_with_unsupported_types_in_schema_inference is true.
    ///    In other modes, we skip the whole tuple if any element is unsupported.

    bool lookup_by_name = false;
    bool infer_tuple_structure = false;
    VectorWithMemoryTracking<size_t> elements;

    /// `num_children` comes directly from untrusted input file, need to sanity-check before using
    /// it to size `elements`.
    if (node.element->num_children < 0 || size_t(node.element->num_children) > file_metadata.schema.size() - schema_idx)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet schema element {} declares {} children, but only {} schema elements remain in the file", node.getNameForLogging(), node.element->num_children, file_metadata.schema.size() - schema_idx);

    if (tuple_type_hint)
    {
        /// A map's key and value are identified by position (Parquet spec) if no requested name is a field name.
        bool map_entry_by_position = node.schema_context == SchemaContext::MapTupleAsPlainTuple;
        for (size_t i = 0, child_idx = schema_idx; map_entry_by_position && i < size_t(node.element->num_children); ++i)
        {
            bool not_in_schema = false;
            const std::string_view child_name = useColumnMapperIfNeeded(file_metadata.schema.at(child_idx), node.name, not_in_schema);
            map_entry_by_position = not_in_schema
                || !tuple_type_hint->tryGetPositionByName(child_name, options.format.parquet.case_insensitive_column_matching).has_value();
            child_idx = subtreeEnd(file_metadata.schema, child_idx).value();
        }
        if (tuple_type_hint->hasExplicitNames() && !tuple_type_hint->getElements().empty() &&
            node.schema_context != SchemaContext::MapTuple && !map_entry_by_position)
        {
            /// Allow reading a subset of tuple elements, matched by name, possibly reordered.
            lookup_by_name = true;
            elements.resize(tuple_type_hint->getElements().size(), UINT64_MAX);
        }
        else
        {
            if (tuple_type_hint->getElements().size() != size_t(node.element->num_children))
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Requested type of column {} doesn't match parquet schema: parquet type is Tuple with {} elements, requested type is Tuple with {} elements", node.getNameForLogging(), node.element->num_children, tuple_type_hint->getElements().size());
            elements.resize(size_t(node.element->num_children), UINT64_MAX);
        }
    }
    else if (node.requested)
    {
        infer_tuple_structure = true;
        elements.reserve(size_t(node.element->num_children));
    }

    /// The requested element each element of the file is read as, paired as `CAST` pairs tuple elements.
    VectorWithMemoryTracking<std::optional<size_t>> element_of_child;
    if (lookup_by_name)
    {
        struct Children
        {
            Strings names;
            VectorWithMemoryTracking<size_t> positions;
        };
        /// Each name once; the names that matchesCaseInsensitively excludes are paired first, only with the elements spelled the same.
        Children exact_children;
        Children other_children;
        UnorderedSetWithMemoryTracking<std::string_view> seen_names;
        UnorderedSetWithMemoryTracking<std::string_view> duplicate_names;
        for (size_t i = 0, child_idx = schema_idx; i < size_t(node.element->num_children); ++i)
        {
            const parq::SchemaElement & child = file_metadata.schema.at(child_idx);
            bool not_in_schema = false;
            const std::string_view child_name = useColumnMapperIfNeeded(child, node.getColumnMapperPath(), not_in_schema);
            /// A struct that is not in the data lake schema is read only as the key or the value of a requested map, which
            /// are taken by position. None of its fields is a field of the requested type, as in processSubtree.
            if (!not_in_schema && !node.not_in_datalake_schema)
            {
                if (seen_names.insert(child_name).second)
                {
                    /// The fields of a shredded `VARIANT` object inside `typed_value` are object keys, which are case-sensitive.
                    const bool case_insensitive = matchesCaseInsensitively(child) && !(node.variant && node.variant->inside_typed_value);
                    Children & children = case_insensitive ? other_children : exact_children;
                    children.names.emplace_back(child_name);
                    children.positions.push_back(i);
                }
                else
                    duplicate_names.insert(child_name);
            }
            child_idx = subtreeEnd(file_metadata.schema, child_idx).value();
        }
        element_of_child.resize(size_t(node.element->num_children));
        auto pair_child = [&](const Children & children, size_t child, size_t element)
        {
            if (duplicate_names.contains(children.names[child]))
                throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Parquet tuple {} has multiple elements with name `{}`", node.getNameForLogging(), children.names[child]);
            element_of_child[children.positions[child]] = element;
        };
        const Strings & element_names = tuple_type_hint->getElementNames();
        const auto exact_positions = DataTypeTuple::matchElementsByName(exact_children.names, element_names, false);
        Strings other_element_names;
        VectorWithMemoryTracking<size_t> other_elements;
        for (size_t i = 0; i < element_names.size(); ++i)
        {
            if (exact_positions[i])
                pair_child(exact_children, *exact_positions[i], i);
            else
            {
                other_element_names.push_back(element_names[i]);
                other_elements.push_back(i);
            }
        }
        const auto other_positions = DataTypeTuple::matchElementsByName(other_children.names, other_element_names, true);
        for (size_t i = 0; i < other_positions.size(); ++i)
            if (other_positions[i])
                pair_child(other_children, *other_positions[i], other_elements[i]);
    }

    Strings names;
    DataTypes types;
    if (infer_tuple_structure)
    {
        names.reserve(size_t(node.element->num_children));
        types.reserve(size_t(node.element->num_children));
    }

    size_t primitive_start = primitive_columns.size();
    size_t output_start = output_columns.size();
    /// The remaining elements of a skipped tuple are still traversed, to advance past its subtree.
    bool skip_tuple = false;
    VectorWithMemoryTracking<String> element_names_in_file;
    std::optional<UnorderedSetWithMemoryTracking<Int64>> element_field_ids{std::in_place};
    for (size_t i = 0; i < size_t(node.element->num_children); ++i)
    {
        const parq::SchemaElement & element = file_metadata.schema.at(schema_idx);
        addFieldIdOfLevel(element, element_field_ids);

        bool not_in_schema = false;
        const String & element_name = element_names_in_file.emplace_back(
            useColumnMapperIfNeeded(element, node.getColumnMapperPath(), not_in_schema));
        std::optional<size_t> idx_in_output_tuple = tuple_type_hint ? std::make_optional(i) : std::nullopt;
        if (lookup_by_name)
            idx_in_output_tuple = element_of_child[i];

        /// The key and the value of an Iceberg map are fields with their own ids, like the fields of a struct, so they are not
        /// taken by position if the file has other fields in their places. The value is then missing, as an element of a tuple is.
        std::optional<AbsentField> absent_field;
        if (node.schema_context == SchemaContext::MapTuple || node.schema_context == SchemaContext::MapTupleAsPlainTuple)
            absent_field = getAbsentField(node, i == 0 ? "key" : "value", element);
        if (absent_field && node.requested)
        {
            absent_field->throwIfRequired();
            if (!tuple_type_hint)
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot read map {} without its type: Iceberg field `{}` (field id {}) is missing from the Parquet file",
                    node.getNameForLogging(), absent_field->field, absent_field->field_id);
            idx_in_output_tuple.reset();
        }

        const bool skip_map_element = node.schema_context == SchemaContext::MapTuple && node.map_element_to_skip == i;
        const bool element_requested = node.requested && !skip_tuple && (infer_tuple_structure || idx_in_output_tuple.has_value()) && !skip_map_element;

        DataTypePtr element_type_hint;
        if (tuple_type_hint && idx_in_output_tuple.has_value() && element_requested)
            element_type_hint = tuple_type_hint->getElement(idx_in_output_tuple.value());

        TraversalNode subnode = node.prepareToRecurse(SchemaContext::None, element_type_hint, canLendPath(node));
        subnode.requested = element_requested;
        subnode.inside_skipped_map_element |= skip_map_element;
        /// Nothing of the table is in the field that the file has in the place of the key or the value, even if the map is not requested.
        if (absent_field)
        {
            subnode.not_in_datalake_schema = true;
            subnode.inside_absent_field = true;
        }
        if (node.schema_context == SchemaContext::MapTuple && idx_in_output_tuple == 0)
            subnode.schema_context = SchemaContext::MapKey;

        processSubtree(subnode, depth + 1);
        node.takeBackPath(subnode);
        auto element_idx = subnode.output_idx;

        if (element_requested)
        {
            if (!element_idx.has_value())
            {
                if (tuple_type_hint || node.schema_context == SchemaContext::MapTuple)
                {
                    /// If one of the elements is skipped, skip the whole tuple.
                    /// Remove previous elements.
                    primitive_columns.resize(primitive_start);
                    output_columns.resize(output_start);
                    skip_tuple = true;
                    continue;
                }
                else
                {
                    continue;
                }
            }

            const auto & type = output_columns.at(element_idx.value()).output_type;
            if (tuple_type_hint)
            {
                if (idx_in_output_tuple.value() >= elements.size())
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Internal error while assembling tuple {}: child `{}` mapped to position {}, but tuple has only {} positions",
                        node.getNameForLogging(),
                        element_name,
                        idx_in_output_tuple.value(),
                        elements.size());
                }

                elements.at(idx_in_output_tuple.value()) = element_idx.value();
                chassert(type->equals(*element_type_hint));
            }
            else
            {
                elements.push_back(element_idx.value());
                names.push_back(element_name);
                types.push_back(type);
            }
        }
    }

    if (skip_tuple)
        return;

    if (node.schema_context == SchemaContext::MapTuple && !elements.empty() && elements[0] != UINT64_MAX)
    {
        auto & key_output = output_columns.at(elements[0]);
        auto normalized_key_type = removeNullableOrLowCardinalityNullable(key_output.output_type);
        if (!normalized_key_type->equals(*key_output.output_type))
        {
            key_output.output_type = normalized_key_type;
            key_output.needs_cast = !key_output.output_type->equals(*key_output.input_type);

            if (infer_tuple_structure)
                types[0] = key_output.output_type;
        }
    }

    /// Only for a struct that is the field of the mapper with its id: one with another id can have the same name,
    /// and so can one under a field that is not in the data lake schema.
    if (column_mapper && column_mapper->hasIcebergInitialDefaults() && !node.not_in_datalake_schema)
    {
        const std::optional<Int64> struct_field_id = getFieldId(*node.element);
        if (struct_field_id && column_mapper->getFieldIdToClickHouseName().contains(*struct_field_id))
            struct_field_ids[node.getColumnMapperPath()] = std::move(element_field_ids);
    }

    if (!node.requested)
    {
        if (is_tuple_in_array)
            tuples_in_arrays.push_back(
                {.name = node.name, .column_mapper_path = node.getColumnMapperPath(), .schema_idx = tuple_schema_idx,
                 .leaves_start = leaves_start, .leaves_end = leaves_in_arrays.size(), .levels = levels});
        return;
    }

    /// Map tuple in parquet has elements: {"key" , "value" },
    /// but DataTypeMap requires:          {"keys", "values"}.
    if (node.schema_context == SchemaContext::MapTuple)
        names = {"keys", "values"};

    DataTypePtr output_type;
    if (tuple_type_hint)
    {
        chassert(elements.size() == tuple_type_hint->getElements().size());
        for (size_t i = 0; i < elements.size(); ++i)
        {
            if (elements[i] != UINT64_MAX)
                continue;
            const String missing_element = tuple_type_hint->hasExplicitNames() ? tuple_type_hint->getNameByPosition(i + 1) : std::to_string(i + 1);
            String missing_name = node.name + "." + missing_element;
            const String missing_field = node.getColumnMapperPath() + "." + missing_element;
            const DataTypePtr & missing_type = tuple_type_hint->getElement(i);
            auto missing_column_default = getAbsentFieldDefault(missing_field, missing_field, missing_type, /*is_struct_field=*/ true);
            /// A map element that is not read is filled with defaults, sized by the offsets of the other one.
            const bool skipped_map_element = node.schema_context == SchemaContext::MapTuple && node.map_element_to_skip == i;
            if (!options.format.parquet.allow_missing_columns && !missing_column_default && !skipped_map_element)
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Requested tuple element {} of column {} was not found in parquet schema ({})", tuple_type_hint->getNameByPosition(i + 1), node.getNameForLogging(), element_names_in_file);

            elements[i] = output_columns.size();
            OutputColumnInfo & missing_output = output_columns.emplace_back();
            missing_output.name = std::move(missing_name);
            missing_output.input_type = missing_type;
            missing_output.output_type = missing_output.input_type;
            missing_output.is_missing_column = true;
            missing_output.missing_column_default = std::move(missing_column_default);
        }
        output_type = node.type_hint;
    }
    else
    {
        output_type = make_intrusive<DataTypeTuple>(types, names);
        /// The group null map is reconstructed from a physical leaf's definition levels, so a group
        /// with no leaf below it cannot be Nullable(Tuple(...)) and stays a plain Tuple.
        if (infer_nullable_group && primitive_start != primitive_columns.size())
            output_type = makeNullable(output_type);
    }

    /// Physically-nullable struct (OPTIONAL group, case 2 above): the assembled ColumnTuple must be
    /// wrapped in ColumnNullable using the group null map. Make input_type Nullable(Tuple(...)) so
    /// the outer restore in processSubtree sees no type change (needs_cast stays off); the wrapping
    /// is done in Reader::formOutputColumn keyed by OutputColumnInfo::nullable_group.
    /// Read a leaf for the group null map when no requested element is in the file or no element read rejects group NULLs.
    bool no_leaf_rejects_group_nulls = !nullable_group && tuple_type_hint;
    for (size_t i = primitive_start; i < primitive_columns.size() && no_leaf_rejects_group_nulls; ++i)
        no_leaf_rejects_group_nulls = primitive_columns[i].output_nullable;
    std::optional<size_t> group_nulls_primitive;
    if (group_null_map_from_leaf && (primitive_start == primitive_columns.size() || no_leaf_rejects_group_nulls))
        group_nulls_primitive = addLevelsOnlyPrimitive(leaves_start, leaves_in_arrays.size(), levels.back().rep, node.name, /*group_nulls=*/ true);
    /// A group without a decodable leaf has no null map in the file.
    if (nullable_group && primitive_start == primitive_columns.size())
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "Requested type of column {} doesn't match parquet schema: physically nullable Tuple has no leaf to read its null "
            "map from; requested type is {}", node.getNameForLogging(), node.type_hint->getName());
    if (nullable_group)
        output_type = makeNullable(output_type);

    node.output_idx = output_columns.size();
    OutputColumnInfo & output = output_columns.emplace_back();
    output.name = node.name;
    output.primitive_start = primitive_start;
    output.primitive_end = primitive_columns.size();
    output.input_type = std::move(output_type);
    output.output_type = output.input_type;
    output.nested_columns = elements;
    output.nullable_group = nullable_group;
    for (size_t element_idx : elements)
    {
        if (element_idx != UINT64_MAX)
            addOutputDependencies(output, output_columns.at(element_idx));

        if (element_idx != UINT64_MAX && output_columns.at(element_idx).variant_preserve_empty_typed_fields)
            output.variant_preserve_empty_typed_fields = true;
    }
    if (group_nulls_primitive)
        addPrimitiveDependency(output, *group_nulls_primitive);
}

/// Decodes the values as stored, ignoring the logical type, whose conversion can reject valid values.
/// Returns false if the physical type is missing or unknown.
static bool setPhysicalValuesDecoder(const parq::SchemaElement & element, PageDecoderInfo & decoder, DataTypePtr & type)
{
    if (!element.__isset.type)
        return false;
    decoder.physical_type = element.type;
    size_t size = 0;
    switch (element.type)
    {
        case parq::Type::BOOLEAN:
        {
            auto converter = std::make_shared<IntConverter>();
            converter->input_size = 1;
            converter->input_signed = false;
            decoder.fixed_size_converter = std::move(converter);
            type = make_intrusive<DataTypeUInt8>();
            return true;
        }
        case parq::Type::BYTE_ARRAY:
            decoder.string_converter = std::make_shared<TrivialStringConverter>();
            type = make_intrusive<DataTypeString>();
            return true;
        case parq::Type::INT32: size = 4; break;
        case parq::Type::INT64: size = 8; break;
        case parq::Type::INT96: size = 12; break;
        case parq::Type::FLOAT: size = 4; break;
        case parq::Type::DOUBLE: size = 8; break;
        case parq::Type::FIXED_LEN_BYTE_ARRAY:
            if (element.type_length > 0)
                size = size_t(element.type_length);
            break;
    }
    if (size == 0)
        return false;

    auto converter = std::make_shared<FixedStringConverter>();
    converter->input_size = size;
    decoder.fixed_size_converter = std::move(converter);
    type = make_intrusive<DataTypeFixedString>(size);
    return true;
}

std::optional<size_t> SchemaConverter::addLevelsOnlyPrimitive(
    size_t leaves_start, size_t leaves_end, UInt8 arrays, const String & name, bool group_nulls)
{
    UnorderedSetWithMemoryTracking<size_t> read_column_idxs;
    for (const auto & primitive : primitive_columns)
        read_column_idxs.insert(primitive.column_idx);

    /// The cheapest leaf that can be decoded: of fixed width, without arrays of its own, not read for another column.
    std::optional<size_t> best;
    UInt8 best_cost = 0;
    PageDecoderInfo decoder;
    DataTypePtr decoded_type;
    for (size_t i = leaves_start; i < leaves_end; ++i)
    {
        const LeafInArray & leaf = leaves_in_arrays[i];
        const parq::SchemaElement & element = file_metadata.schema[leaf.schema_idx];
        const UInt8 cost = (element.type == parq::Type::BYTE_ARRAY ? 4 : 0) + (leaf.levels.back().rep > arrays ? 2 : 0)
            + (read_column_idxs.contains(leaf.column_idx) ? 1 : 0);
        PageDecoderInfo leaf_decoder;
        DataTypePtr leaf_type;
        if ((best && cost >= best_cost) || !setPhysicalValuesDecoder(element, leaf_decoder, leaf_type))
            continue;
        best = i;
        best_cost = cost;
        decoder = std::move(leaf_decoder);
        decoded_type = std::move(leaf_type);
    }

    if (!best)
    {
        if (leaves_start == leaves_end)
            return std::nullopt;
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "No column under {} has a known physical type to read its levels from, e.g. {}",
            name, thriftToString(file_metadata.schema[leaves_in_arrays[leaves_start].schema_idx]));
    }

    const LeafInArray & leaf = leaves_in_arrays[*best];
    size_t primitive_idx = primitive_columns.size();
    PrimitiveColumnInfo & primitive = primitive_columns.emplace_back();
    primitive.column_idx = leaf.column_idx;
    primitive.schema_idx = leaf.schema_idx;
    primitive.name = name;
    primitive.output_nullable = !group_nulls && !leaf.levels.back().is_array;
    primitive.group_nullable = group_nulls && nullable_tuple_group_depth > 0;
    primitive.decoder = std::move(decoder);
    primitive.decoded_type = decoded_type;
    primitive.output_type = primitive.decoded_type;
    if (primitive.output_nullable)
        primitive.output_type = make_intrusive<DataTypeNullable>(primitive.output_type);
    for (const auto & level : leaf.levels)
        if (level.is_array)
            primitive.max_array_def = level.def;
    primitive.levels = leaf.levels;
    primitive.levels_only_arrays = arrays;
    return primitive_idx;
}

/// The type of the elements of the arrays of `levels` in `type`; nullptr if `type` has no `Array` layer for one of them.
static DataTypePtr getTypeInArrays(DataTypePtr type, const VectorWithMemoryTracking<Reader::LevelInfo> & levels)
{
    for (size_t i = 1; i < levels.size(); ++i)
    {
        if (!levels[i].is_array)
            continue;
        const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
        if (!array_type)
            return nullptr;
        type = array_type->getNestedType();
    }
    return type;
}

bool SchemaConverter::addMissingElementOfTupleInArray(size_t pos)
{
    const ColumnWithTypeAndName & column = sample_block->getByPosition(pos);
    auto names_equal = [](std::string_view a, std::string_view b, bool case_insensitive)
    {
        return case_insensitive ? boost::iequals(a, b) : a == b;
    };
    /// Whether `path` is `prefix.<something>`.
    auto is_path_prefix = [&](std::string_view path, std::string_view prefix, bool case_insensitive)
    {
        return path.size() > prefix.size() + 1 && path[prefix.size()] == '.'
            && names_equal(path.substr(0, prefix.size()), prefix, case_insensitive);
    };

    const TupleInArray * tuple = nullptr;
    bool ambiguous = false;
    for (const auto & candidate : tuples_in_arrays)
    {
        if (!is_path_prefix(column.name, candidate.name, matchesCaseInsensitively(file_metadata.schema.at(candidate.schema_idx))))
            continue;
        if (tuple && candidate.name.size() == tuple->name.size())
            ambiguous = true;
        else if (!tuple || candidate.name.size() > tuple->name.size())
        {
            tuple = &candidate;
            ambiguous = false;
        }
    }
    if (!tuple)
        return false;
    if (ambiguous)
        throw Exception(ErrorCodes::DUPLICATE_COLUMN, "There are multiple columns with name `{}` in the parquet file", tuple->name);
    const std::string_view rest = std::string_view(column.name).substr(tuple->name.size() + 1);

    /// A path through an element the tuple has (e.g. `arr.primitive_element.x`) stays a missing column.
    const parq::SchemaElement & group = file_metadata.schema.at(tuple->schema_idx);
    bool through_existing_element = false;
    size_t child_idx = tuple->schema_idx + 1;
    for (Int32 i = 0; i < group.num_children && !through_existing_element; ++i)
    {
        bool not_in_schema = false;
        const parq::SchemaElement & child = file_metadata.schema.at(child_idx);
        const std::string_view child_name = useColumnMapperIfNeeded(child, tuple->column_mapper_path, not_in_schema);
        const bool case_insensitive = matchesCaseInsensitively(child);
        through_existing_element = !not_in_schema
            && (names_equal(rest, child_name, case_insensitive) || is_path_prefix(rest, child_name, case_insensitive));
        child_idx = subtreeEnd(file_metadata.schema, child_idx).value();
    }
    if (through_existing_element)
        return false;

    /// The requested type has an Array layer per array the tuple is in.
    DataTypePtr element_type = getTypeInArrays(column.type, tuple->levels);
    if (!element_type)
        return false;

    const String missing_path = tuple->column_mapper_path + "." + String(rest);
    const String missing_field = column_mapper ? column_mapper->getIcebergFieldPath(missing_path, tuple->column_mapper_path) : String{};
    std::optional<Field> missing_default = getAbsentFieldDefault(missing_field, missing_path, element_type, /*is_struct_field=*/ true);
    if (!missing_default && !options.format.parquet.allow_missing_columns)
        return false;

    return addMissingColumnInArrays(
        pos, tuple->levels, tuple->leaves_start, tuple->leaves_end, tuple->name, element_type, std::move(missing_default));
}

bool SchemaConverter::addMissingColumnOfAbsentListElement(size_t pos)
{
    const ColumnWithTypeAndName & column = sample_block->getByPosition(pos);
    if (absent_list_elements.empty())
        return false;

    /// A name can have dots, so the name of the list and a dot can also be the beginning of the name of another field of
    /// the table, or of a subcolumn of one: the column has to be a subcolumn of the same field as the list.
    const String field = column_mapper->getIcebergFieldPath(column.name);
    const AbsentListElement * list = nullptr;
    for (const auto & candidate : absent_list_elements)
    {
        const bool inside_elements = column.name.size() > candidate.name.size() + 1 && column.name.starts_with(candidate.name)
            && column.name[candidate.name.size()] == '.' && column_mapper->getIcebergFieldPath(candidate.name) == field;
        if (inside_elements && (!list || candidate.name.size() > list->name.size()))
            list = &candidate;
    }
    if (!list)
        return false;

    /// The same as when the list is requested as a whole, see processSubtreeOfAbsentListElement: its elements are NULL, so the
    /// column has the defaults of its type in them, whatever arrays are inside the elements.
    list->element.throwIfRequired();
    if (!options.format.parquet.allow_missing_columns)
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column {} was not found in parquet schema", column.name);

    DataTypePtr type_in_elements = getTypeInArrays(column.type, list->levels);
    if (!type_in_elements)
        throw Exception(
            ErrorCodes::TYPE_MISMATCH,
            "Requested type of nested column {} doesn't match parquet schema: parquet type is Array, requested type is {}",
            column.name, column.type->getName());
    return addMissingColumnInArrays(pos, list->levels, list->leaves_start, list->leaves_end, list->name, type_in_elements, {});
}

bool SchemaConverter::addMissingColumnInArrays(
    size_t pos, const VectorWithMemoryTracking<LevelInfo> & array_levels, size_t leaves_start, size_t leaves_end,
    const String & name, DataTypePtr element_type, std::optional<Field> missing_default)
{
    const ColumnWithTypeAndName & column = sample_block->getByPosition(pos);
    const bool report_as_missing = !missing_default;

    std::optional<size_t> levels_only_primitive = addLevelsOnlyPrimitive(leaves_start, leaves_end, array_levels.back().rep, name);
    if (!levels_only_primitive.has_value())
        return false;
    /// The missing columns are found after `prepareForReading` registered the dependent outputs of
    /// the primitives, so register this one here.
    primitive_columns[*levels_only_primitive].idx_in_output_block = pos;
    primitive_columns[*levels_only_primitive].dependent_output_idxs_in_block.push_back(pos);

    size_t output_idx = output_columns.size();
    OutputColumnInfo & missing_output = output_columns.emplace_back();
    missing_output.name = column.name;
    missing_output.input_type = element_type;
    missing_output.output_type = element_type;
    missing_output.is_missing_column = true;
    missing_output.missing_column_default = std::move(missing_default);
    /// The arrays below take their sizes from the levels-only primitive, so it must be decoded
    /// before the column is formed, e.g. in a `PREWHERE` step.
    addPrimitiveDependency(missing_output, *levels_only_primitive);

    for (size_t i = array_levels.size() - 1; i > 0; --i)
    {
        if (!array_levels[i].is_array)
            continue;
        DataTypePtr array_type = make_intrusive<DataTypeArray>(output_columns[output_idx].output_type);
        OutputColumnInfo & array = output_columns.emplace_back();
        array.name = column.name;
        array.primitive_start = *levels_only_primitive;
        array.primitive_end = *levels_only_primitive + 1;
        array.input_type = array_type;
        array.output_type = array_type;
        array.nested_columns = {output_idx};
        array.primitive_dependencies = {*levels_only_primitive};
        array.rep = array_levels[i].rep;
        output_idx = output_columns.size() - 1;
    }
    output_columns[output_idx].idx_in_output_block = pos;
    output_columns[output_idx].report_as_missing = report_as_missing;
    return true;
}

namespace
{

struct RequestedIntegerSpace
{
    size_t bits;
    bool is_signed;
    /// Converting into `Date`/`Date32`/`DateTime`/`Enum*`/`IPv4`/`Time` clamps or rescales instead of wrapping modulo 2^bits.
    bool is_native_integer;
    /// The integer -> date CAST reads a value fitting in 16 bits as a day number, and a wider one as a Unix timestamp.
    /// The one to `Time` keeps a 16-bit value and clamps a wider one at 999:59:59.
    bool source_must_fit_in_16_bits;
};

std::optional<RequestedIntegerSpace> getRequestedIntegerSpace(const IDataType & type)
{
    WhichDataType which(type);
    if (which.isNativeInteger())
        return RequestedIntegerSpace{type.getSizeOfValueInMemory() * 8, which.isNativeInt(), true, false};
    if (which.isIPv4() || which.isDateTime())
        return RequestedIntegerSpace{32, false, false, false};
    if (which.isEnum8())
        return RequestedIntegerSpace{8, true, false, false};
    if (which.isEnum16())
        return RequestedIntegerSpace{16, true, false, false};
    if (which.isDate())
        return RequestedIntegerSpace{16, false, false, true};
    if (which.isDate32() || which.isTime())
        return RequestedIntegerSpace{32, true, false, true};
    /// The integer CAST to an `Interval*` is a plain conversion to its `Int64`.
    if (which.isInterval())
        return RequestedIntegerSpace{64, true, true, false};
    /// No constant of any other type reaches `tryHashInt`'s `Int64`/`UInt64`/`IPv4` `Field` cases.
    return {};
}

}

std::optional<GeoType> SchemaConverter::getGeoTypeFromGeospatialStatistics(size_t column_idx) const
{
    /// WKB (ISO) codes of 2D geometries are 1..7 (7 is a geometry collection). With Z and/or M the code is increased by 1000,
    /// 2000 or 3000. Such geometries have no corresponding ClickHouse type and cannot be parsed.
    auto is_2d_geometry_type = [](Int32 geospatial_type) { return geospatial_type >= 1 && geospatial_type <= 7; };

    /// The footer is parsed without column chunks, parse the chunks of only this column.
    VectorWithMemoryTracking<FileColumnChunks> parsed;
    deserializeColumnChunks(
        file_footer.serialized.data(), file_footer.serialized.size(), file_footer.column_chunk_offsets, {column_idx}, parsed);
    const auto & chunks = parsed.at(0).chunks;

    std::optional<Int32> single_type;
    bool is_mixed = false;
    for (size_t row_group_idx = 0; row_group_idx < file_metadata.row_groups.size(); ++row_group_idx)
    {
        if (column_idx >= file_footer.numColumnChunks(row_group_idx))
        {
            is_mixed = true;
            continue;
        }
        const auto & column_meta = chunks.at(row_group_idx).meta_data;

        /// A column chunk with only NULLs has no geometry types.
        if (column_meta.statistics.__isset.null_count && column_meta.statistics.null_count == column_meta.num_values)
            continue;

        /// An empty list means that the types are unknown.
        if (!column_meta.__isset.geospatial_statistics || column_meta.geospatial_statistics.geospatial_types.empty())
        {
            is_mixed = true;
            continue;
        }

        for (Int32 geospatial_type : column_meta.geospatial_statistics.geospatial_types)
        {
            if (!is_2d_geometry_type(geospatial_type))
                return std::nullopt;
            if (single_type.has_value() && *single_type != geospatial_type)
                is_mixed = true;
            single_type = geospatial_type;
        }
    }

    if (is_mixed || !single_type.has_value())
        return GeoType::Mixed;

    switch (*single_type)
    {
        case 1: return GeoType::Point;
        case 2: return GeoType::LineString;
        case 3: return GeoType::Polygon;
        case 4: return GeoType::MultiPoint;
        case 5: return GeoType::MultiLineString;
        case 6: return GeoType::MultiPolygon;
        case 7: return GeoType::GeometryCollection;
        default: return GeoType::Mixed;
    }
}

void SchemaConverter::processPrimitiveColumn(
    const parq::SchemaElement & element, DataTypePtr type_hint, bool time_as_stored_integer,
    PageDecoderInfo & out_decoder, DataTypePtr & out_decoded_type,
    DataTypePtr & out_inferred_type, std::optional<GeoColumnMetadata> geo_metadata, size_t column_idx) const
{
    /// Inputs:
    ///  * Parquet Type ("physical type"),
    ///  * Parquet ConvertedType (deprecated, but we have to support it),
    ///  * Parquet LogicalType,
    ///  * ClickHouse type hint (e.g. if the user specified column types explicitly).
    ///
    /// Outputs:
    ///  * out_decoder - how to decode the column (it then separately further dispatches to
    ///    different code paths depending on page encoding),
    ///  * out_inferred_type - data type most closely matching the parquet logical type, used for
    ///    schema inference.
    ///  * out_decoded_type - data type of decoding result, chosen for decoding convenience or speed
    ///    (e.g. matching the parquet physical type). If nullptr, equal to out_inferred_type.
    /// After parsing, columns are converted (using castColumn) from out_decoded_type to the final
    /// data type. E.g. maybe out_decoded_type is Int32 based on parquet physical type, but
    /// out_inferred_type is Int16 based on schema inference, and castColumn does the conversion.

    parq::Type::type type = element.type;
    std::optional<parq::ConvertedType::type> converted =
        element.__isset.converted_type ? std::make_optional(element.converted_type) : std::nullopt;
    const parq::LogicalType & logical = element.logicalType;
    using CONV = parq::ConvertedType;
    chassert(!out_inferred_type && !out_decoded_type);
    out_decoder.physical_type = type;

    auto get_output_type = [&]() -> const IDataType &
    {
        chassert(out_inferred_type);
        return type_hint ? *type_hint : *out_inferred_type;
    };

    auto get_output_type_index = [&]
    {
        return get_output_type().getTypeId();
    };

    /// Statistics endpoints are ordered as the stored type, so they bound the output column only
    /// if the cast to it preserves that order for every stored value, not just the ones present.
    /// `Date`, `IPv4` and an Enum order by their underlying integer, which is what getSizeOfValueInMemory
    /// and `converter.field_signed` describe.
    auto stats_order_preserved = [&](const IntConverter & converter)
    {
        const size_t stored_bits = type == parq::Type::BOOLEAN
            ? 1 : converter.output_size.value_or(converter.input_size) * 8;
        const size_t output_bits = get_output_type().getSizeOfValueInMemory() * 8;
        return converter.input_signed == converter.field_signed
            ? output_bits >= stored_bits
            : !converter.input_signed && output_bits > stored_bits;
    };

    auto dispatch_int_stats_converter = [&](bool allow_datetime_and_ipv4, IntConverter & converter) -> bool
    {
        WhichDataType which(get_output_type_index());
        /// An Enum orders and compares by its underlying signed integer, so it belongs with the
        /// native integers of that width rather than with the reinterpreting types below.
        const bool which_is_enum = which.isEnum();
        /// A day number outside the target's window is reinterpreted rather than carried over. When
        /// `date_overflow_behavior` is set (parquet `DATE`), convertField bounds nothing by an endpoint
        /// outside that window, and inside it the day number is the output value.
        const bool date_range_checked
            = converter.date_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore;
        if (which.isNativeInteger() || which_is_enum)
        {
            converter.field_signed = which.isNativeInt() || which_is_enum;
            converter.output_bool = isBool(type_hint ? type_hint : out_inferred_type);
            if (!stats_order_preserved(converter))
                return false;
        }
        else switch (which.idx)
        {
            case TypeIndex::IPv4:
                /// There is no cast to IPv4 from a signed integer, and the one from a 64-bit integer wraps.
                converter.field_signed = false;
                if (!allow_datetime_and_ipv4 || !stats_order_preserved(converter))
                    return false;
                converter.field_ipv4 = true;
                break;
            case TypeIndex::Date:
                converter.field_signed = false;
                /// The `Date` window is the whole UInt16 domain (DATE_LUT_MAX_DAY_NUM is 0xFFFF), so
                /// passing the order test already means no stored value leaves it.
                if (!date_range_checked && !stats_order_preserved(converter))
                    return false;
                break;
            case TypeIndex::DateTime:
                if (!allow_datetime_and_ipv4)
                    return false;
                converter.field_signed = false;
                converter.field_datetime = true;
                break;
            case TypeIndex::Date32:
                /// `Date32` stops at day 2932896 and reads a larger number as seconds instead, so its
                /// window is narrower than Int32 and matching widths prove nothing; only the range
                /// check does.
                if (!date_range_checked)
                    return false;
                break;
            /// Not supported: DateTime64, Decimal*, Float*
            /// Not possible (in most cases): String, FixedString
            default:
                return false;
        }
        return true;
    };

    /// For a 64-bit physical type the decoded width is the physical width, not the declared one.
    auto allow_int_hash_filters = [&](size_t decoded_bits, bool decoded_signed, size_t physical_bits) -> bool
    {
        chassert(out_inferred_type);
        /// A `Bool` may read any nonzero stored value as `true`, which hashes as 1.
        if (isBool(type_hint ? type_hint : out_inferred_type))
            return false;
        const auto requested = getRequestedIntegerSpace(type_hint ? *type_hint : *out_inferred_type);
        if (!requested)
            return false;
        if (requested->source_must_fit_in_16_bits && decoded_bits > 16)
            return false;
        const bool value_preserving = requested->bits >= decoded_bits
            && (requested->is_signed == decoded_signed || (!decoded_signed && requested->bits > decoded_bits));
        const bool reinterpretation = requested->is_native_integer && requested->bits >= physical_bits;
        return value_preserving || reinterpretation;
    };

    /// Decides whether min/max stats can be used when convertField produces a DecimalField with
    /// the given value size and scale (parquet DECIMAL and timestamp/time columns).
    /// If the output type is a Decimal/DateTime64 with the same size and scale, stats are used
    /// directly; if size or scale differs, the Field additionally goes through
    /// tryConvertFieldToType, which rescales it the same way as the castColumn that is applied
    /// to the values - see PageDecoderInfo::cast_stats_to_output_type.
    /// `decoded_is_time_of_day` says that the decoded values are a time-of-day (parquet `TIME`),
    /// i.e. that a `Time64` output type has the same semantics as the decoded values. It must stay
    /// false for every other decoded semantic: casting a `DateTime64` (parquet `TIMESTAMP`) to
    /// `Time64` wraps by day and is therefore not order-preserving, so min/max stats of the raw
    /// values must not be used for pruning.
    auto allow_decimal_stats = [&](size_t decoded_size, UInt32 decoded_scale, bool decoded_is_time_of_day = false)
    {
        const IDataType * output_type = type_hint ? type_hint.get() : out_inferred_type.get();
        WhichDataType which(output_type->getTypeId());
        bool same = false;
        if (which.isDecimal())
            same = output_type->getSizeOfValueInMemory() == decoded_size && getDecimalScale(*output_type) == decoded_scale;
        else if (which.isDateTime64())
        {
            /// tryConvertFieldToType supports DateTime64 target only for Decimal64 source Field.
            if (decoded_size != 8)
                return;
            same = assert_cast<const DataTypeDateTime64 *>(output_type)->getScale() == decoded_scale;
        }
        else if (which.isTime64())
        {
            /// Stats are usable only when the decoded values are already a time-of-day; a
            /// `DateTime64 -> Time64` cast wraps by day (a row group spanning midnight would get
            /// raw bounds like [23:00:00, 25:00:00] while the values are 23:00:00 and 01:00:00).
            if (!decoded_is_time_of_day)
                return;
            /// Same restriction as for DateTime64: tryConvertFieldToType supports a Time64 target
            /// only for a Decimal64 source Field.
            if (decoded_size != 8)
                return;
            same = assert_cast<const DataTypeTime64 *>(output_type)->getScale() == decoded_scale;
        }
        else
            return;
        out_decoder.allow_stats = true;
        out_decoder.cast_stats_to_output_type = !same;
    };

    /// Same for floats. convertField produces a Float64 Field (also for Float32 values - Field
    /// has no separate Float32 type), so only the Float64 -> Float32 direction needs the Field
    /// conversion (rounding to nearest, same as the castColumn that is applied to the values).
    auto allow_float_stats = [&](size_t decoded_size)
    {
        size_t size = 0;
        switch (get_output_type_index())
        {
            case TypeIndex::Float32: size = 4; break;
            case TypeIndex::Float64: size = 8; break;
            default: return;
        }
        out_decoder.allow_stats = true;
        out_decoder.cast_stats_to_output_type = decoded_size == 8 && size == 4;
    };

    auto is_output_type_string = [&]() -> bool
    {
        return get_output_type_index() == TypeIndex::String;
    };

    auto set_plain_int64_decoder = [&](bool allow_datetime_and_ipv4)
    {
        out_inferred_type = make_intrusive<DataTypeInt64>();
        auto converter = std::make_shared<IntConverter>();
        converter->input_size = 8;
        out_decoder.allow_stats = dispatch_int_stats_converter(allow_datetime_and_ipv4, *converter);
        out_decoder.allow_hash_filters = allow_int_hash_filters(64, true, 64);
        out_decoder.fixed_size_converter = std::move(converter);
    };

    /// Escape hatch for reading raw plain-encoded values and bypassing data type stuff.
    /// If type FixedString is requested, and the parquet physical type is a fixed-size type of
    /// matching size, use a trivial FixedSizeConverter.
    /// E.g. don't do Decimal endianness conversion or INT96 timestamp conversion.
    if (const DataTypeFixedString * fixed_string_type = typeid_cast<const DataTypeFixedString *>(type_hint.get()))
    {
        size_t size = 0;
        bool found = true;
        switch (type)
        {
            case parq::Type::INT32: size = 4; break;
            case parq::Type::INT64: size = 8; break;
            case parq::Type::INT96: size = 12; break;
            case parq::Type::FLOAT: size = 4; break;
            case parq::Type::DOUBLE: size = 8; break;
            case parq::Type::FIXED_LEN_BYTE_ARRAY: size = size_t(element.type_length); break;

            /// BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY fall through to normal type dispatch.
            default:
                found = false;
                break;
        }
        if (found && size == fixed_string_type->getN())
        {
            out_inferred_type = make_intrusive<DataTypeFixedString>(size);
            auto converter = std::make_shared<FixedStringConverter>();
            converter->input_size = size;
            out_decoder.allow_stats = type == parq::Type::FIXED_LEN_BYTE_ARRAY && !element.__isset.converted_type && !element.__isset.logicalType;
            /// Hashing, unlike min/max, is unaffected by the annotations: both sides hash the raw bytes.
            out_decoder.allow_hash_filters = type == parq::Type::FIXED_LEN_BYTE_ARRAY;
            out_decoder.fixed_size_converter = std::move(converter);
            return;
        }
    }

    /// Parquet `GEOMETRY` and `GEOGRAPHY` logical types: WKB values. ClickHouse has no geography
    /// type, so `GEOGRAPHY` (whose coordinates are longitude/latitude) is read into the same geo
    /// types as `GEOMETRY`, and its edge interpolation algorithm is not represented. The CRS is not
    /// represented either. The sort order of these logical types is undefined, so min/max
    /// statistics must be ignored: `allow_stats` stays false here and in the `String` case below.
    const bool is_geospatial_logical_type = logical.__isset.GEOMETRY || logical.__isset.GEOGRAPHY;
    if (is_geospatial_logical_type && type != parq::Type::BYTE_ARRAY)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for geospatial logical type: {}", thriftToString(element));

    /// If the type hint is String, return the raw WKB bytes.
    if (is_geospatial_logical_type && (!type_hint || !typeid_cast<const DataTypeString *>(type_hint.get())))
    {
        std::optional<GeoType> type_from_hint;
        if (type_hint)
        {
            const String hint_name = type_hint->getName();
            if (hint_name == "Point")
                type_from_hint = GeoType::Point;
            else if (hint_name == "MultiPoint")
                type_from_hint = GeoType::MultiPoint;
            else if (hint_name == "LineString" || hint_name == "Ring")
                /// `Ring` has the same structure as `LineString` and is not a WKB geometry type.
                type_from_hint = GeoType::LineString;
            else if (hint_name == "Polygon")
                type_from_hint = GeoType::Polygon;
            else if (hint_name == "MultiLineString")
                type_from_hint = GeoType::MultiLineString;
            else if (hint_name == "MultiPolygon")
                type_from_hint = GeoType::MultiPolygon;
            else if (hint_name == "GeometryCollection")
                type_from_hint = GeoType::GeometryCollection;
            else if (hint_name == "Geometry")
                type_from_hint = GeoType::Mixed;
        }

        /// A geo type requested explicitly is decoded even if the inference of geo types is disabled.
        if (options.format.parquet.allow_geoparquet_parser || type_from_hint)
        {
            GeoColumnMetadata column_geo_metadata{GeoEncoding::WKB, GeoType::Mixed, std::nullopt};
            bool decode_geo = true;
            if (type_from_hint)
            {
                /// Decode directly into the requested type (a value of another type is an error).
                column_geo_metadata.type = *type_from_hint;
            }
            else if (geo_metadata.has_value())
            {
                /// GeoParquet 1.1 allows to have both the `geo` metadata and the logical type. Use
                /// the geometry type declared in the metadata, the same as for a column without
                /// the logical type.
                if (geo_metadata->encoding != GeoEncoding::WKB)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Column with the geospatial logical type {} is declared with a non-WKB encoding in GeoParquet metadata",
                        thriftToString(element));
                column_geo_metadata.type = geo_metadata->type;
            }
            else if (auto type_from_statistics = getGeoTypeFromGeospatialStatistics(column_idx))
            {
                column_geo_metadata.type = *type_from_statistics;
            }
            else
            {
                /// The column has geometries with Z and/or M coordinates, which cannot be parsed.
                /// Return the raw WKB bytes instead.
                decode_geo = false;
            }

            if (decode_geo)
            {
                out_inferred_type = getGeoDataType(column_geo_metadata.type);
                out_decoder.string_converter = std::make_shared<GeoConverter>(column_geo_metadata, options.format.precise_float_parsing);
                return;
            }
        }
    }

    /// GeoParquet.
    /// Spec says "Geometry columns MUST be at the root of the schema", but we allow them to be
    /// nested in tuples etc, why not. (Though nesting in arrays/maps probably currently wouldn't
    /// work because our names omit the wrapper SchemaElement-s. That would be easy to fix by
    /// including them in parquet_name.)
    /// If type hint is String, ignore geoparquet and return raw bytes.
    if (geo_metadata.has_value() && (!type_hint || !typeid_cast<const DataTypeString *>(type_hint.get())))
    {
        if (geo_metadata->encoding == GeoEncoding::Native)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "GeoParquet column with a native (GeoArrow) encoding must be a group (a struct or a list), but it is a primitive column of type {}",
                thriftToString(type));
        if (type != parq::Type::BYTE_ARRAY)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type of GeoParquet column: {}", thriftToString(type));

        out_inferred_type = getGeoDataType(geo_metadata->type);
        out_decoder.string_converter = std::make_shared<GeoConverter>(*geo_metadata, options.format.precise_float_parsing);
        return;
    }

    if (type_hint && type_hint->getName() == "Geometry" && type == parq::Type::BYTE_ARRAY)
    {
        GeoColumnMetadata iceberg_geo{GeoEncoding::WKB, GeoType::Mixed, std::nullopt};
        out_inferred_type = getGeoDataType(GeoType::Mixed);
        out_decoder.string_converter = std::make_shared<GeoConverter>(iceberg_geo, options.format.precise_float_parsing);
        return;
    }

    if (is_geospatial_logical_type)
    {
        /// Raw WKB bytes, see above. Fall through to dispatch by physical type only.
    }
    else if (logical.__isset.STRING || logical.__isset.JSON || logical.__isset.BSON ||
        logical.__isset.ENUM || converted == CONV::UTF8 || converted == CONV::JSON ||
        converted == CONV::BSON || converted == CONV::ENUM)
    {
        if (type != parq::Type::BYTE_ARRAY && type != parq::Type::FIXED_LEN_BYTE_ARRAY)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected non-string physical type for string logical type: {}", thriftToString(element));
        /// Fall through to dispatch by physical type only.
    }
    else if (logical.__isset.INTEGER || (converted >= CONV::UINT_8 && converted <= CONV::INT_64))
    {
        bool is_signed = logical.INTEGER.isSigned;
        size_t bits = size_t(UInt8(logical.INTEGER.bitWidth));
        if (!logical.__isset.INTEGER)
        {
            switch (converted.value())
            {
                case CONV::UINT_8: is_signed = false; bits = 8; break;
                case CONV::UINT_16: is_signed = false; bits = 16; break;
                case CONV::UINT_32: is_signed = false; bits = 32; break;
                case CONV::UINT_64: is_signed = false; bits = 64; break;
                case CONV::INT_8: is_signed = true; bits = 8; break;
                case CONV::INT_16: is_signed = true; bits = 16; break;
                case CONV::INT_32: is_signed = true; bits = 32; break;
                case CONV::INT_64: is_signed = true; bits = 64; break;
                default:
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected integer logical type: {}", thriftToString(element));
            }
        }

        size_t physical_bits = 0;
        if (type == parq::Type::INT32)
            physical_bits = 32;
        else if (type == parq::Type::INT64)
            physical_bits = 64;
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected non-int physical type for int logical type: {}", thriftToString(element));

        bits = std::min(bits, physical_bits);

        if (!is_signed && bits == 8)
            out_inferred_type = make_intrusive<DataTypeUInt8>();
        else if (!is_signed && bits == 16)
            out_inferred_type = make_intrusive<DataTypeUInt16>();
        else if (!is_signed && bits == 32)
            out_inferred_type = make_intrusive<DataTypeUInt32>();
        else if (!is_signed && bits == 64)
            out_inferred_type = make_intrusive<DataTypeUInt64>();
        else if (is_signed && bits == 8)
            out_inferred_type = make_intrusive<DataTypeInt8>();
        else if (is_signed && bits == 16)
            out_inferred_type = make_intrusive<DataTypeInt16>();
        else if (is_signed && bits == 32)
            out_inferred_type = make_intrusive<DataTypeInt32>();
        else if (is_signed && bits == 64)
            out_inferred_type = make_intrusive<DataTypeInt64>();
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected integer logical type: {}", thriftToString(element));

        /// Can't leave the signed->unsigned conversion to castColumn.
        /// E.g. if parquet type is UINT64, and the requested clickhouse type is Int128,
        /// casting Int64 -> UInt64 -> Int128 produces different result from Int64 -> Int128.
        auto converter = std::make_shared<IntConverter>();
        converter->input_size = physical_bits / 8;
        converter->input_signed = is_signed;
        if (physical_bits == 64)
        {
            out_decoded_type = is_signed
                ? boost::static_pointer_cast<IDataType>(make_intrusive<DataTypeInt64>())
                : boost::static_pointer_cast<IDataType>(make_intrusive<DataTypeUInt64>());
        }
        else if (bits == 8)
            converter->output_size = 1;
        else if (bits == 16)
            converter->output_size = 2;

        out_decoder.allow_stats = dispatch_int_stats_converter(/*allow_datetime_and_ipv4=*/ true, *converter);
        out_decoder.allow_hash_filters = allow_int_hash_filters(physical_bits == 64 ? 64 : bits, is_signed, physical_bits);
        out_decoder.fixed_size_converter = std::move(converter);

        return;
    }
    else if (logical.__isset.TIMESTAMP || logical.__isset.TIME || converted == CONV::TIMESTAMP_MILLIS || converted == CONV::TIMESTAMP_MICROS || converted == CONV::TIME_MILLIS || converted == CONV::TIME_MICROS)
    {
        /// Parquet `TIMESTAMP` is a Unix timestamp -> ClickHouse `DateTime64` (timezone-aware).
        /// Parquet `TIME` is a time-of-day (no date, no timezone) -> ClickHouse `Time64`
        /// (timezone-unaware). Routing `TIME` through `DateTime64` and then casting to a
        /// `Time64` target would shift the value by `session_timezone`, which is wrong because
        /// time-of-day has no date/timezone to interpret (see issue #104038 for the Arrow
        /// equivalent of this bug).
        const bool is_time_of_day = logical.__isset.TIME
            || converted == CONV::TIME_MILLIS
            || converted == CONV::TIME_MICROS;

        UInt32 scale = 0;
        if (logical.TIMESTAMP.unit.__isset.MILLIS || logical.TIME.unit.__isset.MILLIS || converted == CONV::TIMESTAMP_MILLIS || converted == CONV::TIME_MILLIS)
            scale = 3;
        else if (logical.TIMESTAMP.unit.__isset.MICROS || logical.TIME.unit.__isset.MICROS || converted == CONV::TIMESTAMP_MICROS || converted == CONV::TIME_MICROS)
            scale = 6;
        else if (logical.TIMESTAMP.unit.__isset.NANOS || logical.TIME.unit.__isset.NANOS)
            scale = 9;
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected timestamp units: {}", thriftToString(element));

        if (time_as_stored_integer && is_time_of_day && scale == 6 && type == parq::Type::INT64)
        {
            set_plain_int64_decoder(/*allow_datetime_and_ipv4=*/ false);
            return;
        }

        if (type != parq::Type::INT64 && type != parq::Type::INT32)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for timestamp logical type: {}", thriftToString(element));

        if (is_time_of_day)
        {
            /// Time64 is timezone-unaware; `isAdjustedToUTC` is intentionally ignored here
            /// because Time64 has no place to store that distinction.
            out_inferred_type = make_intrusive<DataTypeTime64>(scale);
        }
        else
        {
            /// Can't leave int -> DateTime64 conversion to castColumn as it interprets the integer as seconds.
            String timezone = "UTC";
            if (!options.format.parquet.local_time_as_utc
                && logical.__isset.TIMESTAMP && !logical.TIMESTAMP.isAdjustedToUTC)
                timezone = "";
            out_inferred_type = make_intrusive<DataTypeDateTime64>(scale, timezone);
        }
        auto converter = std::make_shared<IntConverter>();
        /// `TIMESTAMP` is always INT64. INT32 is only used for `TIME_MILLIS`
        /// (the sole INT32-backed time-of-day logical type in Parquet).
        converter->input_size = type == parq::Type::INT32 ? 4 : 8;

        if (!is_time_of_day && scale == 3 && converter->input_size == 8 && type_hint && type_hint->getTypeId() == TypeIndex::DateTime)
        {
            /// Special case: converting milliseconds to seconds.
            /// We generally don't do such conversions during decoding, leaving it to castColumn.
            /// And we usually don't use stats when a nontrivial castColumn is needed.
            /// But in this case it's important to make stats work.
            /// This comes up when round-tripping DateTime values through parquet. Our writer writes
            /// DateTime (seconds) as TIMESTAMP_MILLIS (milliseconds) because parquet doesn't have
            /// a more suitable type. It's probably common to then read it back with DateTime type
            /// hint. It's pretty important for min/max stats to work with timestamps, so we add
            /// this special case.
            ///
            /// (cast_stats_to_output_type doesn't cover this case because tryConvertFieldToType
            /// doesn't support Decimal64 -> DateTime conversion.)
            converter->field_timestamp_from_millis = true;
            converter->field_signed = false;
            out_decoder.allow_stats = true;
        }
        else
        {
            converter->field_decimal_scale = scale;
            allow_decimal_stats(sizeof(Int64), scale, is_time_of_day);
            if (converter->input_size == 4)
                /// Can't leave Decimal32 -> DateTime64 conversion to castColumn because this
                /// particular cast is not supported for some reason.
                converter->output_size = 8;
        }

        out_decoder.fixed_size_converter = std::move(converter);

        return;
    }
    else if (logical.__isset.DATE || converted == CONV::DATE)
    {
        if (type != parq::Type::INT32)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for date logical type: {}", thriftToString(element));

        /// Skip date range check if plain integer type is requested.
        bool output_plain_int = type_hint && WhichDataType(type_hint->getTypeId()).isNativeInteger();
        if (output_plain_int)
            out_inferred_type = make_intrusive<DataTypeInt32>();
        else
            out_inferred_type = make_intrusive<DataTypeDate32>();
        auto converter = std::make_shared<IntConverter>();
        converter->input_size = 4;

        if (!output_plain_int)
        {
            converter->date_overflow_behavior = options.format.date_time_overflow_behavior;

            /// Prior to introducing `date_time_overflow_behavior`, out parquet reader threw an error
            /// in case date was out of range.
            /// In order to leave this behavior as default, we also throw when
            /// `date_time_overflow_mode == ignore`, as it is the setting's default value
            /// (As we want to make this backwards compatible, not break any workflows.)
            if (converter->date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Ignore)
                converter->date_overflow_behavior = FormatSettings::DateTimeOverflowBehavior::Throw;

            /// When the requested type is Date, enforce the narrower Date range [0, 65535]:
            /// `formOutputColumn` later casts the decoded Date32 column to Date without checks,
            /// narrowing the day number to UInt16, so an unchecked extended Date32 value would
            /// wrap into an unrelated in-range Date. Similarly for a DateTime target, whose
            /// context-less cast wraps day numbers whose midnight does not fit into DateTime.
            /// A DateTime64 target needs the same treatment with a scale-dependent window, because the cast
            /// clamps whole seconds that the target scale cannot represent.
            converter->date_target_is_date = type_hint && WhichDataType(type_hint->getTypeId()).isDate();
            converter->date_target_is_datetime = type_hint && WhichDataType(type_hint->getTypeId()).isDateTime();
            if (const auto * dt64_hint = type_hint ? typeid_cast<const DataTypeDateTime64 *>(type_hint.get()) : nullptr)
                converter->date_target_datetime64_day_range = getDateTime64DayNumRange(
                    DecimalUtils::scaleMultiplier<DateTime64::NativeType>(dt64_hint->getScale()), dt64_hint->getTimeZone());
        }

        out_decoder.allow_stats = dispatch_int_stats_converter(/*allow_datetime_and_ipv4=*/ false, *converter);
        out_decoder.fixed_size_converter = std::move(converter);

        return;
    }
    else if (logical.__isset.DECIMAL || converted == CONV::DECIMAL)
    {
        UInt32 precision = logical.__isset.DECIMAL ? logical.DECIMAL.precision : element.precision;
        UInt32 scale = logical.__isset.DECIMAL ? logical.DECIMAL.scale : element.scale;
        precision = std::max(precision, scale);

        if (type_hint && (type == parq::Type::FIXED_LEN_BYTE_ARRAY || type == parq::Type::BYTE_ARRAY))
        {
            const TypeIndex requested_type = type_hint->getTypeId();
            const bool requested_wide_integer =
                requested_type == TypeIndex::Int128 || requested_type == TypeIndex::UInt128
                || requested_type == TypeIndex::Int256 || requested_type == TypeIndex::UInt256
                || requested_type == TypeIndex::Int512 || requested_type == TypeIndex::UInt512;
            if (requested_wide_integer)
            {
                if (scale != 0)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Parquet Decimal with nonzero scale {} cannot be read directly as {}",
                        scale,
                        type_hint->getName());

                /// The number of decimal digits of the largest value of the requested type.
                UInt32 max_precision = 0;
                switch (requested_type)
                {
                    case TypeIndex::Int128:
                    case TypeIndex::UInt128:
                        max_precision = 39;
                        break;
                    case TypeIndex::Int256:
                        max_precision = 77;
                        break;
                    case TypeIndex::UInt256:
                        max_precision = 78;
                        break;
                    case TypeIndex::Int512:
                        max_precision = 154;
                        break;
                    case TypeIndex::UInt512:
                        max_precision = 155;
                        break;
                    default:
                        UNREACHABLE();
                }

                if (precision == 0 || precision > max_precision)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Parquet Decimal precision {} cannot be represented as {}",
                        precision,
                        type_hint->getName());
                size_t input_size = 0;
                if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                {
                    if (element.type_length <= 0)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet Decimal width must be positive");
                    input_size = size_t(element.type_length);

                    /// Maximum precision for an n-byte signed fixed array is
                    /// `floor(log10(2^(8n - 1) - 1))`. Widths above 65 bytes can represent every
                    /// precision accepted by a ClickHouse wide integer.
                    static constexpr std::array<UInt8, 65> max_decimal_precision_by_width{
                        2, 4, 6, 9, 11, 14, 16, 18, 21, 23, 26,
                        28, 31, 33, 35, 38, 40, 43, 45, 47, 50, 52,
                        55, 57, 59, 62, 64, 67, 69, 71, 74, 76, 79,
                        81, 83, 86, 88, 91, 93, 96, 98, 100, 103, 105,
                        108, 110, 112, 115, 117, 120, 122, 124, 127, 129, 132,
                        134, 136, 139, 141, 144, 146, 149, 151, 153, 156};
                    if (input_size <= max_decimal_precision_by_width.size()
                        && precision > max_decimal_precision_by_width[input_size - 1])
                        throw Exception(
                            ErrorCodes::INCORRECT_DATA,
                            "Parquet Decimal width {} is too small for precision {}",
                            input_size,
                            precision);
                }

                out_inferred_type = type_hint;
                out_decoded_type = type_hint;
                switch (requested_type)
                {
                    case TypeIndex::Int128:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<Int128>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<Int128>>();
                        break;
                    case TypeIndex::UInt128:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<UInt128>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<UInt128>>();
                        break;
                    case TypeIndex::Int256:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<Int256>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<Int256>>();
                        break;
                    case TypeIndex::UInt256:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<UInt256>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<UInt256>>();
                        break;
                    case TypeIndex::Int512:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<Int512>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<Int512>>();
                        break;
                    case TypeIndex::UInt512:
                        if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
                            out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalWideIntegerConverter<UInt512>>(input_size);
                        else
                            out_decoder.string_converter = std::make_shared<BigEndianDecimalWideIntegerStringConverter<UInt512>>();
                        break;
                    default:
                        UNREACHABLE();
                }
                out_decoder.allow_stats = true;
                return;
            }
        }

        if (precision > DecimalUtils::max_precision<Decimal512>)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Parquet Decimal precision {} exceeds the maximum supported ClickHouse Decimal precision {}; an explicit compatible wide-integer structure is required",
                precision, DecimalUtils::max_precision<Decimal512>);

        /// Precision of the Decimal type exactly as wide as one decoded value. Legal parquet can
        /// make it exceed `precision` (e.g. INT64 with precision 9), so it, not `precision`,
        /// determines the width of the column we decode into.
        UInt32 max_precision = 0;
        if (type == parq::Type::INT32 || type == parq::Type::INT64)
        {
            max_precision = type == parq::Type::INT32 ? 9 : 18;
            auto converter = std::make_shared<IntConverter>();
            converter->input_size = type == parq::Type::INT32 ? 4 : 8;
            converter->field_decimal_scale = scale;
            out_decoder.fixed_size_converter = std::move(converter);
        }
        else if (type == parq::Type::FIXED_LEN_BYTE_ARRAY)
        {
            size_t input_size = element.type_length;

            if (input_size == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet Decimal width must be positive");
            if (input_size > 64)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet decimal value too long: {} bytes (at most 64 is supported)", input_size);

            if (precision <= 9 && input_size <= 4)
            {
                max_precision = 9;
                /// FIXED_LEN_BYTE_ARRAY decimals are big endian, while INT32/INT64 are little-endian.
                out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<Int32>>(input_size, scale);
            }
            else if (precision <= 18 && input_size <= 8)
            {
                max_precision = 18;
                out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<Int64>>(input_size, scale);
            }
            else if (precision <= 38 && input_size <= 16)
            {
                max_precision = 38;
                out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<Int128>>(input_size, scale);
            }
            else if (precision <= 76 && input_size <= 32)
            {
                max_precision = 76;
                out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<Int256>>(input_size, scale);
            }
            else
            {
                max_precision = 153;
                out_decoder.fixed_size_converter = std::make_shared<BigEndianDecimalFixedSizeConverter<Int512>>(input_size, scale);
            }
        }
        else if (type == parq::Type::BYTE_ARRAY)
        {
            if (precision <= 9)
            {
                max_precision = 9;
                out_decoder.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int32>>(scale);
            }
            else if (precision <= 18)
            {
                max_precision = 18;
                out_decoder.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int64>>(scale);
            }
            else if (precision <= 38)
            {
                max_precision = 38;
                out_decoder.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int128>>(scale);
            }
            else if (precision <= 76)
            {
                max_precision = 76;
                out_decoder.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int256>>(scale);
            }
            else
            {
                max_precision = 153;
                out_decoder.string_converter = std::make_shared<BigEndianDecimalStringConverter<Int512>>(scale);
            }
        }
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for Decimal column: {}", thriftToString(type));

        if (precision > max_precision)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Parquet decimal type precision or scale is too big ({} digits) for physical type {}", precision, thriftToString(type));

        out_inferred_type = createDecimal<DataTypeDecimal>(precision, scale);

        /// Decode into a column as wide as the converter writes; castColumn then narrows it to the
        /// declared precision, throwing DECIMAL_OVERFLOW for values that don't fit.
        auto decoded_type = createDecimal<DataTypeDecimal>(max_precision, scale);
        size_t decoded_size = decoded_type->getSizeOfValueInMemory();
        if (decoded_size != out_inferred_type->getSizeOfValueInMemory())
            out_decoded_type = std::move(decoded_type);

        allow_decimal_stats(decoded_size, scale);

        return;
    }
    else if (logical.__isset.MAP || logical.__isset.LIST || converted == CONV::MAP ||
             converted == CONV::MAP_KEY_VALUE || converted == CONV::LIST)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected compound logical type for leaf column: {}", thriftToString(element));
    }
    else if (logical.__isset.UNKNOWN || (converted && static_cast<int>(*converted) == LEGACY_NULL_CONVERTED_TYPE))
    {
        /// This means all values are nulls. We could use DataTypeNothing here, or fall through to
        /// dispatch by physical type. Either way seems fine, currently we do the latter.
    }
    else if (logical.__isset.UUID)
    {
        if (type != parq::Type::FIXED_LEN_BYTE_ARRAY || element.type_length != 16)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for UUID column: {}", thriftToString(element));

        out_inferred_type = make_intrusive<DataTypeUUID>();
        out_decoder.fixed_size_converter = std::make_shared<UUIDConverter>();
        /// (Parquet's sort order for `uuid` is unsigned big-endian byte comparison, while ClickHouse
        ///  sorts `UUID` by its second half, so the min/max pair is not an interval in the column's
        ///  own order. Leaving allow_stats == false.)
        /// The bloom filter and the dictionary hold digests of the stored 16 bytes, which only a `UUID`
        /// constant is converted back to (see `hashUUID`); a `String` hint would hash the text form instead.
        out_decoder.allow_hash_filters = WhichDataType(get_output_type_index()).isUUID();
        return;
    }
    else if (logical.__isset.FLOAT16)
    {
        if (type != parq::Type::FIXED_LEN_BYTE_ARRAY || element.type_length != 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type for FLOAT16 column: {}", thriftToString(element));

        out_inferred_type = make_intrusive<DataTypeFloat32>();
        out_decoder.fixed_size_converter = std::make_shared<Float16Converter>();
        /// (Comment in 03263_parquet_write_bloom_filter in parquet.thrift doesn't mention sort order
        ///  for FLOAT16, so presumably it's undefined. Leaving allow_stats == false.)
        return;
    }
    else if (converted == CONV::INTERVAL)
    {
        /// Deprecated converted type with no logical type: fall through to reading as `FixedString(12)`.
    }
    else if (element.__isset.logicalType && !element.__isset.converted_type && logical == parq::LogicalType())
    {
        /// A logical type added to the format after this reader (none of the known union members is set).
        /// As LogicalTypes.md says, ignore it and its column order: read by physical type, without statistics.
        parq::SchemaElement physical_element = element;
        physical_element.__isset.logicalType = false;
        processPrimitiveColumn(
            physical_element, /*type_hint=*/ nullptr, time_as_stored_integer, out_decoder, out_decoded_type, out_inferred_type,
            geo_metadata, column_idx);
        /// Any other requested type would be cast from the raw stored value, e.g. microseconds of an unknown
        /// timestamp type read as seconds of `DateTime64`, so it is still an error.
        if (type_hint && !type_hint->equals(*out_inferred_type))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected logical/converted type: {}", thriftToString(element));
        out_decoder.allow_stats = false;
        return;
    }
    else if (element.__isset.logicalType || element.__isset.converted_type)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected logical/converted type: {}", thriftToString(element));
    }

    // If we didn't `return` above, dispatch by physical type.
    switch (type)
    {
        case parq::Type::BOOLEAN:
        {
            out_inferred_type = DataTypeFactory::instance().get("Bool");
            auto converter = std::make_shared<IntConverter>();
            converter->input_size = 1;
            converter->input_signed = false;
            converter->field_signed = false;
            out_decoder.allow_stats = dispatch_int_stats_converter(/*allow_datetime_and_ipv4=*/ false, *converter);
            out_decoder.fixed_size_converter = std::move(converter);
            return;
        }
        case parq::Type::INT32:
        {
            out_inferred_type = make_intrusive<DataTypeInt32>();
            auto converter = std::make_shared<IntConverter>();
            converter->input_size = 4;
            out_decoder.allow_stats = dispatch_int_stats_converter(/*allow_datetime_and_ipv4=*/ true, *converter);
            out_decoder.allow_hash_filters = allow_int_hash_filters(32, true, 32);
            out_decoder.fixed_size_converter = std::move(converter);
            return;
        }
        case parq::Type::INT64:
        {
            set_plain_int64_decoder(/*allow_datetime_and_ipv4=*/ true);
            return;
        }
        case parq::Type::INT96:
        {
            out_inferred_type = make_intrusive<DataTypeDateTime64>(9, "UTC");
            auto converter = std::make_shared<Int96Converter>();
            converter->overflow_behavior = options.format.date_time_overflow_behavior;
            /// Decode at the requested precision; the rounding must match the cast to the requested type that follows.
            const auto * dt64_hint = type_hint ? typeid_cast<const DataTypeDateTime64 *>(type_hint.get()) : nullptr;
            if (dt64_hint && dt64_hint->getScale() < 9)
            {
                converter->scale = dt64_hint->getScale();
                out_decoded_type = make_intrusive<DataTypeDateTime64>(converter->scale, "UTC");
            }
            else if (type_hint && WhichDataType(type_hint->getTypeId()).isDate32())
            {
                converter->scale = 0;
                converter->round_down = true;
                out_decoded_type = make_intrusive<DataTypeDateTime64>(0, "UTC");
            }
            out_decoder.fixed_size_converter = std::move(converter);
            /// (Leaving allow_stats == false because INT96 sort order is undefined.)
            return;
        }
        case parq::Type::FLOAT:
        {
            out_inferred_type = make_intrusive<DataTypeFloat32>();
            auto converter = std::make_shared<FloatConverter<float>>();
            allow_float_stats(converter->input_size);
            out_decoder.fixed_size_converter = std::move(converter);
            return;
        }
        case parq::Type::DOUBLE:
        {
            out_inferred_type = make_intrusive<DataTypeFloat64>();
            auto converter = std::make_shared<FloatConverter<double>>();
            allow_float_stats(converter->input_size);
            out_decoder.fixed_size_converter = std::move(converter);
            return;
        }
        case parq::Type::BYTE_ARRAY:
        {
            out_inferred_type = make_intrusive<DataTypeString>();
            auto converter = std::make_shared<TrivialStringConverter>();
            /// The sort order of the geospatial logical types is undefined, their min/max must be ignored.
            out_decoder.allow_stats = is_output_type_string() && !is_geospatial_logical_type;
            out_decoder.string_converter = std::move(converter);

            if ((logical.__isset.JSON || converted == CONV::JSON) && options.format.parquet.enable_json_parsing)
            {
                /// Just output ColumnString and leave json parsing to castColumn.
                /// Alternatively, we could add a custom StringConverter to avoid copying the strings.
                out_decoded_type = std::move(out_inferred_type);
                out_inferred_type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
            }
            /// The json block above reassigns the inferred type, so this must be read after it.
            out_decoder.allow_hash_filters = is_output_type_string();
            return;
        }
        case parq::Type::FIXED_LEN_BYTE_ARRAY:
        {
            if (type_hint)
            {
                WhichDataType which(type_hint->getTypeId());

                /// Handle explicit UUID type hint (e.g. SELECT x::UUID)
                if (which.isUUID() && element.type_length == 16)
                {
                    out_inferred_type = type_hint;
                    out_decoder.fixed_size_converter = std::make_shared<UUIDConverter>();
                    /// (Leaving allow_stats == false: see the `UUID` logical type branch above.)
                    /// The same 16 bytes as an annotated `UUID`, so the same hashing applies.
                    out_decoder.allow_hash_filters = true;
                    return;
                }

                /// Legacy ClickHouse binary formats for [U]Int128 and [U]Int256, and the only one for [U]Int512.
                /// These are written as FIXED_LEN_BYTE_ARRAY(16/32/64) but without logical types.
                if (which.isInteger() && !which.isNativeInteger() &&
                    type_hint->getSizeOfValueInMemory() == size_t(element.type_length))
                {
                    out_inferred_type = type_hint;
                }
            }

            /// Automatic Inference: If no hint is provided, but the Parquet
            /// file metadata explicitly flags this column as a UUID.
            if (logical.__isset.UUID && element.type_length == 16)
            {
                out_inferred_type = make_intrusive<DataTypeUUID>();
                out_decoder.fixed_size_converter = std::make_shared<UUIDConverter>();
                /// (Leaving allow_stats == false: see the `UUID` logical type branch above.)
                return;
            }

            std::shared_ptr<FixedSizeConverter> converter;
            if (out_inferred_type)
            {
                converter = std::make_shared<NumberConverter>();
            }
            else
            {
                /// Default Fallback: If it's not a UUID or a BigInt hint, treat it as FixedString.
                out_inferred_type = make_intrusive<DataTypeFixedString>(size_t(element.type_length));
                converter = std::make_shared<FixedStringConverter>();
            }
            converter->input_size = size_t(element.type_length);
            out_decoder.fixed_size_converter = std::move(converter);

            /// Stats are only allowed for FixedString if the output is actually a string.
            out_decoder.allow_stats = WhichDataType(get_output_type_index()).isString();
            /// An `IPv6` holds the same 16 bytes as the `FixedString(16)` the array decodes to.
            out_decoder.allow_hash_filters = WhichDataType(get_output_type_index()).isIPv6()
                && size_t(element.type_length) == sizeof(IPv6);
            return;
        }
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected physical type: {}", thriftToString(element));
}

}
