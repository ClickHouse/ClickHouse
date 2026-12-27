#include <Storages/prepareReadingFromFormat.h>
#include <Analyzer/Identifier.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Processors/QueryPlan/Serialization.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/indexHint.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/IStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/VirtualColumnUtils.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/ConcatProcessor.h>
#include <Processors/ResizeProcessor.h>
#include <QueryPipeline/Pipe.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <base/scope_guard.h>
#include <Common/assert_cast.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/typeid_cast.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/algorithm/string/predicate.hpp>

#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsBool enable_parsing_to_custom_serialization;
}

namespace
{

void addRequiredColumnsToHeader(Block & header, const ActionsDAG & dag)
{
    for (const auto & col : dag.getRequiredColumns())
    {
        if (header.has(col.name))
            continue;

        header.insert({col.type, col.name});
    }
}

bool canExtractColumnFromFormatHeader(const Block & format_header, const NameAndTypePair & column)
{
    return format_header.has(column.name) || format_header.has(column.getNameInStorage());
}

void addAllActionInputs(Block & header, const Block & header_before_actions, const ActionsDAG & dag)
{
    for (const auto & col : dag.getRequiredColumns())
    {
        if (header.has(col.name))
            continue;

        header.insert(header_before_actions.getByName(col.name));
    }
}

/// `ActionsDAG::updateHeader` removes the inputs of `PREWHERE` that are not its outputs.
/// With `retain_all_inputs` they are kept.
Block applyPrewhereHeaderActions(Block header, const PrewhereInfoPtr & prewhere_info, bool retain_all_inputs)
{
    addRequiredColumnsToHeader(header, prewhere_info->prewhere_actions);
    const Block header_before_actions = header;
    header = SourceStepWithFilter::applyPrewhereActions(std::move(header), nullptr, prewhere_info);
    if (retain_all_inputs)
        addAllActionInputs(header, header_before_actions, prewhere_info->prewhere_actions);

    return header;
}

void addInternalFilterInputColumns(Block & filter_input_header, const Block & format_header, const ActionsDAG & dag)
{
    for (const auto & col : dag.getRequiredColumns())
    {
        if (format_header.has(col.name) || filter_input_header.has(col.name))
            continue;

        filter_input_header.insert({col.type, col.name});
    }
}

void addRetainedFilterOutputs(
    NamesAndTypesList & requested_columns,
    const Block & format_header,
    const ActionsDAG & dag,
    const std::optional<String> & removed_output_name)
{
    for (const auto * output : dag.getOutputs())
    {
        if (removed_output_name && output->result_name == *removed_output_name)
            continue;
        if (requested_columns.contains(output->result_name))
            continue;

        const auto & column = format_header.getByName(output->result_name);
        requested_columns.emplace_back(column.name, column.type);
    }
}

Block buildSourceHeader(
    const NamesAndTypesList & requested_columns,
    const NamesAndTypesList & hive_partition_columns,
    const NamesAndTypesList & requested_virtual_columns)
{
    Block source_header;
    for (const auto & column : requested_columns)
        source_header.insert({column.type->createColumn(), column.type, column.name});
    for (const auto & column : hive_partition_columns)
        source_header.insert({column.type->createColumn(), column.type, column.name});
    for (const auto & column : requested_virtual_columns)
        source_header.insert({column.type->createColumn(), column.type, column.name});
    return source_header;
}

ColumnsDescription buildColumnsDescriptionAfterPrewhere(const ReadFromFormatInfo & info, const Block & format_header)
{
    ColumnsDescription result;
    /// Columns read from the file keep the order of `info.columns_description`, the table's.
    for (const auto & column : info.columns_description)
        if (info.format_header.has(column.name) && format_header.has(column.name))
            result.add(column);
    /// Columns produced by the prewhere expression.
    for (const auto & col : format_header)
        if (!info.format_header.has(col.name))
            result.add(ColumnDescription(col.name, col.type));
    return result;
}

bool usesFunctionNotBuiltIn(const IAST & ast, const ContextPtr & context)
{
    if (const auto * function = ast.as<ASTFunction>(); function && !isASTLambdaFunction(*function))
    {
        if (!FunctionFactory::instance().hasNameOrAlias(function->name) || UserDefinedSQLFunctionFactory::instance().has(function->name))
            return true;
        /// A higher-order function takes a SQL UDF by its bare name as the first of at least two arguments: `arrayMap(f, arr)`.
        if (function->arguments && function->arguments->children.size() >= 2)
        {
            const auto * identifier = function->arguments->children[0]->as<ASTIdentifier>();
            if (identifier && !identifier->compound() && UserDefinedSQLFunctionFactory::instance().has(identifier->name()))
            {
                auto resolver = FunctionFactory::instance().tryGet(function->name, context);
                if (resolver && resolver->isHigherOrderFunction())
                    return true;
            }
        }
    }
    return std::ranges::any_of(ast.children, [&](const ASTPtr & child) { return usesFunctionNotBuiltIn(*child, context); });
}

bool isSameOrNestedColumn(const String & lhs, const String & rhs)
{
    auto is_nested_in = [](const String & name, const String & parent)
    { return name.size() > parent.size() && name.starts_with(parent) && name[parent.size()] == '.'; };
    return lhs == rhs || is_nested_in(lhs, rhs) || is_nested_in(rhs, lhs);
}

void setMapColumnsReadByOneSide(ReadFromFormatInfo & info, const ColumnsDescription & columns)
{
    std::unordered_map<String, std::optional<String>> side_of_map;
    for (const auto & column : info.requested_columns)
    {
        if (!isMap(column.getTypeInStorage()))
            continue;
        std::optional<String> side;
        if (column.isSubcolumn() && (column.getSubcolumnName() == "keys" || column.getSubcolumnName() == "values"))
            side = column.getSubcolumnName();
        auto [it, inserted] = side_of_map.try_emplace(column.getNameInStorage(), side);
        if (!inserted && it->second != side)
            it->second.reset();
    }

    for (const auto & [name, side] : side_of_map)
    {
        if (!side || !info.format_header.has(name))
            continue;

        /// `AddingDefaultsTransform` evaluates the default of a column missing in a file from the columns read.
        bool read_by_default = false;
        for (const auto & [_, column_default] : columns.getDefaults())
        {
            if (!column_default.expression)
                continue;
            RequiredSourceColumnsVisitor::Data columns_context;
            auto expression = column_default.expression->clone();
            RequiredSourceColumnsVisitor(columns_context).visit(expression);
            for (const auto & input : columns_context.requiredColumns())
                read_by_default |= isSameOrNestedColumn(name, input);
        }
        if (read_by_default)
            continue;

        if (*side == "keys")
            info.map_columns_read_by_keys.insert(name);
        else
            info.map_columns_read_by_values.insert(name);
    }
}

}

ReadFromFormatInfo prepareReadingFromFormat(
    const Strings & requested_columns,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context,
    bool supports_subset_of_columns,
    bool supports_tuple_elements,
    const PrepareReadingFromFormatHiveParams & hive_parameters)
{
    const NamesAndTypesList & columns_in_data_file =
        hive_parameters.file_columns.empty() ? storage_snapshot->metadata->getColumns().getAllPhysical() : hive_parameters.file_columns;
    ReadFromFormatInfo info;
    /// Collect requested virtual columns and remove them from requested columns.
    Strings columns_to_read;
    for (const auto & column_name : requested_columns)
    {
        if (auto virtual_column = storage_snapshot->metadata->virtuals.tryGet(column_name, VirtualsKind::All, VirtualsMaterializationPlace::Reader))
        {
            info.requested_virtual_columns.emplace_back(std::move(*virtual_column));
        }
        else if (auto it = hive_parameters.hive_partition_columns_to_read_from_file_path_map.find(column_name);
                 it != hive_parameters.hive_partition_columns_to_read_from_file_path_map.end())
        {
            info.hive_partition_columns_to_read_from_file_path.emplace_back(it->first, it->second);
        }
        else
            columns_to_read.push_back(column_name);
    }

    info.source_header = storage_snapshot->getSampleBlockForColumns(columns_to_read);

    /// Create header for Source that will contain all requested columns including hive columns (which should be part of the schema) and virtual at the end
    /// (because they will be added to the chunk after reading regular columns).
    /// The order is important, hive partition columns must be added before virtual columns because they are part of the schema
    for (const auto & column_from_file_path : info.hive_partition_columns_to_read_from_file_path)
        info.source_header.insert({column_from_file_path.type->createColumn(), column_from_file_path.type, column_from_file_path.name});

    for (const auto & requested_virtual_column : info.requested_virtual_columns)
        info.source_header.insert({requested_virtual_column.type->createColumn(), requested_virtual_column.type, requested_virtual_column.name});

    /// Set requested columns that should be read from data.
    info.requested_columns = storage_snapshot->getColumnsByNames(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), columns_to_read);

    if (supports_subset_of_columns)
    {
        if (supports_tuple_elements)
        {
            columns_to_read = filterTupleColumnsToRead(info.requested_columns, &storage_snapshot->metadata->getColumns());
        }
        else if (!columns_to_read.empty())
        {
            /// We need to replace all subcolumns with their nested columns (e.g `a.b`, `a.b.c`, `x.y` -> `a`, `x`),
            /// because most formats cannot extract subcolumns on their own.
            /// All requested subcolumns will be extracted after reading.
            std::unordered_set<String> columns_to_read_set;
            /// Save original order of columns.
            std::vector<String> new_columns_to_read;
            for (const auto & column_to_read : info.requested_columns)
            {
                auto name = column_to_read.getNameInStorage();
                if (!columns_to_read_set.contains(name))
                {
                    columns_to_read_set.insert(name);
                    new_columns_to_read.push_back(name);
                }
            }
            columns_to_read = std::move(new_columns_to_read);
        }

        /// If only virtual or hive partition columns were requested, just read the smallest column.
        /// Prefer a non-partition column: partition columns are dropped from the format header below.
        if (columns_to_read.empty())
        {
            NamesAndTypesList candidates;
            for (const auto & column : columns_in_data_file)
                if (!hive_parameters.hive_partition_columns_to_read_from_file_path_map.contains(column.name))
                    candidates.push_back(column);
            columns_to_read.push_back(ExpressionActions::getSmallestColumn(candidates.empty() ? columns_in_data_file : candidates).name);
        }

        info.columns_description = storage_snapshot->getDescriptionForColumns(columns_to_read);
    }
    else
    {
        /// If format doesn't support reading subset of columns, read all columns.
        /// Requested columns/subcolumns will be extracted after reading.
        info.columns_description = storage_snapshot->getDescriptionForColumns(columns_in_data_file.getNames());

        /// Unrequested columns are dropped after reading: keep only the defaults of requested columns and of the columns they read.
        NameSet needed;
        Names to_visit;
        for (const auto & column : info.requested_columns)
            if (needed.insert(column.getNameInStorage()).second)
                to_visit.push_back(column.getNameInStorage());
        while (!to_visit.empty())
        {
            auto column_default = info.columns_description.getDefault(to_visit.back());
            to_visit.pop_back();
            if (!column_default)
                continue;
            RequiredSourceColumnsVisitor::Data columns_context;
            auto expression = column_default->expression->clone();
            RequiredSourceColumnsVisitor(columns_context).visit(expression);
            for (const auto & input : columns_context.requiredColumns())
                if (auto column = storage_snapshot->metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, input))
                    if (needed.insert(column->getNameInStorage()).second)
                        to_visit.push_back(column->getNameInStorage());
        }
        for (const auto & column : columns_in_data_file)
            if (!needed.contains(column.name) && info.columns_description.hasDefault(column.name))
                info.columns_description.modify(column.name, [](ColumnDescription & description) { description.default_desc = {}; });
    }

    /// Create header for InputFormat with columns that will be read from the data.
    for (const auto & column : info.columns_description)
    {
        /// Never read hive partition columns from the data file. This fixes https://github.com/ClickHouse/ClickHouse/issues/87515
        if (!hive_parameters.hive_partition_columns_to_read_from_file_path_map.contains(column.name))
            info.format_header.insert(ColumnWithTypeAndName{column.type, column.name});
    }

    /// A structure of only hive partition columns: read them, an empty header yields no rows.
    if (info.format_header.columns() == 0)
        for (const auto & column : info.columns_description)
            info.format_header.insert(ColumnWithTypeAndName{column.type, column.name});

    NameSet unread_columns_read_by_defaults;
    for (const auto & [_, column_default] : info.columns_description.getDefaults())
    {
        if (!column_default.expression)
            continue;
        RequiredSourceColumnsVisitor::Data columns_context;
        auto expression = column_default.expression->clone();
        RequiredSourceColumnsVisitor(columns_context).visit(expression);
        for (const auto & input : columns_context.requiredColumns())
        {
            auto column = storage_snapshot->metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, input);
            if (!column)
                continue;
            const auto name = column->getNameInStorage();
            if (info.format_header.has(name))
                continue;
            auto it = hive_parameters.hive_partition_columns_to_read_from_file_path_map.find(name);
            if (it == hive_parameters.hive_partition_columns_to_read_from_file_path_map.end())
                unread_columns_read_by_defaults.insert(name);
            else if (!info.hive_partition_columns_read_by_defaults.contains(name))
                info.hive_partition_columns_read_by_defaults.emplace_back(name, it->second);
        }
    }
    /// Among the read columns, an unread column `k.null` would resolve to a subcolumn of the Hive column `k`.
    info.hive_partition_columns_read_by_defaults.remove_if([&](const NameAndTypePair & hive_column)
    {
        return std::ranges::any_of(unread_columns_read_by_defaults, [&](const String & name)
        {
            return name.starts_with(hive_column.name + ".")
                && hive_column.type->tryGetSubcolumnType(std::string_view(name).substr(hive_column.name.size() + 1));
        });
    });

    info.serialization_hints = getSerializationHintsForFileLikeStorage(storage_snapshot->metadata, context);

    if (supports_subset_of_columns && supports_tuple_elements)
        setMapColumnsReadByOneSide(info, storage_snapshot->metadata->getColumns());

    return info;
}

Names filterTupleColumnsToRead(NamesAndTypesList & requested_columns, const ColumnsDescription * storage_columns)
{
    /// Format can read tuple element subcolumns, e.g. `t.x` or `t.a.x`.
    /// Some formats can also read fixed `JSON` / `Dynamic` subcolumns directly.
    /// But we still need to do some processing on the set of requested columns:
    ///  * If a subcolumn isn't one of these supported cases, request the whole parent column.
    ///  * Don't request tuple element if the whole tuple is also requested.
    ///    E.g. `SELECT t, t.x` should just read `t`.

    struct SubcolumnInfo
    {
        ISerialization::SubstreamPath path;
        String name;
        String name_in_storage;
        DataTypePtr type;
        DataTypePtr type_in_storage;
        bool is_duplicate = false;
    };

    std::vector<SubcolumnInfo> columns_info(requested_columns.size());
    std::unordered_map<String, size_t> parent_read_by_storage_name;
    size_t idx = 0;
    for (const auto & column_to_read : requested_columns)
    {
        SCOPE_EXIT({ ++idx; });

        /// Suppose column `t.a.b.c` was requested, and `t` and `t.a` are tuples,
        /// but `t.a.b` is an Object (with dynamic subcolumn `c`). We want to read `t.a.b`.
        /// So, we're looking for the longest prefix of the requested path that consists
        /// only of tuple element accesses. In this example we want path = {a, b}.
        /// (Note that `t.a.b.c` will not be listed by enumerateStreams because `c`
        ///  is a dynamic subcolumn.)
        auto & column_info = columns_info[idx];
        column_info.name_in_storage = column_to_read.getNameInStorage();
        column_info.type = column_to_read.getTypeInStorage();
        column_info.type_in_storage = column_to_read.getTypeInStorage();

        if (column_to_read.isSubcolumn())
        {
            /// Element names may contain dots, so an element whose name prefixes the subcolumn name need not be on its path.
            /// Follow the substreams of the subcolumn the name resolves to, as getColumnFromBlock does.
            auto type = column_to_read.getTypeInStorage();
            auto resolved = type->hasCustomName() ? std::nullopt : type->tryGetSubcolumnInfo(column_to_read.getSubcolumnName());
            if (resolved)
            {
                const auto & resolved_path = resolved->substreams_path;
                auto data = ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type);

                ISerialization::StreamCallback callback_with_data = [&](const auto & subpath)
                {
                    DataTypePtr step_type = type;
                    for (size_t i = 0; i < subpath.size() && i < resolved_path.size(); ++i)
                    {
                        if (subpath[i].type != resolved_path[i].type || subpath[i].name_of_substream != resolved_path[i].name_of_substream)
                            break;

                        /// Allow `a.x` where `a` is array of tuples. A `Map` is serialized as `Array(Tuple(keys, values))`,
                        /// but `keys` and `values` are not tuple elements, so the whole map is read.
                        if (subpath[i].type == ISerialization::Substream::ArrayElements)
                        {
                            const auto * array_type = typeid_cast<const DataTypeArray *>(step_type.get());
                            if (!array_type)
                                break;
                            step_type = array_type->getNestedType();
                            continue;
                        }

                        if (subpath[i].type != ISerialization::Substream::TupleElement)
                            break;
                        step_type = subpath[i].data.type;

                        /// Do not stop at an element of a type with a custom name (e.g. `Point`).
                        if (subpath[i].data.type->hasCustomName())
                            continue;

                        if (i + 1 > column_info.path.size())
                            column_info.path.assign(subpath.begin(), subpath.begin() + i + 1);
                    }
                };

                ISerialization::EnumerateStreamsSettings settings;
                settings.position_independent_encoding = false;
                settings.enumerate_dynamic_streams = false;
                data.serialization->enumerateStreams(settings, callback_with_data, data);
            }

            if (!column_info.path.empty())
                column_info.type = ISerialization::createFromPath(column_info.path, column_info.path.size()).type;
            else if (const auto * object_type = typeid_cast<const DataTypeObject *>(column_to_read.getTypeInStorage().get());
                     object_type && storage_columns)
            {
                /// A declared path is read directly only for a caller that passes the table columns: other callers
                /// (e.g. `DeltaLake`, which maps the names in storage to the physical columns of its schema) expect
                /// a name in storage to be a stored column.
                /// When the parent column has a default expression, read the whole column, so that the default is
                /// applied to it when it is missing from the file, and extract the path afterwards.
                const auto * column_in_storage = storage_columns->tryGet(column_info.name_in_storage);
                const bool parent_has_default = column_in_storage && column_in_storage->default_desc.expression;
                if (!parent_has_default && object_type->getTypedPaths().contains(column_to_read.getSubcolumnName()))
                    column_info.name = column_to_read.name;
            }
        }

        if (column_info.name.empty())
            column_info.name = column_info.name_in_storage;

        if (!column_info.path.empty())
        {
            column_info.name += '.';
            column_info.name += ISerialization::getSubcolumnNameForStream(column_info.path);
        }

        if (column_info.name == column_info.name_in_storage)
            parent_read_by_storage_name.emplace(column_info.name_in_storage, idx);
    }

    for (auto & column_info : columns_info)
    {
        auto it = parent_read_by_storage_name.find(column_info.name_in_storage);
        if (it == parent_read_by_storage_name.end() || column_info.name == column_info.name_in_storage)
            continue;

        column_info.path.clear();
        column_info.name = column_info.name_in_storage;
        column_info.type = column_info.type_in_storage;
    }

    std::unordered_map<String, size_t> name_to_idx;
    for (idx = 0; idx < columns_info.size(); ++idx)
    {
        auto & column_info = columns_info[idx];
        bool emplaced = name_to_idx.emplace(column_info.name, idx).second;
        column_info.is_duplicate = !emplaced;
    }

    std::vector<String> new_columns_to_read;
    idx = 0;
    for (auto & column_to_read : requested_columns)
    {
        SCOPE_EXIT({ ++idx; });

        /// Check if any ancestor subcolumn is requested.
        /// (This is why we iterate over requested_columns twice: first to form name_to_idx,
        ///  then to check this. E.g. consider `SELECT t.x, t.y, t`.)
        bool ancestor_requested = false;
        const auto & column_info = columns_info[idx];
        for (size_t prefix_len = 0; prefix_len < column_info.path.size(); ++prefix_len)
        {
            String ancestor_name = column_to_read.getNameInStorage();
            if (prefix_len)
            {
                ancestor_name += '.';
                ancestor_name += ISerialization::getSubcolumnNameForStream(column_info.path, prefix_len);
            }
            auto it = name_to_idx.find(ancestor_name);
            if (it != name_to_idx.end())
            {
                const auto & ancestor_info = columns_info[it->second];
                const auto & ancestor_type_in_storage = ancestor_name == column_to_read.name ? column_to_read.type : ancestor_info.type;
                column_to_read.setDelimiterAndTypeInStorage(ancestor_name, ancestor_type_in_storage);
                ancestor_requested = true;
                break;
            }
        }
        if (ancestor_requested)
            continue;

        const auto & type_in_storage = column_info.name == column_to_read.name ? column_to_read.type : column_info.type;
        column_to_read.setDelimiterAndTypeInStorage(column_info.name, type_in_storage);
        if (!column_info.is_duplicate)
            new_columns_to_read.push_back(column_info.name);
    }
    return new_columns_to_read;

    /// (Not checking columns_to_read.empty() in this case, assuming that formats with
    ///  supports_tuple_elements also support empty list of columns.)
}

NameSet getSupportedPrewhereColumnsForFormat(
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context,
    const String & format_name,
    const std::optional<FormatSettings> & format_settings,
    const NamesAndTypesList & exclude)
{
    NameSet names = metadata_snapshot->getColumnsWithoutDefaultExpressions(exclude);

    /// Direct subcolumn reads in the file-like `PREWHERE` path are currently a `Parquet` reader feature.
    if (!boost::iequals(format_name, "Parquet")
        || !FormatFactory::instance().checkIfFormatSupportsPrewhere(format_name, context, format_settings))
        return names;

    const auto exclude_map = exclude.getNameToTypeMap();
    const auto columns_with_subcolumns = metadata_snapshot->columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns());
    for (const auto & column : columns_with_subcolumns)
    {
        if (!column.isSubcolumn())
            continue;

        const auto name_in_storage = column.getNameInStorage();
        const auto * column_in_storage = metadata_snapshot->columns.tryGet(name_in_storage);
        if (!column_in_storage || column_in_storage->default_desc.expression || exclude_map.contains(name_in_storage))
            continue;

        /// The reader cannot read an element of a tuple inside an array (`l.x` of `l Array(Tuple(x ...))`)
        /// together with the whole column, which the query can also read, so such a subcolumn stays in `WHERE`.
        if (auto subcolumn_info = column_in_storage->type->tryGetSubcolumnInfo(column.getSubcolumnName()))
        {
            const auto & path = subcolumn_info->substreams_path;
            if (std::any_of(path.begin(), path.end(), [](const auto & substream) { return substream.type == ISerialization::Substream::ArrayElements; }))
                continue;
        }

        NamesAndTypesList requested_column{column};
        filterTupleColumnsToRead(requested_column, &metadata_snapshot->columns);
        const auto & readable_column = requested_column.front();
        if (readable_column.getNameInStorage() != name_in_storage)
            names.insert(column.name);
    }

    return names;
}

ReadFromFormatInfo updateFormatPrewhereInfo(const ReadFromFormatInfo & info, const PrewhereInfoPtr & prewhere_info)
{
    chassert(prewhere_info);

    if (info.prewhere_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "updateFormatPrewhereInfo called more than once");

    ReadFromFormatInfo new_info = info;
    new_info.prewhere_info = prewhere_info;

    /// `ActionsDAG::updateHeader` removes columns used as inputs unless they are outputs.
    /// The inputs that are only used by `PREWHERE` go into `format_filter_input_header`.
    /// The row-level filter is not applied, see the comment for `ReadFromFormatInfo::prewhere_info`.
    Block format_header = info.format_header;

    /// `Parquet` can defer the whole `PREWHERE` expression until after chunk delivery when it reads a `VARIANT`
    /// subcolumn (see `Parquet::Reader::shouldDeferPrewhereExecution`). Then all its inputs must stay in
    /// `format_header`, because `format_filter_input_header` is not delivered in that chunk. Otherwise an input
    /// used only by `PREWHERE` stays out of `format_header`: the reader then knows that nothing else needs it, and
    /// does not decode it in a row group where `PREWHERE` passes every row.
    /// A declared `JSON` path read directly (e.g. `j.kind`) is no longer a subcolumn after `filterTupleColumnsToRead`,
    /// which makes its full name the name in storage, so any dotted name counts as well. For an ordinary column with
    /// a dot in its name this only keeps the `PREWHERE` inputs in `format_header`.
    NameSet subcolumn_input_names;
    for (const auto & column : info.requested_columns)
        if (column.isSubcolumn() || column.name.contains('.'))
            subcolumn_input_names.insert(column.name);
    const auto prewhere_inputs = prewhere_info->prewhere_actions.getRequiredColumns();
    const bool prewhere_reads_subcolumn = std::ranges::any_of(
        prewhere_inputs, [&](const auto & column) { return subcolumn_input_names.contains(column.name); });
    new_info.format_header = applyPrewhereHeaderActions(
        std::move(format_header), prewhere_info, /*retain_all_inputs=*/ prewhere_reads_subcolumn);

    /// A requested column that `PREWHERE` does not consume is still read after it. If it is a subcolumn that the
    /// format extracts from its whole column, which `PREWHERE` consumes, keep that column.
    NameSet prewhere_input_names;
    for (const auto & column : prewhere_inputs)
        prewhere_input_names.insert(column.name);
    for (const auto & column : info.requested_columns)
    {
        if (prewhere_input_names.contains(column.name) || new_info.format_header.has(column.name))
            continue;
        const String name_in_storage = column.getNameInStorage();
        if (!new_info.format_header.has(name_in_storage) && info.format_header.has(name_in_storage))
            new_info.format_header.insert(info.format_header.getByName(name_in_storage));
    }

    new_info.format_filter_input_header = {};
    addInternalFilterInputColumns(new_info.format_filter_input_header, new_info.format_header, prewhere_info->prewhere_actions);

    const std::optional<String> removed_prewhere_column
        = prewhere_info->remove_prewhere_column ? std::optional<String>{prewhere_info->prewhere_column_name} : std::nullopt;
    new_info.requested_columns = {};
    for (const auto & column : info.requested_columns)
    {
        if (removed_prewhere_column && column.name == *removed_prewhere_column)
            continue;
        if (canExtractColumnFromFormatHeader(new_info.format_header, column))
            new_info.requested_columns.push_back(column);
    }

    addRetainedFilterOutputs(
        new_info.requested_columns,
        new_info.format_header,
        prewhere_info->prewhere_actions,
        removed_prewhere_column);

    new_info.source_header = buildSourceHeader(
        new_info.requested_columns,
        new_info.hive_partition_columns_to_read_from_file_path,
        new_info.requested_virtual_columns);
    new_info.columns_description = buildColumnsDescriptionAfterPrewhere(info, new_info.format_header);

    /// `new_info` is a copy of `info`: recompute the maps that can still be read by one side.
    new_info.map_columns_read_by_keys.clear();
    new_info.map_columns_read_by_values.clear();

    /// `PREWHERE` reads the whole map.
    auto copy_maps_not_read_by_prewhere = [&](const NameSet & maps, NameSet & result)
    {
        for (const auto & map : maps)
        {
            bool read_by_prewhere = false;
            for (const auto & input : prewhere_info->prewhere_actions.getRequiredColumns())
                read_by_prewhere |= isSameOrNestedColumn(map, input.name);
            if (!read_by_prewhere && new_info.format_header.has(map))
                result.insert(map);
        }
    };
    copy_maps_not_read_by_prewhere(info.map_columns_read_by_keys, new_info.map_columns_read_by_keys);
    copy_maps_not_read_by_prewhere(info.map_columns_read_by_values, new_info.map_columns_read_by_values);

    return new_info;
}

namespace
{

/// The PREWHERE inputs that only pass through it. A row policy keeps its inputs in the header, and a `DEFAULT` may read any column.
NameSet getRemovablePrewhereInputs(const ReadFromFormatInfo & info, const FilterDAGInfoPtr & row_level_filter)
{
    NameSet removable;
    if (!info.prewhere_info || row_level_filter || info.columns_description.hasDefaults())
        return removable;

    const auto & prewhere_info = *info.prewhere_info;
    for (const auto * output : prewhere_info.prewhere_actions.getOutputs())
    {
        if (output->type != ActionsDAG::ActionType::INPUT)
            continue;
        /// The PREWHERE column can leave the output only if the format filters by it.
        if (output->result_name == prewhere_info.prewhere_column_name && !prewhere_info.need_filter)
            continue;
        if (!info.format_header.has(output->result_name))
            continue;
        removable.insert(output->result_name);
    }

    for (const auto & column : info.hive_partition_columns_to_read_from_file_path)
        removable.erase(column.name);
    for (const auto & column : info.requested_virtual_columns)
        removable.erase(column.name);

    return removable;
}

}

bool canRemoveUnusedPrewhereInputsFromFormatInfo(const ReadFromFormatInfo & info, const FilterDAGInfoPtr & row_level_filter)
{
    return !getRemovablePrewhereInputs(info, row_level_filter).empty();
}

std::optional<VectorWithMemoryTracking<size_t>> removeUnusedPrewhereInputsFromFormatInfo(
    ReadFromFormatInfo & info, const FilterDAGInfoPtr & row_level_filter, const VectorWithMemoryTracking<size_t> & unneeded_output_positions)
{
    const NameSet removable = getRemovablePrewhereInputs(info, row_level_filter);
    if (removable.empty())
        return std::nullopt;

    NameSet to_remove;
    for (size_t position : unneeded_output_positions)
    {
        const auto & name = info.source_header.getByPosition(position).name;
        if (removable.contains(name))
            to_remove.insert(name);
    }
    if (to_remove.empty())
        return std::nullopt;

    /// Other copies of `info` share the PREWHERE actions.
    auto prewhere_info = std::make_shared<PrewhereInfo>(info.prewhere_info->clone());
    const auto * filter_node = &prewhere_info->prewhere_actions.findInOutputs(prewhere_info->prewhere_column_name);
    if (to_remove.contains(prewhere_info->prewhere_column_name))
        prewhere_info->remove_prewhere_column = true;
    std::erase_if(
        prewhere_info->prewhere_actions.getOutputs(),
        [&](const ActionsDAG::Node * node)
        { return node != filter_node && node->type == ActionsDAG::ActionType::INPUT && to_remove.contains(node->result_name); });

    VectorWithMemoryTracking<size_t> dropped_output_positions;
    dropped_output_positions.reserve(to_remove.size());
    for (size_t position = 0; position < info.source_header.columns(); ++position)
        if (to_remove.contains(info.source_header.getByPosition(position).name))
            dropped_output_positions.push_back(position);

    /// A requested subcolumn is extracted from the column the format returns, `n.null` from `n`.
    NameSet still_read_from_format;
    for (const auto & column : info.requested_columns)
        if (!to_remove.contains(column.name))
            still_read_from_format.insert(column.getNameInStorage());

    for (const auto & name : to_remove)
    {
        info.source_header.erase(name);
        if (still_read_from_format.contains(name))
            continue;
        info.format_header.erase(name);
        if (info.columns_description.has(name))
            info.columns_description.remove(name);
    }
    std::erase_if(info.requested_columns, [&](const NameAndTypePair & column) { return to_remove.contains(column.name); });
    info.prewhere_info = std::move(prewhere_info);

    return dropped_output_positions;
}

SerializationInfoByName getSerializationHintsForFileLikeStorage(const StorageMetadataPtr & metadata_snapshot, const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::enable_parsing_to_custom_serialization])
        return SerializationInfoByName{{}};

    auto insertion_table = context->getInsertionTable();
    if (!insertion_table)
        return SerializationInfoByName{{}};

    auto storage_ptr = DatabaseCatalog::instance().tryGetTable(insertion_table, context);
    if (!storage_ptr)
        return SerializationInfoByName{{}};

    /// Only the hints of the columns with the same types as in `metadata_snapshot` are returned.
    return storage_ptr->getSerializationHints(*metadata_snapshot);
}

bool ReadFromFormatInfo::formatReadsHivePartitionColumns() const
{
    for (const auto & column : hive_partition_columns_to_read_from_file_path)
        if (format_header.has(column.name))
            return true;
    return false;
}

bool ReadFromFormatInfo::formatReturnsColumnsUnchanged(const Block & header) const
{
    /// Virtual columns are appended after the read, and a `DEFAULT` column is recomputed for the values the format
    /// reports as missing.
    for (const auto & column : header)
        if (!formatReturnsColumnUnchanged(column.name, column.type))
            return false;
    return true;
}

bool ReadFromFormatInfo::formatReturnsColumnUnchanged(const String & name, const DataTypePtr & type) const
{
    if (formatReadsHivePartitionColumns())
        return false;

    if (columns_read_under_other_names.contains(name))
        return false;

    const auto * format_column = format_header.findByName(name);
    if (!format_column || !format_column->type->equals(*type))
        return false;

    /// A column with a default expression is recomputed above the format for the values the reader reported as missing.
    return !columns_description.hasDefault(name);
}

bool ReadFromFormatInfo::hasDefaultOfColumnOrParent(const String & name) const
{
    if (columns_description.hasDefault(name))
        return true;
    for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
        if (columns_description.hasDefault(name.substr(0, pos)))
            return true;
    return false;
}

bool ReadFromFormatInfo::defaultsDependOnTheirBlock(const ContextPtr & context) const
{
    if (!columns_description.hasDefaults())
        return false;

    /// The analyzer binds an identifier only to a column whose first name part is one of the identifier's parts.
    const auto physical_columns = columns_description.getAllPhysical();
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<const NameAndTypePair *>> physical_columns_by_first_part;
    for (const auto & physical_column : physical_columns)
        physical_columns_by_first_part[Identifier(physical_column.name).at(0)].push_back(&physical_column);

    for (const auto & column : columns_description)
    {
        if (!column.default_desc.expression)
            continue;

        Block available;
        auto add = [&](const NameAndTypePair & input)
        {
            if (input.name != column.name && !available.has(input.name))
                available.insert({input.type->createColumn(), input.type, input.name});
        };
        const auto & expression = *column.default_desc.expression;
        IdentifierNameSet identifiers;
        expression.collectIdentifierNames(identifiers);
        UnorderedSetWithMemoryTracking<String> parts;
        for (const auto & identifier : identifiers)
            for (const auto & part : Identifier(identifier).getParts())
                parts.insert(part);
        /// A SQL UDF is inlined only by the analyzer here, and its body can read columns no identifier names.
        if (usesFunctionNotBuiltIn(expression, context))
        {
            for (const auto & physical_column : physical_columns)
                add(physical_column);
        }
        else
        {
            for (const auto & part : parts)
                if (auto it = physical_columns_by_first_part.find(part); it != physical_columns_by_first_part.end())
                    for (const auto * physical_column : it->second)
                        add(*physical_column);
        }
        for (const auto & hive_column : hive_partition_columns_read_by_defaults)
            if (!available.has(hive_column.name))
                available.insert({hive_column.type->createColumn(), hive_column.type, hive_column.name});
        /// The analyzer needs a non-empty block; the placeholder must bind no identifier.
        if (!available.columns())
        {
            String placeholder = "_dummy";
            while (columns_description.has(placeholder) || parts.contains(placeholder))
                placeholder = "_" + placeholder;
            available.insert({DataTypeUInt8().createColumn(), make_intrusive<DataTypeUInt8>(), placeholder});
        }

        auto dag = evaluateMissingDefaults(available, {{column.name, column.type}}, columns_description, context, false);
        if (dag && dag->hasNonDeterministicOrStatefulFunctions())
            return true;
    }
    return false;
}

std::shared_ptr<const ActionsDAG> ReadFromFormatInfo::getFormatFilter(const std::shared_ptr<const ActionsDAG> & filter_actions_dag) const
{
    if (!filter_actions_dag
        || (hive_partition_columns_to_read_from_file_path.empty() && requested_virtual_columns.empty() && columns_added_after_format.empty()
            && !columns_description.hasDefaults()))
        return filter_actions_dag;
    if (formatReadsHivePartitionColumns())
        return nullptr;

    /// The format compares its own placeholders for missing values (the type default for a `NULL`) against the filter, but
    /// `AddingDefaultsTransform` replaces them with the `DEFAULT` expression afterwards, so the format could prune rows
    /// that match. Same reasoning as for the top-K threshold in `ReadFromFile`.
    auto is_added_after_format = [&](const String & name)
    {
        return hive_partition_columns_to_read_from_file_path.contains(name) || requested_virtual_columns.contains(name)
            || columns_added_after_format.contains(name) || hasDefaultOfColumnOrParent(name);
    };

    auto reads_added_column = [&](const ActionsDAG::Node * atom)
    {
        std::unordered_set<const ActionsDAG::Node *> visited;
        std::vector<const ActionsDAG::Node *> stack{atom};
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (!visited.insert(node).second)
                continue;
            if (node->type == ActionsDAG::ActionType::INPUT && is_added_after_format(node->result_name))
                return true;
            stack.insert(stack.end(), node->children.begin(), node->children.end());
            /// `indexHint` keeps its arguments in its own DAG, not in `children`, and the format uses them for pruning.
            if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "indexHint")
            {
                const auto & adaptor = assert_cast<const FunctionToFunctionBaseAdaptor &>(*node->function_base);
                for (const auto & inner : assert_cast<const FunctionIndexHint &>(*adaptor.getFunction()).getActions().getNodes())
                    stack.push_back(&inner);
            }
        }
        return false;
    };

    auto atoms = ActionsDAG::extractConjunctionAtoms(filter_actions_dag->getOutputs().at(0));
    ActionsDAG::NodeRawConstPtrs kept;
    for (const auto * atom : atoms)
        if (!reads_added_column(atom))
            kept.push_back(atom);

    if (kept.size() == atoms.size())
        return filter_actions_dag;
    if (kept.empty())
        return nullptr;
    auto dag = ActionsDAG::buildFilterActionsDAG(kept);
    return std::make_shared<const ActionsDAG>(std::move(*dag));
}

bool ReadFromFormatInfo::canSkipDataByStatisticsOf(const ColumnWithTypeAndName & column) const
{
    if (formatReadsHivePartitionColumns())
        return false;
    const auto * format_column = format_header.findByName(column.name);
    if (!format_column || !format_column->type->equals(*column.type) || columns_description.hasDefault(column.name))
        return false;
    WhichDataType which(removeLowCardinalityAndNullable(column.type));
    return which.isNativeInteger() || which.isDate() || which.isDate32() || which.isDecimal();
}

void ReadFromFormatInfo::serialize(IQueryPlanStep::Serialization & ctx) const
{
    source_header.getNamesAndTypesList().writeTextWithNamesInStorage(ctx.out);
    format_header.getNamesAndTypesList().writeTextWithNamesInStorage(ctx.out);
    /// At an older step version the header is not written, so that the bytes are those the peer of an older release reads.
    if (ctx.step_version >= SERIALIZATION_VERSION_WITH_FORMAT_FILTER_INPUT_HEADER)
        format_filter_input_header.getNamesAndTypesList().writeTextWithNamesInStorage(ctx.out);
    else if (!format_filter_input_header.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot serialize the columns read only for filters ({}) at step version {}: all nodes must run the same version",
            format_filter_input_header.dumpNames(), ctx.step_version);
    /// The reader needs only names, types and defaults.
    writeStringBinary(columns_description.toString(/* include_comments = */ false, /* include_codecs = */ false), ctx.out);
    requested_columns.writeTextWithNamesInStorage(ctx.out);
    requested_virtual_columns.writeTextWithNamesInStorage(ctx.out);
    serialization_hints.writeJSON(ctx.out);

    ctx.out << "\n";

    hive_partition_columns_to_read_from_file_path.writeTextWithNamesInStorage(ctx.out);
    /// At an older step version the set is not written: the peer reads it as empty, as before it existed.
    if (ctx.step_version >= SERIALIZATION_VERSION_WITH_COLUMNS_ADDED_AFTER_FORMAT)
    {
        /// Sorted, so that the bytes do not depend on the order of the hash set.
        Names names(columns_added_after_format.begin(), columns_added_after_format.end());
        std::sort(names.begin(), names.end());
        writeVarUInt(names.size(), ctx.out);
        for (const auto & name : names)
            writeStringBinary(name, ctx.out);
    }
    writeBinary(prewhere_info != nullptr, ctx.out);
    if (prewhere_info != nullptr)
        prewhere_info->serialize(ctx);

    ctx.out << "\n";
}

ReadFromFormatInfo ReadFromFormatInfo::deserialize(IQueryPlanStep::Deserialization & ctx)
{
    ReadFromFormatInfo result;

    NamesAndTypesList source_header_names_and_type;
    source_header_names_and_type.readTextWithNamesInStorage(ctx.in);
    for (const auto & name_and_type : source_header_names_and_type)
    {
        ColumnWithTypeAndName elem(name_and_type.type, name_and_type.name);
        result.source_header.insert(elem);
    }

    NamesAndTypesList format_header_names_and_type;
    format_header_names_and_type.readTextWithNamesInStorage(ctx.in);
    for (const auto & name_and_type : format_header_names_and_type)
    {
        ColumnWithTypeAndName elem(name_and_type.type, name_and_type.name);
        result.format_header.insert(elem);
    }

    if (ctx.step_version >= SERIALIZATION_VERSION_WITH_FORMAT_FILTER_INPUT_HEADER)
    {
        NamesAndTypesList format_filter_input_header_names_and_type;
        format_filter_input_header_names_and_type.readTextWithNamesInStorage(ctx.in);
        for (const auto & name_and_type : format_filter_input_header_names_and_type)
        {
            ColumnWithTypeAndName elem(name_and_type.type, name_and_type.name);
            result.format_filter_input_header.insert(elem);
        }
    }

    std::string columns_desc;
    readStringBinary(columns_desc, ctx.in);
    result.columns_description = ColumnsDescription::parse(columns_desc);
    result.requested_columns.readTextWithNamesInStorage(ctx.in);
    result.requested_virtual_columns.readTextWithNamesInStorage(ctx.in);
    std::string json;
    readString(json, ctx.in);
    result.serialization_hints = SerializationInfoByName::readJSONFromString(result.columns_description.getAll(), json);

    ctx.in >> "\n";

    result.hive_partition_columns_to_read_from_file_path.readTextWithNamesInStorage(ctx.in);
    if (ctx.step_version >= SERIALIZATION_VERSION_WITH_COLUMNS_ADDED_AFTER_FORMAT)
    {
        size_t num_columns_added_after_format = 0;
        readVarUInt(num_columns_added_after_format, ctx.in);
        for (size_t i = 0; i < num_columns_added_after_format; ++i)
        {
            String name;
            readStringBinary(name, ctx.in);
            result.columns_added_after_format.insert(std::move(name));
        }
    }
    bool has_prewhere_info = false;
    readBinary(has_prewhere_info, ctx.in);
    if (has_prewhere_info)
        result.prewhere_info = std::make_shared<PrewhereInfo>(PrewhereInfo::deserialize(ctx));

    ctx.in >> "\n";

    return result;
}

Block buildAllowedFilterInputs(
    const StorageSnapshotPtr & storage_snapshot,
    const Block & source_header,
    const PrewhereInfoPtr & prewhere_info,
    const FilterDAGInfoPtr & row_level_filter)
{
    Block base = storage_snapshot->metadata->getSampleBlock();
    for (const auto & col : source_header)
        if (!base.has(col.name))
            base.insert(col);
    return FormatFilterInfo::buildKeyConditionInputs(std::move(base), prewhere_info, row_level_filter);
}

bool formatNeedsEagerKeyConditionSets(const String & format_name)
{
    return boost::iequals(format_name, "Parquet")
        || boost::iequals(format_name, "ORC")
        || boost::iequals(format_name, "Vortex");
}

bool formatSkipsDataByStatistics(const String & format_name, const FormatSettings & format_settings)
{
    return boost::iequals(format_name, "Parquet") && format_settings.parquet.filter_push_down;
}

bool formatSupportsTopKDynamicFilter(const String & format_name, const DataTypePtr & sort_column_type, const FormatSettings & format_settings)
{
    if (boost::iequals(format_name, "Parquet"))
        return true;
    return boost::iequals(format_name, "Vortex") && format_settings.vortex.filter_push_down
        && (isNativeInteger(sort_column_type) || isDateOrDate32OrDateTimeOrDateTime64(sort_column_type) || isString(sort_column_type));
}

void prepareEagerKeyConditionSets(
    const std::shared_ptr<const ActionsDAG> & filter_actions_dag,
    const StorageSnapshotPtr & storage_snapshot,
    const Block & source_header,
    const PrewhereInfoPtr & prewhere_info,
    const FilterDAGInfoPtr & row_level_filter,
    const ContextPtr & context)
{
    if (!filter_actions_dag)
        return;

    auto allowed_inputs = buildAllowedFilterInputs(
        storage_snapshot, source_header, prewhere_info, row_level_filter);
    if (auto split = VirtualColumnUtils::splitFilterDagForAllowedInputs(
            filter_actions_dag->getOutputs().at(0), &allowed_inputs, context,
            /*allow_partial_result=*/ true))
        VirtualColumnUtils::buildSetsForDAGExcludingGlobalIn(*split, context);
}

size_t clampClusterFunctionNumStreams(UInt64 num_streams)
{
    /// 256 * cores is the ceiling max_threads gets in Context::setSetting; reuse it so a *Cluster
    /// read step never reserves/resizes a pipe vector for a pathological user-supplied value.
    return std::min<UInt64>(num_streams, 256 * getNumberOfCPUCoresToUse());
}

void resizeOutputAfterReading(Pipe & pipe, size_t resize_to, bool keep_streams, size_t min_streams_per_group)
{
    const size_t output_ports = pipe.numOutputPorts();
    if (output_ports > 0 && output_ports < resize_to)
        pipe.resize(resize_to);
    else if (output_ports > 1 && !keep_streams)
    {
        /// One processor over many streams contends on its node lock, as for `Pipe::resize`.
        size_t groups = min_streams_per_group ? output_ports / min_streams_per_group : 0;
        if (groups < 2)
            groups = 1;

        pipe.transform([&](const OutputPortRawPtrs & ports)
        {
            const auto & header = pipe.getSharedHeader();
            Processors overflows;
            Processors resizes;
            Processors concats;
            for (size_t g = 0, next = 0; g < groups; ++g)
            {
                const size_t group_size = output_ports / groups + (g < output_ports % groups ? 1 : 0);
                auto resize = std::make_shared<StickyResizeProcessor>(header, group_size);
                auto resize_input = resize->getInputs().begin();
                auto resize_output = resize->getOutputs().begin();
                for (size_t i = 0; i < group_size; ++i, ++next, ++resize_input, ++resize_output)
                {
                    auto overflow = std::make_shared<OverflowProcessor>(header);
                    auto concat = std::make_shared<ConcatProcessor>(header, 2, /* read_ahead = */ false);
                    connect(*ports[next], overflow->getInputs().front());
                    connect(overflow->getOutputs().front(), concat->getInputs().front());
                    connect(overflow->getOutputs().back(), *resize_input);
                    connect(*resize_output, concat->getInputs().back());
                    overflows.emplace_back(std::move(overflow));
                    concats.emplace_back(std::move(concat));
                }
                resizes.emplace_back(std::move(resize));
            }

            Processors processors = std::move(overflows);
            processors.insert(processors.end(), resizes.begin(), resizes.end());
            processors.insert(processors.end(), concats.begin(), concats.end());
            return processors;
        });
    }
}

std::optional<ReadFromFormatInfo> splitLazilyReadColumnsFromFormatInfo(ReadFromFormatInfo & info, const NameSet & required_names)
{
    /// Columns that the PREWHERE needs as inputs must stay in the main read because filtering
    /// happens there. The inputs of the row-level filter must be in `required_names`: it is not
    /// part of `info`, but the source applies it in the main read as well.
    NameSet columns_to_keep = required_names;
    if (info.prewhere_info)
        for (const auto & column : info.prewhere_info->prewhere_actions.getRequiredColumns())
            columns_to_keep.insert(column.name);

    /// `updateFormatPrewhereInfo` preserves filter outputs that are used by the rest of the
    /// query in `source_header` and `requested_columns`. They are produced by the filter DAG,
    /// not read from the format, so a lazy reread cannot reconstruct them without replaying the
    /// filter. Keep them on the main branch together with the filter itself.
    auto keep_filter_outputs = [&](const ActionsDAG & actions)
    {
        for (const auto * output : actions.getOutputs())
            if (output->type != ActionsDAG::ActionType::INPUT)
                columns_to_keep.insert(output->result_name);
    };
    if (info.prewhere_info)
        keep_filter_outputs(info.prewhere_info->prewhere_actions);

    /// Hive partition columns are parsed from the file path, reading them is cheap; keep them.
    for (const auto & column : info.hive_partition_columns_to_read_from_file_path)
        columns_to_keep.insert(column.name);

    /// Virtual columns are cheap as well.
    for (const auto & column : info.requested_virtual_columns)
        columns_to_keep.insert(column.name);

    NameSet requested_from_format;
    for (const auto & column : info.requested_columns)
        requested_from_format.insert(column.name);

    NameSet source_header_names;
    for (const auto & column : info.source_header)
        source_header_names.insert(column.name);

    /// `AddingDefaultsTransform` runs independently inside every branch (see
    /// `StorageObjectStorageSource::createReader` and `StorageFileSource::generate`): for a column
    /// that a file does not contain it evaluates the column's `DEFAULT` expression over the columns
    /// of that branch alone. An input of the expression that the branch does not read is not an
    /// error - it is substituted with the type's default value (see `defaultRequiredExpressions`),
    /// so splitting a defaulted column away from the inputs of its expression would silently
    /// compute it from zeros instead of the row's real values, and with the defaulted column in the
    /// sort key the `LIMIT` would then pick the wrong rows. A defaulted column and the transitive
    /// inputs of its expression must therefore always land on the same branch.
    ///
    /// That does not have to be the main branch: a defaulted column that nothing needs before the
    /// `LIMIT` moves to the lazy branch whenever every input of its expression is deferred with it,
    /// and its expression is then evaluated there over just the surviving rows. Only a defaulted
    /// column that stays on the main branch - one something needs before the `LIMIT`, or one whose
    /// expression consumes an input the lazy branch would not see (an input pinned to the main
    /// branch, or one the format does not read at all) - pins the inputs of its expression to the
    /// main branch. The last rule feeds itself (pinning an input can strand another default's
    /// expression), so iterate to a fixpoint.
    ///
    /// A hive partition column is such a format-unread input: only the main branch's `AddingDefaultsTransform` gets it
    /// from the file path, so a defaulted column whose expression reads one stays on the main branch.
    ///
    /// Only the defaults that this query can actually evaluate matter: `AddingDefaultsTransform`
    /// applies a default expression solely for a column present in the block of its own branch
    /// (`res.has(col_name)`), so a defaulted column that the query does not read at all imposes no
    /// dependency and must not pin its inputs to the main branch - otherwise a schema with unused
    /// `DEFAULT` / `ALIAS` columns would lose the I/O savings for no reason.
    const auto & column_defaults = info.columns_description.getDefaults();

    /// The names in `source_header` / `requested_columns` are query-level and can be subcolumns
    /// (`j.user.name`), while `column_defaults` and the identifiers inside default expressions are
    /// storage-level (`j`, `a`). The dependency analysis therefore runs on storage-level names:
    /// a subcolumn seeds and pins through its storage parent, and a pinned parent keeps all of its
    /// subcolumns on the main branch (the format reads a subcolumn as its whole parent column, so
    /// `AddingDefaultsTransform` evaluates the parent's expression in every branch that reads any
    /// subcolumn of it).
    std::unordered_map<String, String> storage_name_of;
    for (const auto & column : info.requested_columns)
        storage_name_of[column.name] = column.getNameInStorage();
    auto to_storage_name = [&](const String & name)
    {
        auto it = storage_name_of.find(name);
        return it == storage_name_of.end() ? name : it->second;
    };
    /// `columns_to_keep` accumulates both query-level names and storage-level names (the latter
    /// from the default analysis), so a column is pinned to the main branch when either itself or
    /// its storage parent is.
    auto is_kept = [&](const String & name)
    {
        return columns_to_keep.contains(name) || columns_to_keep.contains(to_storage_name(name));
    };

    /// A filter can keep one subcolumn on the main pass while a sibling is still deferred. Keep
    /// the query-level set above for splitting `source_header`, but also retain the physical
    /// parent in `format_header`: formats such as Parquet read JSON and dynamic subcolumns through
    /// their parent column.
    NameSet columns_to_keep_in_format_header;
    for (const auto & column : info.requested_columns)
        if (columns_to_keep.contains(column.name))
            columns_to_keep_in_format_header.insert(column.getNameInStorage());

    NameSet names_in_default_expressions;
    std::vector<String> names_to_visit;
    auto seed_defaulted_column = [&](const String & name)
    {
        const String storage_name = to_storage_name(name);
        if (column_defaults.contains(storage_name) && names_in_default_expressions.insert(storage_name).second)
            names_to_visit.push_back(storage_name);
    };
    auto default_expression_inputs = [&](const String & name)
    {
        RequiredSourceColumnsVisitor::Data columns_context;
        auto expression = column_defaults.at(name).expression->clone();
        RequiredSourceColumnsVisitor(columns_context).visit(expression);
        return columns_context.requiredColumns();
    };
    for (const auto & column : info.source_header)
        if (columns_to_keep.contains(column.name))
            seed_defaulted_column(column.name);
    /// A defaulted column consumed only by the PREWHERE is stripped from `info.source_header` by
    /// `updateFormatPrewhereInfo`, but the main branch still reads it and `AddingDefaultsTransform`
    /// evaluates its expression there before the filter runs - so it pins the inputs of its
    /// expression to the main branch just like a visible column.
    if (info.prewhere_info)
        for (const auto & column : info.prewhere_info->prewhere_actions.getRequiredColumns())
            seed_defaulted_column(column.name);
    bool pinned_more = true;
    while (pinned_more)
    {
        while (!names_to_visit.empty())
        {
            const String name = names_to_visit.back();
            names_to_visit.pop_back();

            if (!column_defaults.contains(name))
                continue;

            for (const auto & required_name : default_expression_inputs(name))
                if (names_in_default_expressions.insert(required_name).second)
                    names_to_visit.push_back(required_name);
        }
        columns_to_keep.insert(names_in_default_expressions.begin(), names_in_default_expressions.end());

        /// Pin every still-deferred defaulted column whose expression has an input the lazy
        /// branch would not read the real value of.
        pinned_more = false;
        for (const auto & column : info.source_header)
        {
            const String storage_name = to_storage_name(column.name);
            if (is_kept(column.name) || !column_defaults.contains(storage_name))
                continue;

            for (const auto & input : default_expression_inputs(storage_name))
            {
                /// The lazy branch sees the real value of the input only when the input is a whole
                /// requested column (a subcolumn is read as its parent, which the expression does
                /// not reference) that is deferred as well.
                const bool input_is_deferred_too = source_header_names.contains(input)
                    && requested_from_format.contains(input)
                    && to_storage_name(input) == input
                    && !is_kept(input);
                if (!input_is_deferred_too)
                {
                    seed_defaulted_column(column.name);
                    pinned_more = true;
                    break;
                }
            }
        }
    }

    /// Defer the physical columns that the format reads and nothing needs before the LIMIT.
    NameSet lazy_names;
    Block lazy_source_header;
    for (const auto & column : info.source_header)
    {
        if (!is_kept(column.name) && requested_from_format.contains(column.name))
        {
            lazy_names.insert(column.name);
            lazy_source_header.insert(column);
        }
    }

    if (!lazy_source_header.columns())
        return {};

    /// The info for the lazy read: only the deferred columns, no virtual columns, no filters.
    ReadFromFormatInfo lazy_info;
    lazy_info.source_header = lazy_source_header;
    lazy_info.columns_description = info.columns_description;
    lazy_info.serialization_hints = info.serialization_hints;
    for (const auto & column : info.requested_columns)
        if (lazy_names.contains(column.name))
            lazy_info.requested_columns.push_back(column);

    /// The format reads a requested subcolumn (e.g. `json.some.path`) as its whole parent column;
    /// the subcolumn is extracted afterwards by `ExtractColumnsTransform`. `format_header` therefore
    /// contains the parent's name, not the subcolumn's, so split it by the storage-level names each
    /// branch needs: the parent of a deferred subcolumn goes to the lazy branch, and it stays in the
    /// main branch as well when something there still needs it (a requested column of its own name,
    /// another subcolumn of the same parent, or any column pinned by `columns_to_keep`).
    NameSet lazy_format_names;
    for (const auto & column : lazy_info.requested_columns)
        lazy_format_names.insert(column.getNameInStorage());

    NameSet main_format_names;
    for (const auto & column : info.requested_columns)
        if (!lazy_names.contains(column.name))
            main_format_names.insert(column.getNameInStorage());

    for (const auto & column : info.format_header)
        if (lazy_names.contains(column.name) || lazy_format_names.contains(column.name))
            lazy_info.format_header.insert(column);

    /// Remove the deferred columns from the main read and make it produce the global row index.
    Block main_source_header;
    for (const auto & column : info.source_header)
        if (!lazy_names.contains(column.name))
            main_source_header.insert(column);
    main_source_header.insert({make_intrusive<DataTypeUInt64>(), "__global_row_index"});

    Block main_format_header;
    for (const auto & column : info.format_header)
    {
        const bool needed_by_lazy = lazy_names.contains(column.name) || lazy_format_names.contains(column.name);
        const bool needed_by_main = main_format_names.contains(column.name)
            || columns_to_keep.contains(column.name)
            || columns_to_keep_in_format_header.contains(column.name);
        if (!needed_by_lazy || needed_by_main)
            main_format_header.insert(column);
    }

    NamesAndTypesList main_requested_columns;
    for (const auto & column : info.requested_columns)
        if (!lazy_names.contains(column.name))
            main_requested_columns.push_back(column);

    info.source_header = std::move(main_source_header);
    info.format_header = std::move(main_format_header);
    info.requested_columns = std::move(main_requested_columns);

    auto split_maps = [&](NameSet & main_maps, NameSet & lazy_maps)
    {
        for (auto it = main_maps.begin(); it != main_maps.end();)
        {
            if (lazy_info.format_header.has(*it))
                lazy_maps.insert(*it);
            it = info.format_header.has(*it) ? std::next(it) : main_maps.erase(it);
        }
    };
    split_maps(info.map_columns_read_by_keys, lazy_info.map_columns_read_by_keys);
    split_maps(info.map_columns_read_by_values, lazy_info.map_columns_read_by_values);

    return lazy_info;
}

bool readsOnlyRowCount(const SelectQueryInfo & query_info, const ReadFromFormatInfo & info)
{
    return query_info.optimize_trivial_count && query_info.trivial_count_without_arguments
        && info.requested_virtual_columns.empty() && info.hive_partition_columns_to_read_from_file_path.empty();
}

}
