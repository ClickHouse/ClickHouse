#include <Storages/prepareReadingFromFormat.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Processors/QueryPlan/Serialization.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Core/Settings.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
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

#include <boost/algorithm/string/predicate.hpp>

#include <map>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested;
    extern const SettingsBool enable_parsing_to_custom_serialization;
    extern const SettingsBool prefer_column_name_to_alias;
}

namespace
{

bool isSameOrNestedColumn(const String & lhs, const String & rhs)
{
    auto is_nested_in = [](const String & name, const String & parent)
    { return name.size() > parent.size() && name.starts_with(parent) && name[parent.size()] == '.'; };
    return lhs == rhs || is_nested_in(lhs, rhs) || is_nested_in(rhs, lhs);
}

struct DefaultInputsScope
{
    NameSet lambda_arguments;
    NameSet aliases;
    /// Inside its definition an alias does not hide the column.
    NameSet defining;
};

/// A lambda body is a scope of its own.
void collectAliasesOfScope(const IAST & ast, NameSet & aliases)
{
    if (auto alias = ast.tryGetAlias(); !alias.empty())
        aliases.insert(alias);
    const auto * function = ast.as<ASTFunction>();
    if ((function && function->name == "lambda") || ast.as<ASTSubquery>())
        return;
    for (const auto & child : ast.children)
        collectAliasesOfScope(*child, aliases);
}

void collectDefaultInputs(const IAST & ast, std::vector<DefaultInputsScope> & scopes, bool aliases_hide_columns, NameSet & inputs)
{
    if (ast.as<ASTSubquery>())
        return;
    const size_t scope_index = scopes.size() - 1;
    const String alias = ast.tryGetAlias();
    const bool defines = !alias.empty() && scopes[scope_index].defining.insert(alias).second;
    SCOPE_EXIT({ if (defines) scopes[scope_index].defining.erase(alias); });

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        auto name = IdentifierSemantic::getColumnName(*identifier);
        if (!name)
            return;
        /// As in the analyzer, an alias hides a column of its name or of its first part.
        auto hidden = [&](const String & part)
        {
            return std::ranges::any_of(scopes, [&](const DefaultInputsScope & scope)
                { return scope.lambda_arguments.contains(part) || (scope.aliases.contains(part) && !scope.defining.contains(part)); });
        };
        if (!hidden(*name) && (identifier->name_parts.empty() || !hidden(identifier->name_parts.front())))
            inputs.insert(*name);
        return;
    }
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
    {
        DefaultInputsScope scope;
        for (auto & argument : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            scope.lambda_arguments.insert(std::move(argument));
        const auto & body = function->arguments->children[1];
        if (aliases_hide_columns)
            collectAliasesOfScope(*body, scope.aliases);
        scopes.push_back(std::move(scope));
        collectDefaultInputs(*body, scopes, aliases_hide_columns, inputs);
        scopes.pop_back();
        return;
    }
    for (const auto & child : ast.children)
        collectDefaultInputs(*child, scopes, aliases_hide_columns, inputs);
}

/// With `prefer_column_name_to_alias` the analyzer resolves a column before an alias of its name.
NameSet getDefaultInputs(const ASTPtr & default_expression, bool prefer_column_name_to_alias)
{
    std::vector<DefaultInputsScope> scopes(1);
    if (!prefer_column_name_to_alias)
        collectAliasesOfScope(*default_expression, scopes.front().aliases);
    NameSet inputs;
    collectDefaultInputs(*default_expression, scopes, !prefer_column_name_to_alias, inputs);
    return inputs;
}

/// An input of a default is a column, a subcolumn, or a flattened `Nested`.
NamesAndTypesList getColumnsOfDefaultInput(const ColumnsDescription & columns, const String & input, bool allow_compound)
{
    if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, input))
        return {*column};
    return columns.getFlattenedNested(input, allow_compound);
}

/// The analyzer builds a flattened `Nested` `n` from the columns `n.*` in the order they are read: keep the declared one.
void sortColumnsOfFlattenedNested(Names & names, const ColumnsDescription & storage_columns)
{
    std::unordered_map<String, size_t> declared_position;
    for (const auto & column : storage_columns)
        declared_position.emplace(column.name, declared_position.size());
    std::map<String, std::vector<size_t>> positions_of_nested;
    for (size_t i = 0; i < names.size(); ++i)
        if (auto dot = names[i].find('.'); dot != String::npos && declared_position.contains(names[i]))
            positions_of_nested[names[i].substr(0, dot)].push_back(i);
    for (const auto & [_, positions] : positions_of_nested)
    {
        Names members;
        for (size_t i : positions)
            members.push_back(names[i]);
        std::ranges::sort(members, {}, [&](const String & name) { return declared_position.at(name); });
        for (size_t i = 0; i < positions.size(); ++i)
            names[positions[i]] = std::move(members[i]);
    }
}

/// Appends the file columns that the defaults of `columns` read, transitively: `AddingDefaultsTransform` evaluates
/// the default of a column missing in a file from the columns the format reads.
void addFileColumnsReadByDefaults(
    NamesAndTypesList & columns,
    const ColumnsDescription & storage_columns,
    const NamesAndTypesList & file_columns,
    const UnorderedMapWithMemoryTracking<std::string, DataTypePtr> & hive_partition_columns,
    bool allow_compound,
    bool prefer_column_name_to_alias)
{
    NameSet names;
    for (const auto & column : columns)
        names.insert(column.name);
    NameSet file_column_names;
    for (const auto & column : file_columns)
        file_column_names.insert(column.name);
    auto is_file_column = [&](const String & name) { return file_column_names.contains(name) && !hive_partition_columns.contains(name); };

    /// Appending to a list keeps the iterator valid, so the appended columns are visited as well.
    for (auto it = columns.begin(); it != columns.end(); ++it)
    {
        const String storage_name = it->getNameInStorage();
        auto column_default = storage_columns.getDefault(storage_name);
        if (!column_default || !is_file_column(storage_name))
            continue;
        /// A default is evaluated for the whole column, so its subcolumns are read through it.
        if (it->name != storage_name)
        {
            if (names.insert(storage_name).second)
                columns.push_back(storage_columns.getPhysical(storage_name));
            continue;
        }
        for (const auto & input : getDefaultInputs(column_default->expression, prefer_column_name_to_alias))
            for (const auto & input_column : getColumnsOfDefaultInput(storage_columns, input, allow_compound))
                if (is_file_column(input_column.getNameInStorage()) && names.insert(input_column.name).second)
                    columns.push_back(input_column);
    }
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
            for (const auto & input : getDefaultInputs(column_default.expression, info.prefer_column_name_to_alias))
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
    const PrepareReadingFromFormatHiveParams & hive_parameters,
    bool defaults_for_omitted_fields)
{
    const NamesAndTypesList & columns_in_data_file =
        hive_parameters.file_columns.empty() ? storage_snapshot->metadata->getColumns().getAllPhysical() : hive_parameters.file_columns;
    ReadFromFormatInfo info;
    info.allow_compound_nested_members = context->getSettingsRef()[Setting::analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested];
    info.prefer_column_name_to_alias = context->getSettingsRef()[Setting::prefer_column_name_to_alias];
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
        const size_t num_requested_columns = info.requested_columns.size();
        /// The inputs of the defaults are read but not returned: `ExtractColumnsTransform` outputs `requested_columns`.
        /// Without defaults for omitted fields a value of an input could only fail rows that do not need it.
        if (defaults_for_omitted_fields)
            addFileColumnsReadByDefaults(
                info.requested_columns, storage_snapshot->metadata->getColumns(), columns_in_data_file,
                hive_parameters.hive_partition_columns_to_read_from_file_path_map, info.allow_compound_nested_members,
                info.prefer_column_name_to_alias);

        if (supports_tuple_elements)
        {
            columns_to_read = filterTupleColumnsToRead(info.requested_columns);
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
        info.requested_columns.resize(num_requested_columns);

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

        sortColumnsOfFlattenedNested(columns_to_read, storage_snapshot->metadata->getColumns());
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
            for (const auto & input : getDefaultInputs(column_default->expression, info.prefer_column_name_to_alias))
                for (const auto & column : getColumnsOfDefaultInput(storage_snapshot->metadata->getColumns(), input, info.allow_compound_nested_members))
                    if (needed.insert(column.getNameInStorage()).second)
                        to_visit.push_back(column.getNameInStorage());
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

    /// A subcolumn can be read on its own, as a tuple element `t.a`, or through a column or element that contains it.
    /// `t.a` contains `t.a.b` only if its subcolumn `b` has the type of `t.a.b`: `t.a.b` can also be an element named `a.b`.
    auto format_reads = [&](const NameAndTypePair & column)
    {
        if (info.format_header.has(column.getNameInStorage()) || info.format_header.has(column.name))
            return true;
        for (size_t pos = column.name.find('.', column.getNameInStorage().size() + 1); pos < column.name.size(); pos = column.name.find('.', pos + 1))
            if (const auto * element = info.format_header.findByName(column.name.substr(0, pos)))
                if (auto type = element->type->tryGetSubcolumnType(std::string_view(column.name).substr(pos + 1)); type && type->equals(*column.type))
                    return true;
        return false;
    };

    NameSet unread_columns_read_by_defaults;
    for (const auto & [_, column_default] : info.columns_description.getDefaults())
    {
        if (!column_default.expression)
            continue;
        for (const auto & input : getDefaultInputs(column_default.expression, info.prefer_column_name_to_alias))
        {
            for (const auto & column : getColumnsOfDefaultInput(storage_snapshot->metadata->getColumns(), input, info.allow_compound_nested_members))
            {
                if (format_reads(column))
                    continue;
                const auto name = column.getNameInStorage();
                auto it = hive_parameters.hive_partition_columns_to_read_from_file_path_map.find(name);
                if (it == hive_parameters.hive_partition_columns_to_read_from_file_path_map.end())
                {
                    unread_columns_read_by_defaults.insert(name);
                    info.unread_inputs_of_defaults.insert(input);
                }
                else if (!info.hive_partition_columns_read_by_defaults.contains(name))
                    info.hive_partition_columns_read_by_defaults.emplace_back(name, it->second);
            }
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

Names filterTupleColumnsToRead(NamesAndTypesList & requested_columns)
{
    /// Format can read tuple element subcolumns, e.g. `t.x` or `t.a.x`.
    /// But we still need to do some processing on the set of requested columns:
    ///  * If a non-tuple-element subcolumn is requested, request the whole column.
    ///    E.g. if the type of `t` is Object, `t.x` is a dynamic subcolumn, and we should
    ///    request the whole `t` instead. Reading a subset of dynamic subcolumns is
    ///    currently not supported by any format parser (though we might want to add it in
    ///    future for parquet variant columns).
    ///  * Don't request tuple element if the whole tuple is also requested.
    ///    E.g. `SELECT t, t.x` should just read `t`.

    struct SubcolumnInfo
    {
        ISerialization::SubstreamPath path;
        String name;
        DataTypePtr type;
        bool is_duplicate = false;
    };

    std::vector<SubcolumnInfo> columns_info(requested_columns.size());
    std::unordered_map<String, size_t> name_to_idx;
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
        column_info.type = column_to_read.getTypeInStorage();

        if (column_to_read.isSubcolumn())
        {
            /// Element names may contain dots, so an element whose name prefixes the subcolumn name need not be on its path.
            /// Follow the substreams of the subcolumn the name resolves to, as getColumnFromBlock does.
            auto type = column_to_read.getTypeInStorage();
            if (auto resolved = type->tryGetSubcolumnInfo(column_to_read.getSubcolumnName()))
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
        }

        column_info.name = column_to_read.getNameInStorage();
        if (!column_info.path.empty())
        {
            column_info.name += '.';
            column_info.name += ISerialization::getSubcolumnNameForStream(column_info.path);
        }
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
                column_to_read.setDelimiterAndTypeInStorage(ancestor_name, ancestor_info.type);
                ancestor_requested = true;
                break;
            }
        }
        if (ancestor_requested)
            continue;

        column_to_read.setDelimiterAndTypeInStorage(column_info.name, column_info.type);
        if (!column_info.is_duplicate)
            new_columns_to_read.push_back(column_info.name);
    }
    return new_columns_to_read;

    /// (Not checking columns_to_read.empty() in this case, assuming that formats with
    ///  supports_tuple_elements also support empty list of columns.)
}

ReadFromFormatInfo updateFormatPrewhereInfo(const ReadFromFormatInfo & info, const PrewhereInfoPtr & prewhere_info)
{
    chassert(prewhere_info);

    if (info.prewhere_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "updateFormatPrewhereInfo called more than once");

    ReadFromFormatInfo new_info;
    new_info.prewhere_info = prewhere_info;

    /// Removes columns that are only used as prewhere input.
    /// Adds prewhere outputs (the actual prewhere filter column is only added if
    /// !remove_prewhere_column; but there may also be subexpressions computed by prewhere
    /// expression and preserved for use further down the query pipeline).
    /// The row-level filter is not applied, see the comment for `ReadFromFormatInfo::prewhere_info`.
    new_info.format_header = SourceStepWithFilter::applyPrewhereActions(info.format_header, /*row_level_filter=*/ nullptr, prewhere_info);

    /// Keep the inputs of the defaults: `AddingDefaultsTransform` evaluates them from the columns the format returns.
    for (const auto & column : info.columns_description)
    {
        if (!column.default_desc.expression)
            continue;
        for (const auto & input : getDefaultInputs(column.default_desc.expression, info.prefer_column_name_to_alias))
        {
            for (const auto & input_column : getColumnsOfDefaultInput(info.columns_description, input, info.allow_compound_nested_members))
            {
                const auto name = input_column.getNameInStorage();
                if (info.format_header.has(name) && !new_info.format_header.has(name))
                    new_info.format_header.insert(info.format_header.getByName(name));
            }
        }
    }

    /// `requested_columns` can hold subcolumns (`n.null`) that the format reads through their whole column.
    Block requested_header;
    for (const auto & column : info.requested_columns)
        requested_header.insert({column.type->createColumn(), column.type, column.name});
    new_info.source_header = SourceStepWithFilter::applyPrewhereActions(std::move(requested_header), /*row_level_filter=*/ nullptr, prewhere_info);

    std::unordered_map<std::string_view, const NameAndTypePair *> requested_column_by_name;
    for (const auto & column : info.requested_columns)
        requested_column_by_name.emplace(column.name, &column);

    for (const auto & col : new_info.source_header)
    {
        auto it = requested_column_by_name.find(col.name);
        if (it == requested_column_by_name.end())
        {
            /// Column produced by prewhere expression.
            new_info.requested_columns.emplace_back(col.name, col.type);
            continue;
        }

        new_info.requested_columns.push_back(*it->second);
        /// An explicit PREWHERE can consume the column that a requested subcolumn is extracted from.
        String name_in_storage = it->second->getNameInStorage();
        if (!new_info.format_header.has(name_in_storage))
            new_info.format_header.insert(info.format_header.getByName(name_in_storage));
    }

    /// Hive partition columns come from the file path, not the data file, so prewhere column
    /// pruning above does not concern them. Carry them over and keep their position before the
    /// virtual columns (as in prepareReadingFromFormat), otherwise the source skips appending them
    /// to the chunk and selecting a hive column while filtering a real one fails.
    new_info.hive_partition_columns_to_read_from_file_path = info.hive_partition_columns_to_read_from_file_path;
    new_info.hive_partition_columns_read_by_defaults = info.hive_partition_columns_read_by_defaults;
    new_info.unread_inputs_of_defaults = info.unread_inputs_of_defaults;
    new_info.allow_compound_nested_members = info.allow_compound_nested_members;
    new_info.prefer_column_name_to_alias = info.prefer_column_name_to_alias;
    for (const auto & column_from_file_path : new_info.hive_partition_columns_to_read_from_file_path)
        new_info.source_header.insert({column_from_file_path.type->createColumn(), column_from_file_path.type, column_from_file_path.name});

    new_info.columns_added_after_format = info.columns_added_after_format;

    new_info.requested_virtual_columns = info.requested_virtual_columns;
    new_info.columns_read_under_other_names = info.columns_read_under_other_names;
    for (const auto & requested_virtual_column : new_info.requested_virtual_columns)
        new_info.source_header.insert({requested_virtual_column.type->createColumn(), requested_virtual_column.type, requested_virtual_column.name});

    for (const auto & col : new_info.format_header)
    {
        if (info.format_header.has(col.name))
        {
            /// Column read from file.
            new_info.columns_description.add(info.columns_description.get(col.name));
        }
        else
        {
            /// Column produced by prewhere expression.
            new_info.columns_description.add(ColumnDescription(col.name, col.type));
        }
    }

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

    const auto physical_columns = columns_description.getAllPhysical();
    for (const auto & column : columns_description)
    {
        if (!column.default_desc.expression)
            continue;

        /// A default over an unread column cannot be computed from the block.
        if (!unread_inputs_of_defaults.empty()
            && std::ranges::any_of(getDefaultInputs(column.default_desc.expression, prefer_column_name_to_alias), [&](const String & input) { return unread_inputs_of_defaults.contains(input); }))
            continue;

        Block available;
        for (const auto & physical_column : physical_columns)
            if (physical_column.name != column.name)
                available.insert({physical_column.type->createColumn(), physical_column.type, physical_column.name});
        for (const auto & hive_column : hive_partition_columns_read_by_defaults)
            if (!available.has(hive_column.name))
                available.insert({hive_column.type->createColumn(), hive_column.type, hive_column.name});
        if (!available.columns())
            available.insert({DataTypeUInt8().createColumn(), std::make_shared<DataTypeUInt8>(), "_dummy"});

        auto dag = evaluateMissingDefaults(available, {{column.name, column.type}}, columns_description, context, false);
        if (dag && dag->hasNonDeterministicOrStatefulFunctions())
            return true;
    }
    return false;
}

std::shared_ptr<const ActionsDAG> ReadFromFormatInfo::getFormatFilter(const std::shared_ptr<const ActionsDAG> & filter_actions_dag) const
{
    if (!filter_actions_dag
        || (hive_partition_columns_to_read_from_file_path.empty() && requested_virtual_columns.empty() && columns_added_after_format.empty()))
        return filter_actions_dag;
    if (formatReadsHivePartitionColumns())
        return nullptr;

    auto is_added_after_format = [&](const String & name)
    {
        return hive_partition_columns_to_read_from_file_path.contains(name) || requested_virtual_columns.contains(name)
            || columns_added_after_format.contains(name);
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
        NameSet inputs;
        for (const auto & input : getDefaultInputs(column_defaults.at(name).expression, info.prefer_column_name_to_alias))
        {
            auto input_columns = getColumnsOfDefaultInput(info.columns_description, input, info.allow_compound_nested_members);
            if (input_columns.empty())
                inputs.insert(input);
            for (const auto & column : input_columns)
                inputs.insert(column.name);
        }
        return inputs;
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
    /// The format reads an input subcolumn (`m.keys`) of a pinned default through its parent column.
    for (const auto & name : names_in_default_expressions)
        if (auto column = info.columns_description.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
            columns_to_keep_in_format_header.insert(column->getNameInStorage());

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
    main_source_header.insert({std::make_shared<DataTypeUInt64>(), "__global_row_index"});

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
