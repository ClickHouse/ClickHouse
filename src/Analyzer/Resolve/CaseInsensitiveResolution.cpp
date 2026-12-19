#include <Analyzer/Resolve/CaseInsensitiveResolution.h>

#include <Analyzer/IQueryTreeNode.h>

#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/TableExpressionData.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTIdentifier.h>

#include <fmt/ranges.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_identifiers;
}

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
}

bool isCaseInsensitiveIdentifiersSettingActive(const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::enable_case_insensitive_identifiers]
        && context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY
        && !context->areIdentifiersReadAsWritten();
}

ContextPtr copyContextReadingIdentifiersAsWritten(const ContextPtr & context)
{
    if (!isCaseInsensitiveIdentifiersSettingActive(context))
        return context;
    auto copy = Context::createCopy(context);
    copy->setIdentifiersReadAsWritten(true);
    return copy;
}

namespace
{

using Parts = std::vector<std::string>;

String joinParts(const Parts & parts, size_t begin, size_t end)
{
    String result;
    for (size_t i = begin; i < end; ++i)
    {
        if (i != begin)
            result += '.';
        result += parts[i];
    }
    return result;
}

}

Names CaseInsensitiveResolution::collectSubcolumnCandidates(const DataTypePtr & type, std::string_view subcolumn_path)
{
    Names result;

    IDataType::forEachSubcolumn([&](const auto &, const auto & name, const auto &)
    {
        if (equalsCaseInsensitive(name, subcolumn_path))
            result.push_back(name);
    }, ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type));

    std::ranges::sort(result);
    auto duplicates = std::ranges::unique(result);
    result.erase(duplicates.begin(), duplicates.end());
    return result;
}

void CaseInsensitiveResolution::throwAmbiguousIdentifier(
    std::string_view name,
    Names spellings,
    const IdentifierResolveScope & scope)
{
    std::ranges::sort(spellings);
    throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
        "Identifier '{}' matches several names ignoring case: {}. In scope {}",
        name,
        fmt::join(spellings, ", "),
        scope.scope_node->formatASTForErrorMessage());
}

const Strings * CaseInsensitiveResolution::tryGetWrittenParts(const IdentifierLookup & identifier_lookup)
{
    if (!identifier_lookup.original_ast_node)
        return nullptr;

    const auto * ast_identifier = identifier_lookup.original_ast_node->as<ASTIdentifier>();
    if (!ast_identifier)
        return nullptr;

    /// The lookup can be for another identifier than the node it comes from.
    const auto & written_parts = ast_identifier->name_parts;
    const auto & parts = identifier_lookup.identifier.getParts();
    if (written_parts.size() != parts.size())
        return nullptr;

    for (size_t i = 0; i < parts.size(); ++i)
        if (!equalsCaseInsensitive(written_parts[i], parts[i]))
            return nullptr;

    return &written_parts;
}

String CaseInsensitiveResolution::getWrittenName(const IdentifierLookup & identifier_lookup)
{
    if (const auto * written_parts = tryGetWrittenParts(identifier_lookup))
        return joinParts(*written_parts, 0, written_parts->size());
    return identifier_lookup.identifier.getFullName();
}

std::optional<String> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
    const DataTypePtr & type, std::string_view path, std::string_view written_path, size_t * dynamic_path_size)
{
    if (!type->hasDynamicSubcolumns() || path.size() != written_path.size())
        return {};

    size_t unused_size = 0;
    if (!dynamic_path_size)
        dynamic_path_size = &unused_size;

    auto has_dynamic_paths = [](DataTypePtr data_type)
    {
        while (const auto * array_type = typeid_cast<const DataTypeArray *>(data_type.get()))
            data_type = array_type->getNestedType();
        WhichDataType which(data_type);
        return which.isObject() || which.isDynamic();
    };

    if (has_dynamic_paths(type))
    {
        *dynamic_path_size = written_path.size();
        return String(written_path);
    }

    /// The shortest static prefix wins: everything after it is a dynamic path.
    for (size_t prefix_size = path.find('.'); prefix_size != std::string_view::npos; prefix_size = path.find('.', prefix_size + 1))
    {
        String prefix(path.substr(0, prefix_size));
        auto prefix_type = type->tryGetSubcolumnType(prefix);
        if (!prefix_type)
        {
            auto prefixes = collectSubcolumnCandidates(type, prefix);
            if (prefixes.size() != 1)
                continue;
            prefix = std::move(prefixes.front());
            prefix_type = type->tryGetSubcolumnType(prefix);
        }

        if (prefix_type && has_dynamic_paths(prefix_type))
        {
            *dynamic_path_size = written_path.size() - prefix_size - 1;
            return prefix + String(written_path.substr(prefix_size));
        }
    }

    return {};
}

bool CaseInsensitiveResolution::isSpelledDifferently(const IdentifierLookup & identifier_lookup)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    return written_parts && *written_parts != identifier_lookup.identifier.getParts();
}

std::optional<String> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
    const IdentifierLookup & identifier_lookup, size_t bind_parts, const DataTypePtr & type)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    if (!written_parts || bind_parts >= written_parts->size())
        return {};

    const auto & parts = identifier_lookup.identifier.getParts();
    return respellDynamicSubcolumnPath(type, joinParts(parts, bind_parts, parts.size()), joinParts(*written_parts, bind_parts, parts.size()));
}

CaseInsensitiveResolution::Subcolumn CaseInsensitiveResolution::tryGetSubcolumn(
    std::string_view name, const AnalysisTableExpressionData & table_expression_data)
{
    Subcolumn result;

    const auto & column_node_map = table_expression_data.getColumnNodeMap();
    for (auto [column_name, subcolumn_path] : Nested::getAllColumnAndSubcolumnPairs(name))
    {
        if (const auto * ambiguous_columns = table_expression_data.tryGetAmbiguousColumns(column_name))
        {
            auto has_subcolumn = [&](const auto & column_node)
            {
                const auto & column_type = column_node->getResultType();
                return column_type->tryGetSubcolumnType(subcolumn_path) || !collectSubcolumnCandidates(column_type, subcolumn_path).empty();
            };

            /// The columns collide, whichever of them has the subcolumn.
            if (std::ranges::any_of(*ambiguous_columns, has_subcolumn))
            {
                for (const auto & column_node : *ambiguous_columns)
                    result.ambiguous_spellings.push_back(column_node->getColumnName());
                return result;
            }
            continue;
        }

        auto column_node_it = column_node_map.find(column_name);
        if (column_node_it == column_node_map.end())
            continue;

        const auto & column_type = column_node_it->second->getResultType();
        auto candidates = collectSubcolumnCandidates(column_type, subcolumn_path);
        if (candidates.empty())
            continue;

        if (candidates.size() > 1)
        {
            for (const auto & candidate : candidates)
                result.ambiguous_spellings.push_back(column_node_it->second->getColumnName() + "." + candidate);
            return result;
        }

        result.subcolumn_name = std::move(candidates.front());
        result.subcolumn_type = column_type->getSubcolumnType(result.subcolumn_name);
        result.column_node = table_expression_data.tryGetColumnNode(column_name);
        return result;
    }

    return result;
}

std::optional<CaseInsensitiveResolution::DynamicSubcolumn> CaseInsensitiveResolution::tryGetDynamicSubcolumn(
    const IdentifierLookup & identifier_lookup,
    size_t qualifier_parts,
    const AnalysisTableExpressionData & table_expression_data)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    if (!written_parts)
        return {};

    const auto & parts = identifier_lookup.identifier.getParts();
    auto name = joinParts(parts, qualifier_parts, parts.size());
    auto column_and_subcolumn_pairs = Nested::getAllColumnAndSubcolumnPairs(name);

    /// Checked first: `tryGetSubcolumnType` below is linear in the number of subcolumns of a column.
    const auto & column_node_map = table_expression_data.getColumnNodeMap();
    auto has_dynamic_subcolumns = [&](const auto & column_and_subcolumn)
    {
        auto column_node_it = column_node_map.find(column_and_subcolumn.first);
        return column_node_it != column_node_map.end() && column_node_it->second->getResultType()->hasDynamicSubcolumns();
    };
    if (std::ranges::none_of(column_and_subcolumn_pairs, has_dynamic_subcolumns))
        return {};

    auto written_name = joinParts(*written_parts, qualifier_parts, parts.size());

    for (auto [column_name, subcolumn_name] : column_and_subcolumn_pairs)
    {
        auto column_node_it = column_node_map.find(column_name);
        if (column_node_it == column_node_map.end())
            continue;

        size_t dynamic_path_size = 0;
        const auto & column_type = column_node_it->second->getResultType();
        auto written_subcolumn_name = std::string_view(written_name).substr(column_name.size() + 1);
        if (auto path = respellDynamicSubcolumnPath(column_type, subcolumn_name, written_subcolumn_name, &dynamic_path_size))
            return DynamicSubcolumn{.name = String(column_name) + "." + *path, .dynamic_path_size = dynamic_path_size};

        /// This is the column that the lookup of the subcolumn takes.
        if (column_type->tryGetSubcolumnType(subcolumn_name))
            return {};
    }

    return {};
}

}
