#include <Analyzer/Resolve/CaseInsensitiveResolution.h>

#include <Analyzer/IQueryTreeNode.h>

#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>
#include <Analyzer/Resolve/TableExpressionData.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Parsers/ASTIdentifier.h>

#include <fmt/ranges.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_IDENTIFIER;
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

String CaseInsensitiveResolution::getNameKey(const String & name, const IdentifierResolveScope & scope)
{
    return scope.isCaseInsensitiveSyntaxEnabled() ? toLowerCopyASCII(name) : name;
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

std::optional<CaseInsensitiveResolution::DynamicSubcolumn> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
    const DataTypePtr & type, std::string_view path, std::string_view written_path)
{
    if (!type->hasDynamicSubcolumns() || path.size() != written_path.size())
        return {};

    if (type->canResolveDynamicSubcolumn(written_path))
        return DynamicSubcolumn{.name = String(written_path), .dynamic_path_size = written_path.size()};

    /// The shortest static prefix wins: everything after it is a dynamic path.
    for (size_t prefix_size = path.find('.'); prefix_size != std::string_view::npos; prefix_size = path.find('.', prefix_size + 1))
    {
        auto dynamic_path = written_path.substr(prefix_size + 1);
        auto has_dynamic_path = [&](const String & prefix)
        {
            return type->getSubcolumnType(prefix)->canResolveDynamicSubcolumn(dynamic_path);
        };

        auto prefixes = collectSubcolumnCandidates(type, path.substr(0, prefix_size));
        if (std::ranges::none_of(prefixes, has_dynamic_path))
            continue;

        /// The prefixes collide, whichever of them has the path.
        if (prefixes.size() > 1)
            return DynamicSubcolumn{.ambiguous_spellings = std::move(prefixes)};

        return DynamicSubcolumn{.name = prefixes.front() + "." + String(dynamic_path), .dynamic_path_size = dynamic_path.size()};
    }

    return {};
}

bool CaseInsensitiveResolution::isSpelledDifferently(const IdentifierLookup & identifier_lookup)
{
    const auto * written_parts = tryGetWrittenParts(identifier_lookup);
    return written_parts && *written_parts != identifier_lookup.identifier.getParts();
}

std::optional<CaseInsensitiveResolution::DynamicSubcolumn> CaseInsensitiveResolution::respellDynamicSubcolumnPath(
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

        /// Now that the real name is known, another column can claim the same one.
        auto real_name = column_node_it->second->getColumnName() + "." + candidates.front();
        result.column_node = table_expression_data.tryGetColumnOfSubcolumn(real_name);
        if (!result.column_node)
            result.column_node = table_expression_data.tryGetColumnNode(column_name);
        result.subcolumn_name = real_name.substr(result.column_node->getColumnName().size() + 1);
        result.subcolumn_type = result.column_node->getResultType()->getSubcolumnType(result.subcolumn_name);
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

    /// A static subcolumn of one column, found ignoring case, beats a dynamic path of another one.
    auto has_static_subcolumn = [&](const auto & column_and_subcolumn)
    {
        auto [column_name, subcolumn_name] = column_and_subcolumn;
        auto column_node_it = column_node_map.find(column_name);
        if (column_node_it == column_node_map.end() || !table_expression_data.isSubcolumnClaimant(column_node_it->second))
            return false;

        const auto & column_type = column_node_it->second->getResultType();
        auto written_subcolumn_name = std::string_view(written_name).substr(column_name.size() + 1);
        return !respellDynamicSubcolumnPath(column_type, subcolumn_name, written_subcolumn_name)
            && !collectSubcolumnCandidates(column_type, subcolumn_name).empty();
    };
    if (std::ranges::any_of(column_and_subcolumn_pairs, has_static_subcolumn))
        return {};

    /// The spelling of a path does not change the column that the name belongs to.
    auto exact_subcolumn = table_expression_data.tryGetSubcolumnInfo(name);

    for (auto [column_name, subcolumn_name] : column_and_subcolumn_pairs)
    {
        auto column_node_it = column_node_map.find(column_name);
        if (column_node_it == column_node_map.end())
            continue;

        if (exact_subcolumn && exact_subcolumn->column_node != column_node_it->second)
            continue;

        const auto & column_type = column_node_it->second->getResultType();
        auto written_subcolumn_name = std::string_view(written_name).substr(column_name.size() + 1);
        if (auto subcolumn = respellDynamicSubcolumnPath(column_type, subcolumn_name, written_subcolumn_name))
        {
            if (subcolumn->ambiguous_spellings.empty())
                subcolumn->name = String(column_name) + "." + subcolumn->name;
            for (auto & spelling : subcolumn->ambiguous_spellings)
                spelling = column_node_it->second->getColumnName() + "." + spelling;
            return subcolumn;
        }

        /// This is the column that the lookup of the subcolumn takes.
        if (column_type->tryGetSubcolumnType(subcolumn_name))
            return {};
    }

    return {};
}

}
