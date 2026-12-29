#include <Analyzer/MatcherNode.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>

#include <IO/WriteBuffer.h>
#include <IO/Operators.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTColumnsTransformers.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_REGEXP;
}

const char * toString(MatcherNodeType matcher_node_type)
{
    switch (matcher_node_type)
    {
        case MatcherNodeType::ASTERISK:
            return "ASTERISK";
        case MatcherNodeType::COLUMNS_LIST:
            return "COLUMNS_LIST";
        case MatcherNodeType::COLUMNS_REGEXP:
            return "COLUMNS_REGEXP";
    }
}

MatcherNode::MatcherNode(ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::ASTERISK,
        {} /*qualified_identifier*/,
        {} /*columns_identifiers*/,
        {} /*columns_matcher*/,
        std::move(column_transformers_) /*column_transformers*/)
{
}

MatcherNode::MatcherNode(Identifier qualified_identifier_, ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::ASTERISK,
        std::move(qualified_identifier_),
        {} /*columns_identifiers*/,
        {} /*columns_matcher*/,
        std::move(column_transformers_))
{
}

MatcherNode::MatcherNode(String pattern_, ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::COLUMNS_REGEXP,
        {} /*qualified_identifier*/,
        {} /*columns_identifiers*/,
        std::move(pattern_),
        std::move(column_transformers_))
{
}

MatcherNode::MatcherNode(Identifier qualified_identifier_, String pattern_, ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::COLUMNS_REGEXP,
        std::move(qualified_identifier_),
        {} /*columns_identifiers*/,
        std::move(pattern_),
        std::move(column_transformers_))
{
}

MatcherNode::MatcherNode(Identifiers columns_identifiers_, ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::COLUMNS_LIST,
        {} /*qualified_identifier*/,
        std::move(columns_identifiers_),
        {} /*columns_matcher*/,
        std::move(column_transformers_))
{
}

MatcherNode::MatcherNode(Identifier qualified_identifier_, Identifiers columns_identifiers_, ColumnTransformersNodes column_transformers_)
    : MatcherNode(MatcherNodeType::COLUMNS_LIST,
        std::move(qualified_identifier_),
        std::move(columns_identifiers_),
        {} /*columns_matcher*/,
        std::move(column_transformers_))
{
}

MatcherNode::MatcherNode(MatcherNodeType matcher_type_,
    Identifier qualified_identifier_,
    Identifiers columns_identifiers_,
    std::optional<String> pattern_,
    ColumnTransformersNodes column_transformers_)
    : IQueryTreeNode(QueryTreeNodeType::MATCHER, children_size)
    , matcher_type(matcher_type_)
    , qualified_identifier(std::move(qualified_identifier_))
    , columns_identifiers(std::move(columns_identifiers_))
{
    if (pattern_)
    {
        columns_matcher = std::make_shared<re2::RE2>(*pattern_, re2::RE2::Quiet);
        if (!columns_matcher->ok())
            throw DB::Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
                "COLUMNS pattern {} cannot be compiled: {}", *pattern_, columns_matcher->error());
    }

    auto column_transformers_list_node = std::make_shared<ListNode>();

    auto & column_transformers_nodes = column_transformers_list_node->getNodes();
    column_transformers_nodes.reserve(column_transformers_.size());

    for (auto && column_transformer : column_transformers_)
        column_transformers_nodes.emplace_back(std::move(column_transformer));

    children[column_transformers_child_index] = std::move(column_transformers_list_node);

    columns_identifiers_set.reserve(columns_identifiers.size());

    for (auto & column_identifier : columns_identifiers)
        columns_identifiers_set.insert(column_identifier.getFullName());
}

bool MatcherNode::isMatchingColumn(const std::string & column_name)
{
    if (matcher_type == MatcherNodeType::ASTERISK)
        return true;

    if (columns_matcher)
        return RE2::PartialMatch(column_name, *columns_matcher);

    return columns_identifiers_set.contains(column_name);
}

bool MatcherNode::isColumnDiscardedByTransformers(const std::string & column_name) const
{
    for (const auto & transformer : getColumnTransformers().getNodes())
    {
        if (transformer->as<ApplyColumnTransformerNode>())
            return false;
        if (auto * except_transformer = transformer->as<ExceptColumnTransformerNode>())
        {
            if (except_transformer->isColumnMatching(column_name))
                return true;
        }
        else if (auto * replace_transformer = transformer->as<ReplaceColumnTransformerNode>())
        {
            if (replace_transformer->findReplacementExpression(column_name))
                return true;
        }
    }
    return false;
}

void MatcherNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "MATCHER id: " << format_state.getNodeId(this);

    buffer << ", matcher_type: " << toString(matcher_type);

    if (!qualified_identifier.empty())
        buffer << ", qualified_identifier: " << qualified_identifier.getFullName();

    if (columns_matcher)
    {
        buffer << ", columns_pattern: " << columns_matcher->pattern();
    }
    else if (matcher_type == MatcherNodeType::COLUMNS_LIST)
    {
        buffer << ", " << fmt::format("column_identifiers: {}", fmt::join(columns_identifiers, ", "));
    }

    const auto & column_transformers_list = getColumnTransformers();
    if (!column_transformers_list.getNodes().empty())
    {
        buffer << '\n';
        column_transformers_list.dumpTreeImpl(buffer, format_state, indent + 2);
    }
}

/// Only double-quoted parts pin matching, so compare just the double-quoted pattern.
static bool identifierNameQuotesEqual(const IdentifierName & lhs, const IdentifierName & rhs)
{
    if (!lhs.anyPartDoubleQuoted() && !rhs.anyPartDoubleQuoted())
        return true;

    if (lhs.size() != rhs.size())
        return false;

    for (size_t i = 0; i < lhs.size(); ++i)
    {
        bool lhs_double_quoted = lhs[i].quote == IdentifierPartQuote::DoubleQuoted;
        bool rhs_double_quoted = rhs[i].quote == IdentifierPartQuote::DoubleQuoted;
        if (lhs_double_quoted != rhs_double_quoted)
            return false;
    }

    return true;
}

bool MatcherNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions compare_options) const
{
    const auto & rhs_typed = assert_cast<const MatcherNode &>(rhs);
    if (matcher_type != rhs_typed.matcher_type ||
        qualified_identifier != rhs_typed.qualified_identifier ||
        columns_identifiers != rhs_typed.columns_identifiers ||
        columns_identifiers_set != rhs_typed.columns_identifiers_set)
        return false;

    if (compare_options.compare_name_quotes)
    {
        if (!identifierNameQuotesEqual(qualified_identifier_name, rhs_typed.qualified_identifier_name))
            return false;

        /// Missing quote structure (a synthesized matcher) compares as all-unquoted.
        size_t columns_identifier_names_size = std::max(columns_identifier_names.size(), rhs_typed.columns_identifier_names.size());
        for (size_t i = 0; i < columns_identifier_names_size; ++i)
        {
            auto name_at = [i](const std::vector<IdentifierName> & names) { return i < names.size() ? names[i] : IdentifierName{}; };
            if (!identifierNameQuotesEqual(name_at(columns_identifier_names), name_at(rhs_typed.columns_identifier_names)))
                return false;
        }
    }

    const auto & rhs_columns_matcher = rhs_typed.columns_matcher;

    if (!columns_matcher && !rhs_columns_matcher)
        return true;
    if (columns_matcher && !rhs_columns_matcher)
        return false;
    if (!columns_matcher && rhs_columns_matcher)
        return false;

    return columns_matcher->pattern() == rhs_columns_matcher->pattern();
}

void MatcherNode::updateTreeHashImpl(HashState & hash_state, CompareOptions compare_options) const
{
    hash_state.update(static_cast<size_t>(matcher_type));

    const auto & qualified_identifier_full_name = qualified_identifier.getFullName();
    hash_state.update(qualified_identifier_full_name.size());
    hash_state.update(qualified_identifier_full_name);

    /// Mix quote flags only when a double-quoted part is present, so all-unquoted matchers hash as before.
    if (compare_options.compare_name_quotes && qualified_identifier_name.anyPartDoubleQuoted())
        for (const auto & part : qualified_identifier_name)
            hash_state.update(static_cast<UInt8>(part.quote == IdentifierPartQuote::DoubleQuoted));

    for (const auto & columns_identifier_name : columns_identifier_names)
        if (compare_options.compare_name_quotes && columns_identifier_name.anyPartDoubleQuoted())
            for (const auto & part : columns_identifier_name)
                hash_state.update(static_cast<UInt8>(part.quote == IdentifierPartQuote::DoubleQuoted));

    for (const auto & identifier : columns_identifiers)
    {
        const auto & identifier_full_name = identifier.getFullName();
        hash_state.update(identifier_full_name.size());
        hash_state.update(identifier_full_name);
    }

    if (columns_matcher)
    {
        const auto & columns_matcher_pattern = columns_matcher->pattern();
        hash_state.update(columns_matcher_pattern.size());
        hash_state.update(columns_matcher_pattern);
    }
}

QueryTreeNodePtr MatcherNode::cloneImpl() const
{
    MatcherNodePtr matcher_node = std::make_shared<MatcherNode>();

    matcher_node->matcher_type = matcher_type;
    matcher_node->qualified_identifier = qualified_identifier;
    matcher_node->qualified_identifier_name = qualified_identifier_name;
    matcher_node->columns_identifiers = columns_identifiers;
    matcher_node->columns_identifier_names = columns_identifier_names;
    matcher_node->columns_matcher = columns_matcher;
    matcher_node->columns_identifiers_set = columns_identifiers_set;

    return matcher_node;
}

ASTPtr MatcherNode::toASTImpl(const ConvertToASTOptions & options) const
{
    ASTPtr result;
    ASTPtr transformers;

    const auto & column_transformers = getColumnTransformers().getNodes();

    if (!column_transformers.empty())
    {
        transformers = make_intrusive<ASTColumnsTransformerList>();

        for (const auto & column_transformer : column_transformers)
            transformers->children.push_back(column_transformer->toAST(options));
    }

    /// Keep per-part quoting of the qualifier, which is semantic under `standard` name matching.
    auto make_qualifier_ast = [&]() -> ASTPtr
    {
        if (qualified_identifier_name.size() == qualified_identifier.getPartsSize())
            return make_intrusive<ASTIdentifier>(qualified_identifier_name);
        return make_intrusive<ASTIdentifier>(Strings(qualified_identifier.getParts()));
    };

    if (matcher_type == MatcherNodeType::ASTERISK)
    {
        if (qualified_identifier.empty())
        {
            auto asterisk = make_intrusive<ASTAsterisk>();

            if (transformers)
            {
                asterisk->transformers = std::move(transformers);
                asterisk->children.push_back(asterisk->transformers);
            }

            result = asterisk;
        }
        else
        {
            auto qualified_asterisk = make_intrusive<ASTQualifiedAsterisk>();

            qualified_asterisk->qualifier = make_qualifier_ast();
            qualified_asterisk->children.push_back(qualified_asterisk->qualifier);

            if (transformers)
            {
                qualified_asterisk->transformers = std::move(transformers);
                qualified_asterisk->children.push_back(qualified_asterisk->transformers);
            }

            result = qualified_asterisk;
        }
    }
    else if (columns_matcher)
    {
        if (qualified_identifier.empty())
        {
            auto regexp_matcher = make_intrusive<ASTColumnsRegexpMatcher>();
            regexp_matcher->setPattern(columns_matcher->pattern());

            if (transformers)
            {
                regexp_matcher->transformers = std::move(transformers);
                regexp_matcher->children.push_back(regexp_matcher->transformers);
            }

            result = regexp_matcher;
        }
        else
        {
            auto regexp_matcher = make_intrusive<ASTQualifiedColumnsRegexpMatcher>();
            regexp_matcher->setPattern(columns_matcher->pattern());

            regexp_matcher->qualifier = make_qualifier_ast();
            regexp_matcher->children.push_back(regexp_matcher->qualifier);

            if (transformers)
            {
                regexp_matcher->transformers = std::move(transformers);
                regexp_matcher->children.push_back(regexp_matcher->transformers);
            }

            result = regexp_matcher;
        }
    }
    else
    {
        auto column_list = make_intrusive<ASTExpressionList>();
        column_list->children.reserve(columns_identifiers.size());

        /// Keep per-part quoting, which is semantic under `standard` name matching.
        bool has_columns_identifier_names = columns_identifier_names.size() == columns_identifiers.size();
        for (size_t i = 0; i < columns_identifiers.size(); ++i)
        {
            if (has_columns_identifier_names && columns_identifier_names[i].size() == columns_identifiers[i].getPartsSize())
                column_list->children.push_back(make_intrusive<ASTIdentifier>(columns_identifier_names[i]));
            else
                column_list->children.push_back(make_intrusive<ASTIdentifier>(Strings(columns_identifiers[i].getParts())));
        }

        if (qualified_identifier.empty())
        {
            auto columns_list_matcher = make_intrusive<ASTColumnsListMatcher>();
            columns_list_matcher->column_list = std::move(column_list);
            columns_list_matcher->children.push_back(columns_list_matcher->column_list);

            if (transformers)
            {
                columns_list_matcher->transformers = std::move(transformers);
                columns_list_matcher->children.push_back(columns_list_matcher->transformers);
            }

            result = columns_list_matcher;
        }
        else
        {
            auto columns_list_matcher = make_intrusive<ASTQualifiedColumnsListMatcher>();

            columns_list_matcher->qualifier = make_qualifier_ast();
            columns_list_matcher->column_list = std::move(column_list);
            columns_list_matcher->children.push_back(columns_list_matcher->qualifier);
            columns_list_matcher->children.push_back(columns_list_matcher->column_list);

            if (transformers)
            {
                columns_list_matcher->transformers = std::move(transformers);
                columns_list_matcher->children.push_back(columns_list_matcher->transformers);
            }

            result = columns_list_matcher;
        }
    }

    return result;
}

}
