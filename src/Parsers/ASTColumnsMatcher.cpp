#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/updateTreeHashField.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>

#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTColumnsRegexpMatcher::clone() const
{
    auto clone = make_intrusive<ASTColumnsRegexpMatcher>(*this);
    clone->children.clear();

    if (expression) { clone->expression = expression->clone(); clone->children.push_back(clone->expression); }
    if (transformers) { clone->transformers = transformers->clone(); clone->children.push_back(clone->transformers); }

    return clone;
}

void ASTColumnsRegexpMatcher::appendColumnName(WriteBuffer & ostr) const
{
    if (expression)
    {
        expression->appendColumnName(ostr);
        writeCString(".", ostr);
    }
    writeCString("COLUMNS(", ostr);
    writeQuotedString(pattern, ostr);
    writeChar(')', ostr);
}

void ASTColumnsRegexpMatcher::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(pattern.size());
    updateTreeHashField(hash_state, pattern);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTColumnsRegexpMatcher::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (expression)
        formatMatcherExpression(*expression, ostr, settings, state, frame);

    if (format_as_asterisk_like)
    {
        ostr << "* " << (asterisk_like_case_insensitive ? "ILIKE " : "LIKE ") << quoteString(asterisk_like_pattern);
    }
    else
    {
        ostr << "COLUMNS" << "(";
        ostr << quoteString(pattern);
        ostr << ")";
    }

    if (transformers)
    {
        transformers->format(ostr, settings, state, frame);
    }
}

void ASTColumnsRegexpMatcher::setPattern(String pattern_)
{
    pattern = std::move(pattern_);
}

const String & ASTColumnsRegexpMatcher::getPattern() const
{
    return pattern;
}

ASTPtr ASTColumnsListMatcher::clone() const
{
    auto clone = make_intrusive<ASTColumnsListMatcher>(*this);
    clone->children.clear();

    /// Keep the order of `children` the parser produces, so that a clone has the same tree hash.
    if (expression) { clone->expression = expression->clone(); clone->children.push_back(clone->expression); }

    clone->column_list = column_list->clone();
    clone->children.push_back(clone->column_list);

    if (transformers) { clone->transformers = transformers->clone(); clone->children.push_back(clone->transformers); }

    return clone;
}

void ASTColumnsListMatcher::appendColumnName(WriteBuffer & ostr) const
{
    if (expression)
    {
        expression->appendColumnName(ostr);
        writeCString(".", ostr);
    }
    writeCString("COLUMNS(", ostr);
    for (auto it = column_list->children.begin(); it != column_list->children.end(); ++it)
    {
        if (it != column_list->children.begin())
            writeCString(", ", ostr);

        (*it)->appendColumnName(ostr);
    }
    writeChar(')', ostr);
}

void ASTColumnsListMatcher::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (expression)
        formatMatcherExpression(*expression, ostr, settings, state, frame);

    ostr << "COLUMNS" << "(";

    for (ASTs::const_iterator it = column_list->children.begin(); it != column_list->children.end(); ++it)
    {
        if (it != column_list->children.begin())
        {
            ostr << ", ";
        }
        (*it)->format(ostr, settings, state, frame);
    }
    ostr << ")";

    if (transformers)
    {
        transformers->format(ostr, settings, state, frame);
    }
}

ASTPtr ASTQualifiedColumnsRegexpMatcher::clone() const
{
    auto clone = make_intrusive<ASTQualifiedColumnsRegexpMatcher>(*this);
    clone->children.clear();

    /// Keep the order of `children` the parser produces, so that a clone has the same tree hash.
    clone->qualifier = qualifier->clone();
    clone->children.push_back(clone->qualifier);

    if (transformers) { clone->transformers = transformers->clone(); clone->children.push_back(clone->transformers); }

    return clone;
}

void ASTQualifiedColumnsRegexpMatcher::appendColumnName(WriteBuffer & ostr) const
{
    qualifier->appendColumnName(ostr);
    writeCString(".COLUMNS(", ostr);
    writeQuotedString(pattern, ostr);
    writeChar(')', ostr);
}

void ASTQualifiedColumnsRegexpMatcher::setPattern(String pattern_)
{
    pattern = std::move(pattern_);
}

const String & ASTQualifiedColumnsRegexpMatcher::getPattern() const
{
    return pattern;
}

void ASTQualifiedColumnsRegexpMatcher::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(pattern.size());
    updateTreeHashField(hash_state, pattern);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTQualifiedColumnsRegexpMatcher::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    qualifier->format(ostr, settings, state, frame);

    if (format_as_asterisk_like)
    {
        ostr << ".* " << (asterisk_like_case_insensitive ? "ILIKE " : "LIKE ") << quoteString(asterisk_like_pattern);
    }
    else
    {
        ostr << ".COLUMNS" << "(";
        ostr << quoteString(pattern);
        ostr << ")";
    }

    if (transformers)
    {
        transformers->format(ostr, settings, state, frame);
    }
}

ASTPtr ASTQualifiedColumnsListMatcher::clone() const
{
    auto clone = make_intrusive<ASTQualifiedColumnsListMatcher>(*this);
    clone->children.clear();

    /// Keep the order of `children` the parser produces, so that a clone has the same tree hash.
    clone->qualifier = qualifier->clone();
    clone->column_list = column_list->clone();

    clone->children.push_back(clone->qualifier);
    clone->children.push_back(clone->column_list);

    if (transformers) { clone->transformers = transformers->clone(); clone->children.push_back(clone->transformers); }

    return clone;
}

void ASTQualifiedColumnsListMatcher::appendColumnName(WriteBuffer & ostr) const
{
    qualifier->appendColumnName(ostr);
    writeCString(".COLUMNS(", ostr);

    for (auto it = column_list->children.begin(); it != column_list->children.end(); ++it)
    {
        if (it != column_list->children.begin())
            writeCString(", ", ostr);

        (*it)->appendColumnName(ostr);
    }
    writeChar(')', ostr);
}

void ASTQualifiedColumnsListMatcher::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    qualifier->format(ostr, settings, state, frame);
    ostr << ".COLUMNS" << "(";

    for (ASTs::const_iterator it = column_list->children.begin(); it != column_list->children.end(); ++it)
    {
        if (it != column_list->children.begin())
            ostr << ", ";

        (*it)->format(ostr, settings, state, frame);
    }
    ostr << ")";

    if (transformers)
    {
        transformers->format(ostr, settings, state, frame);
    }
}

void ASTColumnsRegexpMatcher::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "ColumnsRegexpMatcher");
    w.writeString("pattern", getPattern());
    w.writeChild("expression", expression);
    w.writeChild("transformers", transformers);
}

void ASTColumnsListMatcher::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "ColumnsListMatcher");
    w.writeChild("expression", expression);
    w.writeChild("column_list", column_list);
    w.writeChild("transformers", transformers);
}

void ASTQualifiedColumnsRegexpMatcher::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "QualifiedColumnsRegexpMatcher");
    w.writeString("pattern", getPattern());
    w.writeChild("qualifier", qualifier);
    w.writeChild("transformers", transformers);
}

void ASTQualifiedColumnsListMatcher::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "QualifiedColumnsListMatcher");
    w.writeChild("qualifier", qualifier);
    w.writeChild("column_list", column_list);
    w.writeChild("transformers", transformers);
}

void ASTColumnsRegexpMatcher::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    if (!r.has("pattern"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'pattern' field in `ColumnsRegexpMatcher` during AST JSON deserialization");
    setPattern(r.getString("pattern"));
    expression = r.readChild("expression");
    if (expression)
        children.push_back(expression);
    transformers = r.readChildOfType<ASTColumnsTransformerList>("transformers");
    if (transformers)
        children.push_back(transformers);
}

void ASTColumnsListMatcher::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    expression = r.readChild("expression");
    if (expression)
        children.push_back(expression);
    column_list = r.readChildOfType<ASTExpressionList>("column_list");
    if (!column_list)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'column_list' field in `ColumnsListMatcher` during AST JSON deserialization");
    /// `QueryTreeBuilder` downcasts each `column_list` child with `as<ASTIdentifier &>`.
    for (const auto & column : column_list->children)
        if (!column || !column->as<ASTIdentifier>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`ColumnsListMatcher` 'column_list' must contain only identifiers during AST JSON deserialization");
    children.push_back(column_list);
    transformers = r.readChildOfType<ASTColumnsTransformerList>("transformers");
    if (transformers)
        children.push_back(transformers);
}

void ASTQualifiedColumnsRegexpMatcher::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    if (!r.has("pattern"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'pattern' field in `QualifiedColumnsRegexpMatcher` during AST JSON deserialization");
    setPattern(r.getString("pattern"));
    qualifier = r.readChildOfType<ASTIdentifier>("qualifier");
    if (!qualifier)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'qualifier' field in `QualifiedColumnsRegexpMatcher` during AST JSON deserialization");
    children.push_back(qualifier);
    transformers = r.readChildOfType<ASTColumnsTransformerList>("transformers");
    if (transformers)
        children.push_back(transformers);
}

void ASTQualifiedColumnsListMatcher::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    qualifier = r.readChildOfType<ASTIdentifier>("qualifier");
    if (!qualifier)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'qualifier' field in `QualifiedColumnsListMatcher` during AST JSON deserialization");
    children.push_back(qualifier);
    column_list = r.readChildOfType<ASTExpressionList>("column_list");
    if (!column_list)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'column_list' field in `QualifiedColumnsListMatcher` during AST JSON deserialization");
    /// `QueryTreeBuilder` downcasts each `column_list` child with `as<ASTIdentifier &>`.
    for (const auto & column : column_list->children)
        if (!column || !column->as<ASTIdentifier>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`QualifiedColumnsListMatcher` 'column_list' must contain only identifiers during AST JSON deserialization");
    children.push_back(column_list);
    transformers = r.readChildOfType<ASTColumnsTransformerList>("transformers");
    if (transformers)
        children.push_back(transformers);
}

}
