#include <Common/SipHash.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTQueryParameter.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <iostream>

namespace DB
{

ASTWithAlias::ASTWithAlias() = default;
ASTWithAlias::~ASTWithAlias() = default;
ASTWithAlias::ASTWithAlias(const ASTWithAlias &) = default;
ASTWithAlias & ASTWithAlias::operator=(const ASTWithAlias &) = default;

static void writeAlias(const String & name, WriteBuffer & ostr, const ASTWithAlias::FormatSettings & settings)
{
    ostr << " AS ";
    settings.writeIdentifier(ostr, name, /*ambiguous=*/false);
}

static void writeParametrisedAlias(const ASTQueryParameter & alias, WriteBuffer & ostr, const ASTWithAlias::FormatSettings & settings)
{
    ostr << " AS ";
    alias.format(ostr, settings);
}


void ASTWithAlias::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    const bool has_alias = !alias.empty() || parametrised_alias;
    const auto write_alias = [&]
    {
        if (parametrised_alias)
            writeParametrisedAlias(*parametrised_alias, ostr, settings);
        else
            writeAlias(alias, ostr, settings);
    };

    /// This is needed for distributed queries with the old analyzer. Remove it after removing the old analyzer.
    /// If we have previously output this node elsewhere in the query, now it is enough to output only the alias.
    if (settings.collapse_identical_nodes_to_aliases && !alias.empty() && !state.printed_asts_with_alias.emplace(frame.current_select, alias, getTreeHash(/*ignore_aliases=*/ true)).second)
    {
        settings.writeIdentifier(ostr, alias, /*ambiguous=*/false);
    }
    else if (frame.parenthesize_alias_inner_only && has_alias)
    {
        /// `IAST::format` deferred parens emission to us so we can produce `(expr) AS alias`
        /// instead of `(expr AS alias)`. At the top level of an expression / SELECT element /
        /// WHERE clause the latter re-formats to the former because the outer parens are not
        /// needed. Inside an operator chain `IAST::format` keeps the parens itself, producing
        /// `(expr AS alias)` so the alias does not terminate the SELECT element parser early.
        ostr.write('(');
        FormatStateStacked inner = frame;
        inner.parenthesize_alias_inner_only = false;
        inner.need_parens = false;
        formatImplWithoutAlias(ostr, settings, state, inner);
        ostr.write(')');
        write_alias();
    }
    else
    {
        /// When the parent operator requires parentheses around this expression and the
        /// expression has an alias, wrap the entire `expr AS alias` in parentheses.
        /// Without the wrap, `a AND b AS x AND c` would re-parse with the alias attached
        /// to `b` only instead of to `(a AND b)`. After re-parsing, the parser sets
        /// `parenthesized=true` on the aliased node; the next format goes through the
        /// `parenthesize_alias_inner_only` branch above.
        const bool wrap_around_alias = frame.need_parens && has_alias;
        if (wrap_around_alias)
        {
            ostr.write('(');
            frame.need_parens = false;
            /// The `(` just emitted already isolates this `expr AS alias` from an enclosing
            /// function-argument list, so a descendant IN must not add isolating parens of its own.
            frame.current_function = nullptr;
            frame.list_element_index = 0;
        }
        formatImplWithoutAlias(ostr, settings, state, frame);
        if (has_alias)
            write_alias();
        if (wrap_around_alias)
            ostr.write(')');
    }
}

void ASTWithAlias::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// Length-prefixed, otherwise the alias runs into whatever `getID` writes next and two different
    /// nodes can produce the same byte stream: `fooIdentifier_bar` and `bar AS Identifier_foo` both
    /// hash `Identifier_fooIdentifier_bar`.
    if (!alias.empty() && !ignore_aliases)
    {
        hash_state.update(alias.size());
        hash_state.update(alias);
    }
    if (parametrised_alias && !ignore_aliases)
        parametrised_alias->updateTreeHash(hash_state, ignore_aliases);

    /// `prefer_alias_to_column_name` decides which name the column gets, see `appendColumnName`.
    /// It is a part of the alias state, so the alias-insensitive hash (used to deduplicate
    /// identical expressions and subqueries) must not depend on it either.
    if (!ignore_aliases)
        hash_state.update(preferAliasToColumnName());

    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTWithAlias::copyAliasesFrom(const ASTWithAlias & other)
{
    if (other.alias.empty() && !other.parametrised_alias)
        return;
    setAlias(other.alias);
    parametrised_alias = other.parametrised_alias;
}

void ASTWithAlias::copyAliasesFrom(const IAST & other)
{
    if (const auto * other_with_alias = dynamic_cast<const ASTWithAlias *>(&other))
        copyAliasesFrom(*other_with_alias);
}

void ASTWithAlias::appendColumnName(WriteBuffer & ostr) const
{
    if (preferAliasToColumnName() && !alias.empty())
        writeString(alias, ostr);
    else
        appendColumnNameImpl(ostr);
}

void ASTWithAlias::appendColumnNameWithoutAlias(WriteBuffer & ostr) const
{
    appendColumnNameImpl(ostr);
}

}
