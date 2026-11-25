#pragma once

#include <cstdint>


namespace DB
{

/// Method to quote identifiers.
/// NOTE There could be differences in escaping rules inside quotes. Escaping rules may not match that required by specific external DBMS.
enum class IdentifierQuotingStyle : uint8_t
{
    Backticks, /// `clickhouse` style
    DoubleQuotes, /// "postgres" style, but with ClickHouse escaping: '\"' for an embedded quote, '\\' for a backslash
    BackticksMySQL, /// `mysql` style, most same as Backticks, but it uses '``' to escape '`'
    /// "postgres" style as PostgreSQL actually reads it: `"` is escaped by doubling it, and a backslash
    /// is a literal byte. Deliberately absent from the `show_create_query_identifier_quoting_style` value
    /// map (`SettingsEnums.cpp`): this is a dialect for queries sent out, not a `SHOW CREATE` style.
    DoubleQuotesPostgreSQL,
    /// SQLite strict identifier style: an embedded backtick is doubled, every other byte stays literal.
    /// Deliberately absent from the `show_create_query_identifier_quoting_style` value map
    /// (`SettingsEnums.cpp`), for the same reason as `DoubleQuotesPostgreSQL`: this is a dialect for
    /// queries sent out to SQLite, not a `SHOW CREATE` style - ClickHouse does not read back what it
    /// prints in it (a name containing a backslash round-trips through the regular `Backticks` style).
    BackticksSQLite,
    /// MySQL style as MySQL actually reads it: an embedded backtick is doubled, every other byte stays literal
    /// (the same rule as `BackticksSQLite`). Absent from the `show_create_query_identifier_quoting_style` value map
    /// for the same reason: `BackticksMySQL` is the `SHOW CREATE` style, which ClickHouse reads back.
    BackticksMySQLRemote,
};

enum class IdentifierQuotingRule : uint8_t
{
    /// When the identifier is a keyword listed in `DB::writeProbablyQuotedStringImpl`,
    /// or it can cause ambiguity: column names, dictionary attribute names (passed to `DB::FormatSettings::writeIdentifier` with `ambiguous=true`)
    WhenNecessary,
    /// Always quote identifiers
    Always,
    /// When the identifiers is a keyword (defined in `DB::Keyword`)
    UserDisplay,
    /// Unless the identifier contains upper-case characters.
    /// This is the rule for re-serializing a query that is sent to an external database which folds an
    /// unquoted identifier to lower case and matches a quoted one case-sensitively (PostgreSQL). Quoting a
    /// name without upper-case characters resolves to exactly the same column as leaving it unquoted, so it
    /// is always safe and it makes reserved words such as `where` or `group` survive the re-serialization,
    /// while a name that contains upper-case characters is left unquoted and keeps being folded as before -
    /// `(SELECT Foo FROM t)` has to keep resolving to the column `foo`, not to a case-sensitive `Foo`.
    ///
    /// A name that the user wrote quoted solely to preserve a mixed-case spelling (`(SELECT "Foo" FROM t)`)
    /// therefore comes out unquoted and is folded to `foo` as well. That is not a property of this rule:
    /// `ParserIdentifier` does not record whether an identifier was quoted, so `"Foo"` and `Foo` are the very
    /// same parsed identifier, and every rule that does not quote unconditionally - `WhenNecessary`, which
    /// this one replaced, included - emits it the same way. Only the `query('...')` form, which is passed to
    /// the external database verbatim, can express a case-sensitive mixed-case identifier.
    AlwaysUnlessUpperCase,
};
}
