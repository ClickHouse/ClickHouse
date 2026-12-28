#include <Common/SipHash.h>
#include <Common/checkStackSize.h>
#include <Common/FieldVisitorDump.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FieldVisitorHash.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFormatting.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

void ASTLiteral::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    const char * prefix = "Literal_";
    hash_state.update(prefix, strlen(prefix));
    applyVisitor(FieldVisitorHash(hash_state), value);
    if (!ignore_aliases)
        ASTWithAlias::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTLiteral::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "Literal");
    w.writeFieldValue("value", value);
    w.writeAlias(*this);
}

void ASTLiteral::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    /// A `Literal` always requires an explicit `value` key (a NULL literal is written
    /// with an explicit `value`), so reject input that omits it instead of silently
    /// deserializing as a NULL literal, which the SQL parser cannot produce.
    if (!r.has("value"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing required 'value' key for Literal during AST JSON deserialization");
    value = r.readField("value");
    r.readAlias(*this);
}

String ASTLiteral::getID(char delim) const
{
    return "Literal" + (delim + applyVisitor(FieldVisitorDump(), value));
}

ASTPtr ASTLiteral::clone() const
{
    /// The copy constructor clears the token-info bit - see `ASTLiteral(const ASTLiteral &)`.
    auto res = make_intrusive<ASTLiteral>(*this);
    res->unique_column_name = {};
    return res;
}

namespace
{

/// Writes 'tuple' word before tuple literals for backward compatibility reasons.
class FieldVisitorToColumnName : public StaticVisitor<String>
{
public:
    template<typename T>
    String operator() (const T & x) const { return visitor(x); }

private:
    FieldVisitorToString visitor;
};

template<>
String FieldVisitorToColumnName::operator() (const Tuple & x) const
{
    checkStackSize();

    WriteBufferFromOwnString wb;

    wb << "tuple(";
    for (auto it = x.begin(); it != x.end(); ++it)
    {
        if (it != x.begin())
            wb << ", ";
        wb << applyVisitor(*this, *it);
    }
    wb << ')';

    return wb.str();
}

}

void ASTLiteral::appendColumnNameImpl(WriteBuffer & ostr) const
{
    if (getUseLegacyColumnNameOfTuple())
    {
        appendColumnNameImplLegacy(ostr);
        return;
    }

    /// 100 - just arbitrary value.
    constexpr auto min_elements_for_hashing = 100;

    /// Special case for very large arrays and tuples. Instead of listing all elements, will use hash of them.
    /// (Otherwise column name will be too long, that will lead to significant slowdown of expression analysis.)
    auto type = value.getType();
    if ((type == Field::Types::Array && value.safeGet<Array>().size() > min_elements_for_hashing)
        || (type == Field::Types::Tuple && value.safeGet<Tuple>().size() > min_elements_for_hashing))
    {
        SipHash hash;
        applyVisitor(FieldVisitorHash(hash), value);
        UInt64 low = 0;
        UInt64 high = 0;
        hash.get128(low, high);

        writeCString(type == Field::Types::Array ? "__array_" : "__tuple_", ostr);
        writeText(low, ostr);
        ostr.write('_');
        writeText(high, ostr);
    }
    else
    {
        /// Shortcut for huge AST. The `FieldVisitorToString` becomes expensive
        /// for tons of literals as it creates temporary String.
        if (value.getType() == Field::Types::String)
        {
            writeQuoted(value.safeGet<String>(), ostr);
        }
        else
        {
            String column_name = applyVisitor(FieldVisitorToString(), value);
            writeString(column_name, ostr);
        }
    }
}

void ASTLiteral::appendColumnNameImplLegacy(WriteBuffer & ostr) const
{
    /// 100 - just arbitrary value.
    constexpr auto min_elements_for_hashing = 100;

    /// Special case for very large arrays. Instead of listing all elements, will use hash of them.
    /// (Otherwise column name will be too long, that will lead to significant slowdown of expression analysis.)
    auto type = value.getType();
    if ((type == Field::Types::Array && value.safeGet<Array>().size() > min_elements_for_hashing))
    {
        SipHash hash;
        applyVisitor(FieldVisitorHash(hash), value);
        UInt64 low = 0;
        UInt64 high = 0;
        hash.get128(low, high);

        writeCString("__array_", ostr);
        writeText(low, ostr);
        ostr.write('_');
        writeText(high, ostr);
    }
    else
    {
        String column_name = applyVisitor(FieldVisitorToColumnName(), value);
        writeString(column_name, ostr);
    }
}

/// Base for the visitors that print a `Field` as a literal of a particular external dialect.
///
/// Everything except strings and containers is printed exactly like `FieldVisitorToString` does.
/// Container literals (`Tuple` / `Object`) are handled here so that the visitor recurses into
/// itself instead of falling back to `FieldVisitorToString`: once a target dialect is selected,
/// nested strings (e.g. the elements of an `IN` tuple) have to stay in that dialect all the way
/// down. Literals that only have a ClickHouse-specific text form (`Array` / `Map`, and tuples with
/// fewer than two elements, which can only be written as `tuple(...)`) are rejected: the external
/// database would fail to parse them, or worse, parse them into something else. Normally such
/// literals never reach the formatting stage (`isCompatible` keeps the predicates that carry them
/// out of the pushed-down query), so throwing here fails a query that would otherwise be sent to
/// the external database as broken SQL - e.g. a user-provided `(SELECT ...)` table argument, which
/// is formatted from the raw AST. `Derived` only has to provide `operator()` for `String` and
/// a `dialect_name` constant.
template <typename Derived>
class FieldVisitorToStringForDialect : public StaticVisitor<String>
{
public:
    template <typename T>
    String operator() (const T & x) const { return visitor(x); }

    [[noreturn]] String operator() (const Array &) const
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot format an Array literal for {}: it has no syntax for such literals; "
            "the predicate can only be evaluated by ClickHouse", Derived::dialect_name);
    }

    [[noreturn]] String operator() (const Map &) const
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot format a Map literal for {}: it has no syntax for such literals; "
            "the predicate can only be evaluated by ClickHouse", Derived::dialect_name);
    }

    String operator() (const Tuple & x) const
    {
        /// A tuple with fewer than two elements has no plain parenthesized form: it could only be
        /// written back with the explicit `tuple` function, which is ClickHouse syntax that the
        /// external database does not understand.
        if (x.size() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot format a tuple with fewer than two elements for {}: it can only be written "
                "in ClickHouse-specific syntax; the predicate can only be evaluated by ClickHouse",
                Derived::dialect_name);
        return formatContainer(x, "(", ")");
    }

    String operator() (const Object & x) const
    {
        checkStackSize();
        /// Like `FieldVisitorToString`: an Object is written as a string containing valid JSON,
        /// but the string itself has to be quoted with the rules of the target dialect.
        return derived()(convertObjectToString(x));
    }

    String operator() (const ObjectWithSource & x) const
    {
        return derived()(x.getSource());
    }

private:
    FieldVisitorToString visitor;

    [[nodiscard]] const Derived & derived() const { return static_cast<const Derived &>(*this); }

    template <typename Container>
    String formatContainer(const Container & x, const char * prefix, const char * suffix) const
    {
        checkStackSize();

        WriteBufferFromOwnString wb;
        wb << prefix;
        for (auto it = x.begin(); it != x.end(); ++it)
        {
            if (it != x.begin())
                wb << ", ";
            wb << applyVisitor(derived(), *it);
        }
        wb << suffix;
        return wb.str();
    }
};

/// Like `FieldVisitorToString`, but strings are escaped so that PostgreSQL reads back exactly the
/// original bytes (`writeQuotedStringPostgreSQLLossless`).
class FieldVisitorToStringPostgreSQL : public FieldVisitorToStringForDialect<FieldVisitorToStringPostgreSQL>
{
public:
    static constexpr const char * dialect_name = "PostgreSQL";

    using FieldVisitorToStringForDialect<FieldVisitorToStringPostgreSQL>::operator();

    String operator() (const String & x) const
    {
        /// A NUL byte cannot appear in a PostgreSQL string value (see `writeQuotedStringPostgreSQLLossless`).
        /// Predicates with such literals are normally not pushed down (`isCompatible` rejects them), so
        /// reaching here means we are about to emit a literal that cannot match: fail explicitly rather
        /// than silently produce wrong results.
        if (x.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot push down a predicate to PostgreSQL: a string literal contains a NUL byte, "
                "which cannot be represented in a PostgreSQL string value");

        WriteBufferFromOwnString wb;
        writeQuotedStringPostgreSQLLossless(x, wb);
        return wb.str();
    }
};

/// Like `FieldVisitorToString`, but strings are escaped with SQLite rules (`writeQuotedStringSQLite`).
class FieldVisitorToStringSQLite : public FieldVisitorToStringForDialect<FieldVisitorToStringSQLite>
{
public:
    static constexpr const char * dialect_name = "SQLite";

    using FieldVisitorToStringForDialect<FieldVisitorToStringSQLite>::operator();

    String operator() (const String & x) const
    {
        /// A NUL byte cannot be represented in a SQLite string literal (see `writeQuotedStringSQLite`).
        /// Predicates with such literals are normally not pushed down (`isCompatible` rejects them), so
        /// reaching here means we are about to emit a literal that cannot match: fail explicitly rather
        /// than silently produce wrong results.
        if (x.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot push down a predicate to SQLite: a string literal contains a NUL byte, "
                "which cannot be represented in a SQLite string literal");

        WriteBufferFromOwnString wb;
        writeQuotedStringSQLite(x, wb);
        return wb.str();
    }
};

/// Like `FieldVisitorToString`, but strings are written as MySQL string literals (`writeQuotedStringMySQL`).
/// MySQL reads a NUL byte written as `\0` back, so there is nothing to reject here.
class FieldVisitorToStringMySQL : public FieldVisitorToStringForDialect<FieldVisitorToStringMySQL>
{
public:
    static constexpr const char * dialect_name = "MySQL";

    using FieldVisitorToStringForDialect<FieldVisitorToStringMySQL>::operator();

    String operator() (const String & x) const
    {
        WriteBufferFromOwnString wb;
        writeQuotedStringMySQL(x, wb);
        return wb.str();
    }
};

/// Like `FieldVisitorToString`, but for Transact-SQL (Microsoft SQL Server).
///
/// A boolean is 1 or 0, because there are no boolean literals.
///
/// In a string literal only ' is escaped, as ''; there are no escape sequences. A literal without the `N`
/// prefix is converted to the code page of the database, which replaces the characters that the code page
/// does not have, so a string with non-ASCII bytes is written as a Unicode literal N'...'. An ASCII string
/// is written without the prefix: comparing a `varchar` column with a Unicode literal converts the column,
/// which may keep SQL Server from using an index.
///
/// Two things cannot be written: a NUL byte, and a backslash right before a line break - SQL Server takes
/// it for a continuation of the literal on the next line and removes both.
class FieldVisitorToStringMSSQL : public FieldVisitorToStringForDialect<FieldVisitorToStringMSSQL>
{
public:
    static constexpr const char * dialect_name = "SQL Server";

    using FieldVisitorToStringForDialect<FieldVisitorToStringMSSQL>::operator();

    String operator() (const bool & x) const
    {
        return x ? "1" : "0";
    }

    String operator() (const String & x) const
    {
        /// Predicates with such literals are normally not pushed down (`isCompatible` rejects them), so
        /// reaching here means we are about to emit a literal that SQL Server reads as another string:
        /// fail explicitly rather than silently produce wrong results.
        if (x.contains('\0') || x.contains("\\\n") || x.contains("\\\r"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot push down a predicate to SQL Server: a string literal contains a NUL byte or a backslash "
                "before a line break, which cannot be represented in a string literal of SQL Server");

        const bool is_ascii = std::ranges::all_of(x, [](char c) { return static_cast<unsigned char>(c) < 0x80; });

        WriteBufferFromOwnString wb;
        if (!is_ascii)
            writeChar('N', wb);

        writeChar('\'', wb);
        for (char c : x)
        {
            if (c == '\'')
                writeChar('\'', wb);
            writeChar(c, wb);
        }
        writeChar('\'', wb);
        return wb.str();
    }
};

namespace
{

/// Writes the same text as FieldVisitorToString. If an array, tuple or map followed by `suffix` does not fit
/// on the current line, its elements start on new lines (see ASTFormatting.h).
void formatWrappedField(
    const Field & value, WriteBuffer & ostr, IAST::FormatState & state, IAST::FormatStateStacked frame, std::string_view suffix = {})
{
    const FieldVector * elements = nullptr;
    std::string_view open = "[";
    char close = ']';
    switch (value.getType())
    {
        case Field::Types::Array:
            elements = &value.safeGet<Array>();
            break;
        case Field::Types::Map:
            elements = &value.safeGet<Map>();
            break;
        case Field::Types::Tuple:
            elements = &value.safeGet<Tuple>();
            /// A tuple of one element needs the explicit function, otherwise it is parsed back as a plain value.
            open = elements->size() > 1 ? "(" : "tuple(";
            close = ')';
            break;
        default:
            break;
    }

    String text = applyVisitor(FieldVisitorToString(), value);
    if (!elements || elements->empty() || !shouldWrapAST(ostr, state, frame, [&] { return text + String(suffix); }))
    {
        ostr << text;
        return;
    }

    checkStackSize();
    const bool pack = std::ranges::none_of(*elements, [](const Field & element)
    {
        const auto type = element.getType();
        return type == Field::Types::Array || type == Field::Types::Tuple || type == Field::Types::Map;
    });
    ++frame.indent;
    ostr << open;
    writeASTNewLine(ostr, frame.indent);
    for (size_t i = 0; i < elements->size(); ++i)
    {
        if (i != 0)
        {
            ostr << ',';
            String next_item = pack ? applyVisitor(FieldVisitorToString(), (*elements)[i]) : "";
            if (pack && i + 1 < elements->size())
                next_item += ',';
            writeASTListSpace(ostr, state, frame.indent, /*wrap=*/ true, next_item);
        }
        formatWrappedField((*elements)[i], ostr, state, frame);
    }
    writeASTNewLine(ostr, frame.indent - 1);
    ostr << close;
}

}

void ASTLiteral::formatImplWithoutAlias(
    WriteBuffer & ostr, const FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame) const
{
    switch (settings.literal_escaping_style)
    {
        case LiteralEscapingStyle::Regular:
        {
            /// The alias is written right after the literal, so it has to fit on the line too.
            String alias_text;
            if (state.formatting && !alias.empty())
            {
                WriteBufferFromOwnString out;
                out << " AS ";
                settings.writeIdentifier(out, alias, /*ambiguous=*/false);
                alias_text = std::move(out.str());
            }
            formatWrappedField(value, ostr, state, frame, alias_text);
            break;
        }
        case LiteralEscapingStyle::PostgreSQL:
            ostr << applyVisitor(FieldVisitorToStringPostgreSQL(), value);
            break;
        case LiteralEscapingStyle::SQLite:
            ostr << applyVisitor(FieldVisitorToStringSQLite(), value);
            break;
        case LiteralEscapingStyle::MySQL:
            ostr << applyVisitor(FieldVisitorToStringMySQL(), value);
            break;
        case LiteralEscapingStyle::MSSQL:
            ostr << applyVisitor(FieldVisitorToStringMSSQL(), value);
            break;
    }
}

}
