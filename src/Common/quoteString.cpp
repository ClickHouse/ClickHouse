#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>


namespace DB
{
String quoteString(std::string_view x)
{
    String res(2 + x.size(), '\0');
    WriteBufferFromString wb(res);
    writeQuotedString(x, wb);
    return res;
}

String quoteStringSingleQuoteWithSingleQuote(std::string_view x)
{
    String res(2 + x.size(), '\0');
    WriteBufferFromString wb(res);
    writeQuotedStringPostgreSQL(x, wb);
    return res;
}


String quoteStringPostgreSQL(std::string_view x)
{
    WriteBufferFromOwnString wb;
    writeQuotedStringPostgreSQLLossless(x, wb);
    return wb.str();
}


String doubleQuoteString(std::string_view x)
{
    String res(2 + x.size(), '\0');
    WriteBufferFromString wb(res);
    writeDoubleQuotedString(x, wb);
    return res;
}


String doubleQuoteStringPostgreSQL(std::string_view x)
{
    WriteBufferFromOwnString wb;
    writeDoubleQuotedStringPostgreSQL(x, wb);
    return wb.str();
}


String doubleQuoteStringSQLite(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        writeDoubleQuotedStringSQLite(x, wb);
    }
    return res;
}


String backQuote(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        writeBackQuotedString(x, wb);
    }
    return res;
}


String backQuoteIfNeed(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        writeProbablyBackQuotedString(x, wb);
    }
    return res;
}


String backQuoteIfNeedInTypeName(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        writeProbablyBackQuotedStringInTypeName(x, wb);
    }
    return res;
}


String backQuoteIfNotBareWord(std::string_view x)
{
    bool is_bare_word = !x.empty() && isValidIdentifierBegin(x[0]) && std::all_of(x.begin() + 1, x.end(), isWordCharASCII);
    if (is_bare_word)
        return String(x);
    return backQuote(x);
}


String backQuoteMySQL(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        /// MySQL reads a backquoted identifier like SQLite: only a doubled backtick is an escape.
        writeBackQuotedStringSQLite(x, wb);
    }
    return res;
}

String backQuoteSQLite(std::string_view x)
{
    String res(2 + x.size(), '\0');
    {
        WriteBufferFromString wb(res);
        writeBackQuotedStringSQLite(x, wb);
    }
    return res;
}
}
