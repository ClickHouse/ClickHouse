#pragma once

#include <span>
#include <functional>
#include <iosfwd>
#include <string_view>
#include <vector>
#include <Client/LineEditor/Color.h>
#include <Core/Types.h>


namespace boost::program_options
{
class options_description;
}

namespace DB
{

class ASTInsertQuery;
class Context;
struct Settings;

/// A copy of `settings` containing only the knobs that select the network compression codec
/// (`network_compression_method`, `network_zstd_compression_level` and the codec-validation flags),
/// and only those of them that were actually changed.
///
/// Helper queries issued by the client itself (autocomplete, documentation lookup, metadata for the AI
/// mode) must honor the user's choice of the network codec, but they must not inherit the rest of the
/// session settings: `Connection::sendQuery` serializes every changed setting into the query packet, so
/// passing the whole session would make such a query run under, for example, a non-default `dialect`.
///
/// `dialect = 'clickhouse'` is additionally forced explicitly: dropping the session `dialect` is not
/// enough, because the server takes the parser from the effective `dialect` of the authenticated user,
/// which a settings profile may itself default to Kusto or PromQL.
///
/// `compatibility` is forwarded and the values it derived are kept but marked unchanged: they still select
/// the client-side network codec, while the server re-derives them from `compatibility` itself — serializing
/// them explicitly would break under a profile that pins them as read-only. This mirrors what
/// `ClientBase::settingsWithoutCompatibilityDerived` does for ordinary queries.
Settings networkCompressionSettings(const Settings & settings);

/// Should we celebrate a bit?
bool isNewYearMode();

bool isChineseNewYearMode(const String & local_tz);

std::string getChineseZodiac();

bool isCloudEndpoint(const std::string & host);

/// Colors a whole interactive client command (e.g. `\jobs`) with one color; see the definition.
/// Returns false when the input is not exactly one such command, leaving it to the SQL highlighter.
bool highlightClientCommand(
    const String & query, std::vector<LineEditor::Color> & colors, std::span<const std::string_view> command_names);

/// When `lexer_fallback` is set, input that cannot be parsed as complete queries (e.g. the query
/// fragments found in the documentation) is highlighted token-by-token using the lexer instead of being
/// left unhighlighted. The line editor keeps the default (parser-only) behaviour.
/// If `last_is_delimiter` is not null, it is set to whether the query ends with a delimiter (and left
/// intact if the query ends with whitespace).
void highlight(const String & query, std::vector<LineEditor::Color> & colors, const Context & context, int cursor_position, bool rainbow_parentheses, bool * last_is_delimiter, bool lexer_fallback = false);
String highlighted(const String & query, const Context & context, bool rainbow_parentheses, bool lexer_fallback = false);

String formatQuery(String query);

/// The end of the data of an `INSERT` that is written in the text of the queries right after the query (`insert_ast`,
/// parsed from a text that ends at `all_queries_end`). The parser does not read the data, so the next query of the
/// text is found this way: the rows of `VALUES` are skipped up to a semicolon, and the data in another format ends
/// at an empty line. Without either of them, the data is the rest of the text.
const char * findEndOfInlineInsertData(const ASTInsertQuery & insert_ast, const char * all_queries_end);

void skipSpacesAndComments(const char*& pos, const char* end, std::function<void(std::string_view)> comment_callback);

/// Some libraries print only to a `std::ostream`: `boost::program_options` prints the description of the options,
/// and Poco prints the usage of a program. This gives `print` a stream and returns what was printed to it,
/// to be written to a `WriteBuffer`. It is the only place where the client uses a standard stream for its output.
String printToString(const std::function<void(std::ostream &)> & print);

/// The description of the options as `boost::program_options` prints it, for the help message.
String formatOptionsDescription(const boost::program_options::options_description & description);

}
