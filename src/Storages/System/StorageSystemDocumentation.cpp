#include <Storages/System/StorageSystemDocumentation.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Columns/IColumn.h>
#include <Common/AsynchronousMetrics.h>
#include <Common/CurrentMetrics.h>
#include <Common/Documentation.h>
#include <Common/Exception.h>
#include <Common/FunctionDocumentation.h>
#include <Common/Logger.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/re2.h>
#include <Compression/CompressionFactory.h>
#include <Core/Field.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsChangesHistory.h>
#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseMemory.h>
#include <Databases/IDatabase.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Disks/DiskFactory.h>
#include <Formats/FormatFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/IAST.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserRegistry.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/System/StorageSystemAsynchronousMetrics.h>
#include <Storages/System/attachSystemTables.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <algorithm>
#include <source_location>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Poco/String.h>
#include <boost/algorithm/string/trim.hpp>


namespace DB
{

namespace
{

/// The kind of the documented entity. The numeric values are part of the on-the-wire schema and must be kept stable.
enum class EntityType : int8_t
{
    Function = 1,
    AggregateFunction = 2,
    TableFunction = 3,
    TableEngine = 4,
    DatabaseEngine = 5,
    DataType = 6,
    DictionaryLayout = 7,
    DictionarySource = 8,
    AggregateFunctionCombinator = 9,
    DataSkippingIndex = 10,
    DiskType = 11,
    Setting = 12,
    MergeTreeSetting = 13,
    ServerSetting = 14,
    Format = 15,
    CompressionCodec = 16,
    ProfileEvent = 17,
    CurrentMetric = 18,
    AsynchronousMetric = 19,
    SystemTable = 20,
    Statement = 21,
    WindowFunction = 22,
};

std::vector<std::pair<String, Int8>> getTypeEnumValues()
{
    return {
        {"Function", static_cast<Int8>(EntityType::Function)},
        {"Aggregate Function", static_cast<Int8>(EntityType::AggregateFunction)},
        {"Table Function", static_cast<Int8>(EntityType::TableFunction)},
        {"Table Engine", static_cast<Int8>(EntityType::TableEngine)},
        {"Database Engine", static_cast<Int8>(EntityType::DatabaseEngine)},
        {"Data Type", static_cast<Int8>(EntityType::DataType)},
        {"Dictionary Layout", static_cast<Int8>(EntityType::DictionaryLayout)},
        {"Dictionary Source", static_cast<Int8>(EntityType::DictionarySource)},
        {"Aggregate Function Combinator", static_cast<Int8>(EntityType::AggregateFunctionCombinator)},
        {"Data Skipping Index", static_cast<Int8>(EntityType::DataSkippingIndex)},
        {"Disk Type", static_cast<Int8>(EntityType::DiskType)},
        {"Setting", static_cast<Int8>(EntityType::Setting)},
        {"MergeTree Setting", static_cast<Int8>(EntityType::MergeTreeSetting)},
        {"Server Setting", static_cast<Int8>(EntityType::ServerSetting)},
        {"Format", static_cast<Int8>(EntityType::Format)},
        {"Compression Codec", static_cast<Int8>(EntityType::CompressionCodec)},
        {"Profile Event", static_cast<Int8>(EntityType::ProfileEvent)},
        {"Current Metric", static_cast<Int8>(EntityType::CurrentMetric)},
        {"Asynchronous Metric", static_cast<Int8>(EntityType::AsynchronousMetric)},
        {"System Table", static_cast<Int8>(EntityType::SystemTable)},
        {"Statement", static_cast<Int8>(EntityType::Statement)},
        {"Window Function", static_cast<Int8>(EntityType::WindowFunction)},
    };
}

/// The source files of the entity groups that are documented in a single source file each, where the documentation
/// is not carried by a `Documentation` object (so the path cannot be captured automatically). Relative to the
/// repository root, consistent with the normalized `source` of the documentation objects.
constexpr std::string_view SETTINGS_SOURCE = "src/Core/Settings.cpp";
constexpr std::string_view MERGE_TREE_SETTINGS_SOURCE = "src/Storages/MergeTree/MergeTreeSettings.cpp";
constexpr std::string_view SERVER_SETTINGS_SOURCE = "src/Core/ServerSettings.cpp";
constexpr std::string_view PROFILE_EVENTS_SOURCE = "src/Common/ProfileEvents.cpp";
constexpr std::string_view CURRENT_METRICS_SOURCE = "src/Common/CurrentMetrics.cpp";

constexpr std::pair<std::string_view, std::string_view> ASYNCHRONOUS_METRIC_DOCUMENTATION[] =
{
#include <Common/AsynchronousMetricDocumentation.inc>
};

/// The source paths captured by `std::source_location` (in `Documentation`/`FunctionDocumentation`) are produced by
/// the compiler: relative to the repository root when the build remaps source paths (`ENABLE_BUILD_PATH_MAPPING`,
/// the default for non-debug builds) and absolute otherwise. To always expose a repository-relative path, we derive
/// the build-time source-root prefix once from the known relative path of this very file and strip it.
String makeRepoRelative(const char * source)
{
    static constexpr std::string_view this_file = "src/Storages/System/StorageSystemDocumentation.cpp";
    /// Derive the build-time source-root prefix once: it is this file's compiled path with the known relative
    /// tail removed (empty when the build already maps source paths to be repository-relative). The compiled path
    /// always ends with `this_file` because the path prefix-map only ever strips a leading prefix, never the tail,
    /// so the leading part before the tail is exactly the prefix to strip from every other captured path.
    static const std::string prefix = []
    {
        const std::string_view full = std::source_location::current().file_name();
        return std::string(full.substr(0, full.size() - this_file.size()));
    }();

    if (source == nullptr)
        return {};

    std::string_view path(source);
    /// Strip the source-root prefix if present. No `prefix.empty()` guard: an empty prefix (when the build already
    /// maps source paths to be repository-relative) is a prefix of everything and `remove_prefix(0)` is a no-op, and
    /// the guard would be provably dead code in such a build (`prefix` is a compile-time constant) — see -Wunreachable-code.
    if (path.starts_with(prefix))
        path.remove_prefix(prefix.size());

    /// A `Documentation`/`FunctionDocumentation` that was default-initialized without braces (`FunctionDocumentation
    /// doc;`) records the header of its `source` field instead of the construction site. Treat that as unknown rather
    /// than reporting a misleading path; the documented entity should be built with braced initialization.
    if (path == "src/Common/FunctionDocumentation.h" || path == "src/Common/Documentation.h")
        return {};

    return String(path);
}

/// Detects whether a description is the full body of a reference page rather than a short summary.
/// Components whose website pages are autogenerated verbatim from the embedded documentation (table engines,
/// database engines, data types, formats, table functions, dictionary sources and layouts) keep the entire page
/// in `description`, and such a page contains either a Markdown H1 or its own Markdown section headers, which per
/// the documentation conventions carry an explicit `{#anchor}`. The structured metadata fields (`syntax`,
/// `examples`, `related`, ...) then only restate parts of the page in a machine-readable form, so appending
/// sections composed from them would duplicate material the page body already covers. An H1 unambiguously
/// identifies a complete page; for lower-level headings, the anchor requirement distinguishes a page section
/// header from an incidental header inside a short summary. Headers inside fenced code blocks do not count.
bool isFullPageDescription(std::string_view description)
{
    bool in_code_block = false;
    while (!description.empty())
    {
        const size_t eol = description.find('\n');
        const std::string_view line = description.substr(0, eol);

        if (line.starts_with("```"))
        {
            in_code_block = !in_code_block;
        }
        else if (!in_code_block)
        {
            const size_t hashes = line.find_first_not_of('#');
            if (hashes == 1 && line[hashes] == ' ')
                return true;
            if (hashes >= 2 && hashes <= 6 && line[hashes] == ' ' && line.contains("{#"))
                return true;
        }

        if (eol == std::string_view::npos)
            break;
        description.remove_prefix(eol + 1);
    }
    return false;
}

std::string_view trimMarkdownLine(std::string_view line)
{
    while (!line.empty() && isWhitespaceASCII(line.front()))
        line.remove_prefix(1);
    while (!line.empty() && isWhitespaceASCII(line.back()))
        line.remove_suffix(1);
    return line;
}

std::string_view trimMarkdownSectionLabel(std::string_view line)
{
    line = trimMarkdownLine(line);

    const size_t hashes = line.find_first_not_of('#');
    if (hashes != 0 && hashes != std::string_view::npos)
        line = trimMarkdownLine(line.substr(hashes));

    const size_t anchor = line.find(" {#");
    if (anchor != std::string_view::npos && line.ends_with('}'))
        line = trimMarkdownLine(line.substr(0, anchor));

    if (line.size() >= 4 && line.starts_with("**") && line.ends_with("**"))
        line = trimMarkdownLine(line.substr(2, line.size() - 4));

    if (line.ends_with(':'))
        line = trimMarkdownLine(line.substr(0, line.size() - 1));

    return line;
}

bool isSyntaxSectionLabel(std::string_view line)
{
    return equalsCaseInsensitive(trimMarkdownSectionLabel(line), "syntax");
}

bool isRelatedSectionLabel(std::string_view line)
{
    line = trimMarkdownSectionLabel(line);
    return equalsCaseInsensitive(line, "related")
        || equalsCaseInsensitive(line, "related content")
        || equalsCaseInsensitive(line, "related statements")
        || equalsCaseInsensitive(line, "see also");
}

/// Detects syntax which is already documented by a Markdown section or by prose immediately introducing an SQL block.
bool descriptionDocumentsSyntax(std::string_view description)
{
    bool in_code_block = false;
    bool syntax_block_follows = false;
    while (!description.empty())
    {
        const size_t eol = description.find('\n');
        const std::string_view line = trimMarkdownLine(description.substr(0, eol));

        if (line.starts_with("```"))
        {
            const bool is_sql_fence = equalsCaseInsensitive(line, "```sql");
            if (!in_code_block && syntax_block_follows && is_sql_fence)
                return true;
            in_code_block = !in_code_block;
            syntax_block_follows = false;
        }
        else if (!in_code_block && !line.empty())
        {
            if (isSyntaxSectionLabel(line))
                return true;
            syntax_block_follows = toLowerCopyASCII(line).ends_with("syntax:");
        }

        if (eol == std::string_view::npos)
            break;
        description.remove_prefix(eol + 1);
    }
    return false;
}

/// Detects an existing cross-reference section, whose entries should remain the source of truth for the page.
bool descriptionDocumentsRelated(std::string_view description)
{
    bool in_code_block = false;
    while (!description.empty())
    {
        const size_t eol = description.find('\n');
        const std::string_view line = trimMarkdownLine(description.substr(0, eol));

        if (line.starts_with("```"))
            in_code_block = !in_code_block;
        else if (!in_code_block && isRelatedSectionLabel(line))
            return true;

        if (eol == std::string_view::npos)
            break;
        description.remove_prefix(eol + 1);
    }
    return false;
}

/// Assembles the individual structured parts of an entity's embedded documentation into a single Markdown document,
/// in the same shape as it appears on the website. Empty parts are omitted.
String composeMarkdown(
    const String & description,
    const String & syntax,
    const String & arguments,
    const String & parameters,
    const String & returned_value,
    const String & examples,
    const String & introduced_in,
    const String & parent,
    const std::vector<String> & related)
{
    String result = boost::algorithm::trim_copy(description);

    auto add_block = [&](std::string_view title, const String & body, bool as_code)
    {
        const String trimmed = boost::algorithm::trim_copy(body);
        if (trimmed.empty())
            return;
        if (!result.empty())
            result += "\n\n";
        result += "**";
        result += title;
        result += "**\n\n";
        if (as_code)
            result += "```sql\n" + trimmed + "\n```";
        else
            result += trimmed;
    };

    const String trimmed_syntax = boost::algorithm::trim_copy(syntax);
    /// Do not append structured syntax when the description already documents it, whether verbatim or as a
    /// dedicated Markdown section whose formatting or punctuation differs from the structured representation.
    if (!trimmed_syntax.empty() && !descriptionDocumentsSyntax(result) && !result.contains(trimmed_syntax))
        add_block("Syntax", trimmed_syntax, /*as_code=*/ true);
    add_block("Arguments", arguments, /*as_code=*/ false);
    add_block("Parameters", parameters, /*as_code=*/ false);
    add_block("Returned value", returned_value, /*as_code=*/ false);
    add_block("Examples", examples, /*as_code=*/ false);

    const String introduced = boost::algorithm::trim_copy(introduced_in);
    if (!introduced.empty())
    {
        if (!result.empty())
            result += "\n\n";
        result += "**Introduced in:** " + introduced;
    }

    const String enclosing = boost::algorithm::trim_copy(parent);
    if (!enclosing.empty())
    {
        if (!result.empty())
            result += "\n\n";
        result += "**Part of:** `" + enclosing + "`";
    }

    if (!related.empty() && !descriptionDocumentsRelated(result))
    {
        String related_str;
        for (const auto & name : related)
        {
            if (!related_str.empty())
                related_str += ", ";
            related_str += "`" + name + "`";
        }
        if (!result.empty())
            result += "\n\n";
        result += "**Related:** " + related_str;
    }

    return result;
}

String renderDoc(const Documentation & doc)
{
    /// A full-page description is already the complete document, published on the website as-is.
    if (isFullPageDescription(doc.description))
        return boost::algorithm::trim_copy(doc.description);

    return composeMarkdown(
        doc.description,
        doc.syntaxAsString(),
        /*arguments=*/ "",
        /*parameters=*/ "",
        /*returned_value=*/ "",
        doc.examplesAsString(),
        doc.introducedInAsString(),
        doc.parent,
        doc.related);
}

String renderFunctionDoc(const FunctionDocumentation & doc)
{
    /// A full-page description is already the complete document, published on the website as-is.
    if (isFullPageDescription(doc.description))
        return boost::algorithm::trim_copy(doc.description);

    return composeMarkdown(
        doc.description,
        doc.syntaxAsString(),
        doc.argumentsAsString(),
        doc.parametersAsString(),
        doc.returnedValueAsString(),
        doc.examplesAsString(),
        doc.introducedInAsString(),
        /*parent=*/ "",
        /*related=*/ {});
}

/// The declarative signature of a regular function (see `DataTypes/FunctionSignature.h`), as in the `signature` column
/// of `system.functions`. It is empty for a function that has none.
String getFunctionSignature(const String & name, const ContextPtr & context)
{
    try
    {
        if (const auto resolver = FunctionFactory::instance().tryGet(name, context))
            return resolver->getSignatureString();
    }
    catch (...)
    {
        /// Some functions cannot be created unless a setting allows them or the embedded dictionaries are loaded
        /// (`neighbor`, `regionToName`). `system.functions` shows no signature for them, and neither does this table.
        LOG_TEST(
            getLogger("system.documentation"),
            "Cannot create the function {} to read its signature: {}",
            name,
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
    return {};
}

/// Appends the declarative signature of a regular function to its documentation as the last section: one alternative
/// per line, with the name of the function in front, because the signatures are declared without it.
///
/// The alternatives are separated by the keyword `OR` at the top level:
/// `(DateTime | DateTime64, [String]) -> String OR (Any) -> String`. The signature is cut with the lexer that its
/// parser uses, so a quoted type literal such as `"Enum8('a' = 1)"` is a single token, whatever it contains.
void appendSignature(String & document, std::string_view name, std::string_view signature)
{
    if (signature.empty())
        return;

    document += "\n\n**Signature**\n\n```text\n";

    auto add_alternative = [&](const char * begin, const char * end)
    {
        const std::string_view alternative = trimMarkdownLine(std::string_view(begin, end));
        if (alternative.starts_with('('))
            document += name;
        document += alternative;
        document += '\n';
    };

    Lexer lexer(signature.data(), signature.data() + signature.size());
    const char * alternative_begin = signature.data();
    size_t depth = 0;
    while (true)
    {
        const Token token = lexer.nextToken();
        if (token.isEnd() || token.isError())
            break;

        if (token.type == TokenType::OpeningRoundBracket
            || token.type == TokenType::OpeningSquareBracket
            || token.type == TokenType::OpeningCurlyBrace)
        {
            ++depth;
        }
        else if (token.type == TokenType::ClosingRoundBracket
            || token.type == TokenType::ClosingSquareBracket
            || token.type == TokenType::ClosingCurlyBrace)
        {
            if (depth)
                --depth;
        }
        else if (token.type == TokenType::BareWord
            && depth == 0
            && equalsCaseInsensitive(std::string_view(token.begin, token.end), "OR"))
        {
            add_alternative(alternative_begin, token.begin);
            alternative_begin = token.end;
        }
    }
    add_alternative(alternative_begin, signature.data() + signature.size());

    document += "```";
}

void addRow(MutableColumns & res_columns, EntityType type, const String & name, const String & description, std::string_view source)
{
    /// `system.documentation` is a help surface, so an entity without any documentation (an empty `description`)
    /// has nothing to show and is not exposed. This in particular drops internal functions, which carry
    /// `FunctionDocumentation::INTERNAL_FUNCTION_DOCS` with an empty description.
    if (description.empty())
        return;

    res_columns[0]->insert(name);
    res_columns[1]->insert(static_cast<Int8>(type));
    res_columns[2]->insert(description);
    res_columns[3]->insertData(source.data(), source.size());
}

/// Resolves the source of an alias' canonical entity from `source_by_name`, which is keyed by the lower-cased
/// canonical name. The lookup is case-insensitive because an alias' target string is not always spelled exactly as
/// the canonical entity was registered (e.g. the alias `connection_id` targets `connectionID`, but the function is
/// registered as the case-insensitive `connectionId`). Empty if the canonical entity has no documented source.
std::string_view aliasSource(const std::unordered_map<String, String> & source_by_name, const String & canonical)
{
    const auto it = source_by_name.find(Poco::toLower(canonical));
    return it != source_by_name.end() ? std::string_view(it->second) : std::string_view{};
}

/// For function-like factories (regular, aggregate and window functions) which carry `FunctionDocumentation` and have aliases.
template <typename Factory>
void addFunctionLike(MutableColumns & res_columns, EntityType type, const Factory & factory, const ContextPtr & context)
{
    /// Document the canonical functions first, remembering each one's source by (lower-cased) name, so that an alias
    /// can reference the source of its canonical function without calling `getDocumentation` on the alias' target
    /// string, which is not always a directly resolvable key (see `aliasSource`).
    std::unordered_map<String, String> source_by_name;
    std::vector<String> alias_names;
    for (const auto & name : factory.getAllRegisteredNames())
    {
        if (factory.isAlias(name))
        {
            alias_names.push_back(name);
            continue;
        }

        const auto documentation = factory.getDocumentation(name);
        /// Internal functions are not part of the user-facing documentation.
        if (documentation.category == FunctionDocumentation::Category::Internal)
            continue;
        const String source = makeRepoRelative(documentation.source);
        source_by_name.emplace(Poco::toLower(name), source);

        String document = renderFunctionDoc(documentation);
        /// Only regular functions have declarative signatures. A full page is published as it is, without composed
        /// sections, and a function without documentation is not exposed: neither gets a signature.
        if constexpr (std::is_same_v<Factory, FunctionFactory>)
        {
            if (!document.empty() && !isFullPageDescription(documentation.description))
                appendSignature(document, name, getFunctionSignature(name, context));
        }
        addRow(res_columns, type, name, document, source);
    }

    for (const auto & name : alias_names)
    {
        const auto & canonical = factory.aliasTo(name);
        addRow(res_columns, type, name, "Alias of `" + canonical + "`.", aliasSource(source_by_name, canonical));
    }
}

/// For factories which carry `Documentation` and have no aliases.
template <typename Factory>
void addDocumented(MutableColumns & res_columns, EntityType type, const Factory & factory)
{
    for (const auto & name : factory.getAllRegisteredNames())
    {
        const auto & documentation = factory.getDocumentation(name);
        addRow(res_columns, type, name, renderDoc(documentation), makeRepoRelative(documentation.source));
    }
}

/// For factories which carry `Documentation` and have aliases (data type families). See `addFunctionLike` for the
/// two-pass scheme used to resolve the source of aliases.
template <typename Factory>
void addDocumentedWithAliases(MutableColumns & res_columns, EntityType type, const Factory & factory)
{
    std::unordered_map<String, String> source_by_name;
    std::vector<String> alias_names;
    for (const auto & name : factory.getAllRegisteredNames())
    {
        if (factory.isAlias(name))
        {
            alias_names.push_back(name);
            continue;
        }
        const auto documentation = factory.getDocumentation(name);
        const String source = makeRepoRelative(documentation.source);
        source_by_name.emplace(Poco::toLower(name), source);
        addRow(res_columns, type, name, renderDoc(documentation), source);
    }

    for (const auto & name : alias_names)
    {
        const auto & canonical = factory.aliasTo(name);
        addRow(res_columns, type, name, "Alias of `" + canonical + "`.", aliasSource(source_by_name, canonical));
    }
}

/// A value of a setting as it appears in the documentation. An empty value would render as empty backticks
/// (an empty code span), which reads as if the value were missing; spell it out as italic prose instead.
String renderSettingValue(const String & value)
{
    return value.empty() ? "*empty string*" : "`" + value + "`";
}

/// One recorded change of the default value of one setting: the version that introduced the change, together with
/// the change itself. The change is referenced rather than copied — it is owned by the static change history, which
/// is built once and never modified afterwards.
struct SettingHistoryEntry
{
    String version;
    const SettingsChangesHistory::SettingChange * change;
};

/// The change history of every setting of a collection, keyed by setting name and ordered from the oldest recorded
/// version to the newest. The keys reference the names owned by the static change history.
using SettingsHistoryIndex = std::unordered_map<std::string_view, std::vector<SettingHistoryEntry>>;

/// The change history of a settings collection, indexed for lookup in the two ways it is looked up.
struct SettingsHistory
{
    /// Keyed by the name of the setting: the records of its declaration. A rename whose old name was not kept as
    /// an alias leaves records in the declaration of the old name (an obsolete setting, say), and those are
    /// followed by the names the reasons of the rename records give — see `buildRenames`.
    SettingsHistoryIndex by_setting;
    /// Keyed by the name of an alias, and holding the history of that name as opposed to the history of the setting
    /// it resolves to: the records of the setting whose reason names the alias as an alias or as a former name of
    /// the setting — see `recordRegistersAliasNamed`.
    SettingsHistoryIndex by_alias;
};

/// Whether `reason` refers to `name` as a whole word. The reasons in the change history mention setting names bare
/// as well as inside backticks or quotes, and one setting name is often a prefix of another
/// (`async_insert_busy_timeout_ms` and `async_insert_busy_timeout_max_ms`), so a substring match would not do.
bool reasonMentionsName(std::string_view reason, std::string_view name)
{
    for (size_t pos = reason.find(name); pos != std::string_view::npos; pos = reason.find(name, pos + 1))
    {
        const bool left_is_boundary = pos == 0 || !isWordCharASCII(reason[pos - 1]);
        const bool right_is_boundary = pos + name.size() == reason.size() || !isWordCharASCII(reason[pos + name.size()]);
        if (left_is_boundary && right_is_boundary)
            return true;
    }
    return false;
}

/// Whether a record of a setting belongs to the history of its alias `alias`: it names the alias and says either
/// that it is an alias ("Added the alias `x`", "At the time the setting was named `x`, which is now an alias of
/// it.") or that the setting was renamed, which is how keeping the old name as an alias is worded ("Renamed from
/// `text_index_density_threshold` (kept as an alias)", "The setting was renamed. The previous name is
/// `allow_statistic_optimize`.").
///
/// Whether the record also changes the default value is irrelevant: the two happen in the same version often
/// enough ("Lightweight updates were moved to Beta. Added an alias for setting
/// `allow_experimental_lightweight_update`." changes the default from `false` to `true`), and the alias appeared
/// in that version all the same.
bool recordRegistersAliasNamed(const SettingsChangesHistory::SettingChange & change, std::string_view alias)
{
    static const re2::RE2 aliasing_or_renaming(R"((?i)alias|renam)");
    return re2::RE2::PartialMatch(change.reason, aliasing_or_renaming)
        && reasonMentionsName(change.reason, alias);
}

/// Whether the reason authored for a history record of a setting says that the record is there to
/// register an alias of a setting: "Added an alias for setting `x`", "Add alias to x", "Added as an alias for 'x'",
/// "Added the alias `x`.".
///
/// The bound of the first form keeps the verb and the alias in one phrase, and the second form is anchored at the
/// beginning of a sentence, so that a record which introduces a setting and mentions an alias of it in passing
/// ("New setting ... . 'y' is an alias for this setting.") is not mistaken for one.
bool reasonRegistersAnAlias(std::string_view reason)
{
    static const re2::RE2 registers_an_alias(
        R"((?i)\b(?:add\w*|new|introduc\w*)\b[^.]{0,20}\balias\b|(?:^|[.;]\s+)(?:an?\s+)?alias\s+(?:for|of|to)\b)");
    return re2::RE2::PartialMatch(reason, registers_an_alias);
}

/// Adds a record to the history of a setting, unless the same change of the default value in the same version is
/// already listed there under another name. That happens across a rename that did not keep the old name as an
/// alias: the old name, made obsolete, keeps its records, and the change can be recorded under both names. The
/// record of the setting itself is kept, as `authoritative` says. The two records are recognized as the same change
/// by the version and the values, and not by the free-form reason. Records of the same setting are never coalesced:
/// `output_format_arrow_use_64_bit_indexes_for_dictionary` was recorded twice in 24.1 before the history was moved
/// into the declarations, and a declaration holds one record per version since.
void addSettingHistoryEntry(std::vector<SettingHistoryEntry> & entries, const SettingHistoryEntry & entry, bool authoritative)
{
    const auto same_change = std::find_if(entries.begin(), entries.end(), [&](const SettingHistoryEntry & other)
    {
        return other.change->name != entry.change->name
            && other.version == entry.version
            && other.change->previous_value == entry.change->previous_value
            && other.change->new_value == entry.change->new_value;
    });

    if (same_change == entries.end())
        entries.push_back(entry);
    else if (authoritative)
        *same_change = entry;
}

/// The name that the reason of a record gives as another name of the same setting across a rename: the old name
/// for a record of the new one ("Rename of `x`", "Rename of setting `x`", "Renamed from `x`", "New name of `x`",
/// "The setting was renamed. The previous name is `x`."), and the new name for a record of the old one ("Obsolete
/// setting, renamed to `x`."). Empty when the reason notes no rename.
///
/// The returned view points into `reason`, which is owned by the static change history.
std::string_view renamedName(std::string_view reason, const re2::RE2 & wording)
{
    std::string_view name;
    if (re2::RE2::PartialMatch(reason, wording, &name))
        return name;
    return {};
}

std::string_view previousNameOfRenamedSetting(std::string_view reason)
{
    static const re2::RE2 wording(
        R"((?i)(?:rename of(?: setting)?|renamed from|new name of|previous name is)[^0-9A-Za-z_]*([0-9A-Za-z_]+))");
    return renamedName(reason, wording);
}

std::string_view newNameOfRenamedSetting(std::string_view reason)
{
    static const re2::RE2 wording(R"((?i)renamed to[^0-9A-Za-z_]*([0-9A-Za-z_]+))");
    return renamedName(reason, wording);
}

/// Maps a name a setting used to have onto the name it has today, for the renames that did not keep the old name as
/// an alias: `distributed_cache_read_alignment` became `distributed_cache_alignment` and was made obsolete, and the
/// records of the old name stay in its own declaration. The rename is recorded in the reason of a record, of either
/// the new name or the old one, and that reason is the only account of it.
///
/// Chains are followed, so a setting renamed twice maps to its current name; the recursion is bounded by the number
/// of mappings, as a cycle would otherwise be possible for a pair of records naming each other.
template <typename SettingsCollection>
std::unordered_map<std::string_view, std::string_view> buildRenames(const VersionToSettingsChangesMap & history)
{
    std::unordered_map<std::string_view, std::string_view> renames;

    auto add = [&](std::string_view previous_name, std::string_view current_name)
    {
        /// A rename that kept the old name as an alias needs no mapping: the alias page covers it. The same goes
        /// for a reason that names the setting it is written for ("Renamed from ... (kept as an alias)").
        if (previous_name.empty() || SettingsCollection::resolveName(previous_name) == current_name)
            return;
        renames.emplace(previous_name, current_name);
    };

    for (const auto & [_, changes] : history)
        for (const auto & change : changes)
        {
            add(previousNameOfRenamedSetting(change.reason), change.name);
            /// The record is of the old name here, so it is that name which maps onto the new one.
            if (const std::string_view new_name = newNameOfRenamedSetting(change.reason); !new_name.empty())
                add(change.name, SettingsCollection::resolveName(new_name));
        }

    /// Collapse the chains, so that a single lookup gives the current name.
    for (auto & [previous_name, current_name] : renames)
    {
        for (size_t hop = 0; hop < renames.size(); ++hop)
        {
            const auto next = renames.find(current_name);
            if (next == renames.end() || next->second == previous_name)
                break;
            current_name = next->second;
        }
    }

    return renames;
}

/// Inverts the change history — a map of version to the changes made in that version — into per-setting indices.
template <typename SettingsCollection>
SettingsHistory buildSettingsHistory(const SettingsCollection & settings, const VersionToSettingsChangesMap & history)
{
    /// The names that settings used to have before a rename that `resolveName` cannot follow.
    const auto renames = buildRenames<SettingsCollection>(history);

    /// The aliases of every setting of the collection, to attribute a record that registers an alias to that alias.
    std::unordered_map<std::string_view, std::vector<std::string_view>> aliases_by_setting;
    for (const auto & alias : settings.getAllAliasNames())
        aliases_by_setting[SettingsCollection::resolveName(alias)].push_back(alias);

    SettingsHistory result;
    /// The history is ordered by version, so every per-setting vector comes out ordered by version as well.
    for (const auto & [version, changes] : history)
    {
        const String version_string = version.toString();
        for (const auto & change : changes)
        {
            const SettingHistoryEntry entry{version_string, &change};

            if (const auto it = aliases_by_setting.find(change.name); it != aliases_by_setting.end())
                for (const auto & alias : it->second)
                    if (recordRegistersAliasNamed(change, alias))
                        result.by_alias[alias].push_back(entry);

            addSettingHistoryEntry(result.by_setting[change.name], entry, /* authoritative= */ true);

            /// A record of a name the setting had before a rename is history of the setting as it is named today
            /// as well. It is kept under the old name too: a name that is still a setting of its own (an obsolete
            /// setting, say) keeps its own account of the change.
            if (const auto renamed = renames.find(change.name); renamed != renames.end())
                addSettingHistoryEntry(result.by_setting[renamed->second], entry, /* authoritative= */ false);
        }
    }
    return result;
}

/// Whether the reason authored for a history record of a setting says that the record is there to
/// register something that did not exist before, rather than to note something about a setting that already
/// existed.
///
/// The history has no structured marker for it, so this has to go by the wording, and the wording is free-form:
/// a record that registers a new setting is as likely to describe what the setting does ("Cloud sync", "Max
/// retries for general keeper operations", "Allow to skip empty files in azure table engine") as to say that it
/// is new. Recognizing the phrasings that announce a new setting would therefore drop most introductions, so
/// this recognizes the opposite — the far smaller and more formulaic set of phrasings the history uses when a
/// no-op record is about a setting that already existed: that it became obsolete, that it graduated to another
/// maturity tier, that an existing setting became settable per query, that it was renamed, or that the record adds
/// an alias.
///
/// A rename is never an introduction: the setting existed before under another name, whether or not the history
/// recorded under that name can be recovered — and where it cannot, claiming the rename version as the introducing
/// one would be exactly the wrong answer, a version in which the setting demonstrably already existed.
///
/// A record that adds an alias introduces the alias and not the setting it aliases — hence `documenting_an_alias`.
bool reasonRecordsIntroduction(std::string_view reason, bool documenting_an_alias)
{
    /// "Obsolete setting", "Old setting which popped up here being renamed", "Made this setting adjustable on a
    /// per-query level", "became the Beta tier feature", "was moved to Beta", "is now Beta", "Rename of
    /// distributed_cache_read_alignment", "New name of `allow_experimental_delta_kernel_rs`".
    static const re2::RE2 concerns_an_existing_setting(
        R"((?i)\bobsolete\b|\bdeprecated\b|\bold setting\b|made this setting|no longer|became (?:the\s)?\w+ tier|moved to beta|is now beta|\brenam\w*|\bnew name of\b)");

    if (reasonRegistersAnAlias(reason))
        return documenting_an_alias;
    return !re2::RE2::PartialMatch(reason, concerns_an_existing_setting);
}

/// Whether a recorded change is the introduction of the entity — a setting or an alias of one — that it is being
/// rendered for. It is, when the change is from a value to itself and its reason does not say otherwise: such a
/// record has no effect on `compatibility` and is written either to make a setting that did not exist before known
/// to it, or to note something else about a setting that already exists (that it became obsolete, or that it graduated from
/// experimental to beta, say). A setting introduced with a compatibility value that differs from its default is
/// instead recorded as an ordinary change of the default and is indistinguishable from one, so it is reported as
/// such rather than claimed to be an introduction that the history does not actually record.
///
/// The record that adds an alias to a setting introduces the alias, while for the setting itself it is one more
/// record that changes nothing — hence `documenting_an_alias`.
bool isIntroduction(const SettingHistoryEntry & entry, bool documenting_an_alias)
{
    return entry.change->previous_value == entry.change->new_value
        && reasonRecordsIntroduction(entry.change->reason, documenting_an_alias);
}

/// The history of the default value of a setting, appended to its documentation as a Markdown list, newest change
/// first: in which version the setting was introduced, if that is recorded, and how its default value changed since.
/// Every change also carries the reason it was made, as authored in the history record of the setting.
///
/// Not every setting has a recorded history: the history exists to implement the `compatibility` setting, so it
/// covers the changes made since that mechanism was introduced, and a setting that is older than it and never
/// changed its default has no records at all.
void appendSettingHistory(String & result, const std::vector<SettingHistoryEntry> & entries, bool documenting_an_alias)
{
    if (entries.empty())
        return;

    if (!result.empty())
        result += "\n\n";

    /// The introducing version is called out separately, ahead of the list, because it is the single most
    /// looked-up fact of the history while being the last item of a list that can be long.
    const bool introduced = isIntroduction(entries.front(), documenting_an_alias);
    if (introduced)
        result += "**Introduced in:** v" + entries.front().version + "\n\n";

    result += "**History**\n\n";

    /// The entries are ordered from the oldest to the newest, and are listed in the opposite order.
    for (size_t i = entries.size(); i > 0; --i)
    {
        const auto & entry = entries[i - 1];
        const auto & change = *entry.change;

        if (i != entries.size())
            result += "\n";

        result += "- **" + entry.version + "** — ";
        if (change.previous_value == change.new_value)
        {
            /// A change to the same value leaves the default as it was; it is recorded either to introduce a new
            /// setting or, for a setting that already exists, to note something else about it (that it became
            /// obsolete, or that it graduated from experimental to beta, say) — hence the reason below.
            if (i == 1 && introduced)
                result += "introduced with the default value " + renderSettingValue(fieldToString(change.new_value)) + ".";
            else
                result += "the default value remained " + renderSettingValue(fieldToString(change.new_value)) + ".";
        }
        else
            result += "the default value changed from " + renderSettingValue(fieldToString(change.previous_value))
                + " to " + renderSettingValue(fieldToString(change.new_value)) + ".";

        const String reason = boost::algorithm::trim_copy(change.reason);
        if (!reason.empty())
            result += " " + reason;
    }
}

/// The documentation of a setting is its description (already authored as Markdown), followed by its type and
/// default value, with a note appended for the settings that are not yet generally available, and the history of
/// the changes of its default value across ClickHouse versions.
String renderSettingDoc(
    std::string_view description,
    std::string_view type_name,
    const String & default_value,
    SettingsTierType tier,
    const std::vector<SettingHistoryEntry> * history)
{
    String result = boost::algorithm::trim_copy(String(description));

    auto add_note = [&](const String & note)
    {
        if (!result.empty())
            result += "\n\n";
        result += note;
    };

    if (!type_name.empty())
        add_note("**Type:** `" + String(type_name) + "`");

    add_note("**Default:** " + renderSettingValue(default_value));

    if (tier == SettingsTierType::EXPERIMENTAL)
        add_note("**Tier:** Experimental");
    else if (tier == SettingsTierType::PRIVATE_PREVIEW)
        add_note("**Tier:** Private preview");
    else if (tier == SettingsTierType::BETA)
        add_note("**Tier:** Beta");

    if (history)
        appendSettingHistory(result, *history, /* documenting_an_alias = */ false);

    return result;
}

/// The change history of a setting, or `nullptr` if the setting has no recorded changes.
const std::vector<SettingHistoryEntry> * findSettingHistory(const SettingsHistoryIndex & history, std::string_view name)
{
    const auto it = history.find(name);
    return it == history.end() ? nullptr : &it->second;
}

/// For the settings collections (`Settings`, `MergeTreeSettings`, `ServerSettings`), which expose the name,
/// description, type, default value and tier of every registered setting. All settings of a collection are
/// declared in a single source file, passed as `source`. `history` is the change history of the collection, which
/// is empty for the collections that do not have one (server settings are not covered by `compatibility`).
template <typename SettingsCollection>
void addSettingsLike(
    MutableColumns & res_columns,
    EntityType type,
    const SettingsCollection & settings,
    std::string_view source,
    const SettingsHistory & history)
{
    for (const auto & name : settings.getAllRegisteredNames())
    {
        /// Obsolete settings carry the placeholder description "Obsolete setting, does nothing." and have
        /// no documentation value on a help surface, so they are not exposed.
        const auto tier = settings.getTier(name);
        if (tier == SettingsTierType::OBSOLETE)
            continue;
        addRow(res_columns, type, String(name),
            renderSettingDoc(settings.getDescription(name), settings.getTypeName(name), settings.getDefaultValueString(name), tier,
                findSettingHistory(history.by_setting, name)),
            source);
    }
}

/// Settings can have aliases (e.g. `enable_analyzer` for `allow_experimental_analyzer`). As for the other
/// entities with aliases, the alias is rendered as a reference to the canonical setting rather than
/// duplicating its documentation. An alias is introduced in a particular version and can have a history of its
/// own, distinct from the history of the setting it resolves to, so it is appended when there is one.
template <typename SettingsCollection>
void addSettingAliases(
    MutableColumns & res_columns,
    EntityType type,
    const SettingsCollection & settings,
    std::string_view source,
    const SettingsHistory & history)
{
    for (const auto & alias : settings.getAllAliasNames())
    {
        /// `getTier` resolves the alias to its canonical setting; skip aliases of obsolete settings,
        /// consistent with the canonical settings, which are not exposed either.
        if (settings.getTier(alias) == SettingsTierType::OBSOLETE)
            continue;
        String description = "Alias of `" + String(SettingsCollection::resolveName(alias)) + "`.";
        if (const auto * alias_history = findSettingHistory(history.by_alias, alias))
            appendSettingHistory(description, *alias_history, /* documenting_an_alias = */ true);
        addRow(res_columns, type, String(alias), description, source);
    }
}

String formatSystemTableType(const String & type)
{
    static const std::unordered_map<std::string_view, std::string_view> links = {
        {"Array", "/reference/data-types/array"},
        {"Bool", "/reference/data-types/boolean"},
        {"Date", "/reference/data-types/date"},
        {"Date32", "/reference/data-types/date32"},
        {"DateTime", "/reference/data-types/datetime"},
        {"DateTime64", "/reference/data-types/datetime64"},
        {"Decimal", "/reference/data-types/decimal"},
        {"Decimal32", "/reference/data-types/decimal"},
        {"Decimal64", "/reference/data-types/decimal"},
        {"Decimal128", "/reference/data-types/decimal"},
        {"Decimal256", "/reference/data-types/decimal"},
        {"Enum8", "/reference/data-types/enum"},
        {"Enum16", "/reference/data-types/enum"},
        {"FixedString", "/reference/data-types/fixedstring"},
        {"Float32", "/reference/data-types/float"},
        {"Float64", "/reference/data-types/float"},
        {"IPv4", "/reference/data-types/ipv4"},
        {"IPv6", "/reference/data-types/ipv6"},
        {"Int8", "/reference/data-types/int-uint"},
        {"Int16", "/reference/data-types/int-uint"},
        {"Int32", "/reference/data-types/int-uint"},
        {"Int64", "/reference/data-types/int-uint"},
        {"Int128", "/reference/data-types/int-uint"},
        {"Int256", "/reference/data-types/int-uint"},
        {"LowCardinality", "/reference/data-types/lowcardinality"},
        {"Map", "/reference/data-types/map"},
        {"Nullable", "/reference/data-types/nullable"},
        {"String", "/reference/data-types/string"},
        {"Tuple", "/reference/data-types/tuple"},
        {"UInt8", "/reference/data-types/int-uint"},
        {"UInt16", "/reference/data-types/int-uint"},
        {"UInt32", "/reference/data-types/int-uint"},
        {"UInt64", "/reference/data-types/int-uint"},
        {"UInt128", "/reference/data-types/int-uint"},
        {"UInt256", "/reference/data-types/int-uint"},
        {"UUID", "/reference/data-types/uuid"},
    };

    const size_t arguments = type.find('(');
    const std::string_view base(type.data(), arguments == String::npos ? type.size() : arguments);
    if (const auto it = links.find(base); it != links.end())
        return "[" + type + "](" + String(it->second) + ")";
    return "`" + type + "`";
}

String indentMarkdownContinuation(const String & text)
{
    String result;
    size_t offset = 0;
    while (offset < text.size())
    {
        const size_t end = text.find('\n', offset);
        const std::string_view line(
            text.data() + offset,
            end == String::npos ? text.size() - offset : end - offset);
        if (offset != 0 && !line.empty())
            result += "  ";
        result += line;
        if (end == String::npos)
            break;
        result += '\n';
        offset = end + 1;
    }
    return result;
}

String renderSystemTableColumns(const String & table_name, const ColumnsDescription & columns)
{
    String regular_columns;
    String aliases;

    for (const auto & column : columns)
    {
        if (column.default_desc.expression && column.default_desc.kind == ColumnDefaultKind::Alias)
        {
            const String alias_comment = boost::algorithm::trim_copy(column.comment);
            if (!alias_comment.empty())
            {
                /// An alias with its own comment documents a value rather than a spelling of another column
                /// (the per-metric aliases of `system.metric_log`), so it is rendered like an ordinary column.
                aliases += "- `" + column.name + "` (" + formatSystemTableType(column.type->getName()) + ") — "
                    + indentMarkdownContinuation(alias_comment) + "\n";
                continue;
            }

            String description;
            if (table_name == "trace_log" && column.name == "build_id")
                description = "Alias for the build ID of the running ClickHouse server binary.";
            else
                description = "Alias for `" + column.default_desc.expression->formatForLogging() + "`.";
            aliases += "- `" + column.name + "` — " + description + "\n";
            continue;
        }

        regular_columns += "- `" + column.name + "` (" + formatSystemTableType(column.type->getName()) + ")";
        const String column_comment = boost::algorithm::trim_copy(column.comment);
        if (!column_comment.empty())
            regular_columns += " — " + indentMarkdownContinuation(column_comment);
        regular_columns += "\n";
    }

    String result = boost::algorithm::trim_copy(regular_columns);
    if (!aliases.empty())
    {
        if (!result.empty())
            result += "\n\n";
        result += "**Aliases:**\n\n" + boost::algorithm::trim_copy(aliases);
    }
    return result;
}

String documentationAnchor(const String & name)
{
    String result;
    result.reserve(name.size());
    for (const char character : name)
    {
        if (isAlphaNumericASCII(character) || character == '_')
            result += toLowerIfAlphaASCII(character);
    }
    return result;
}

String renderDescriptionCatalog(std::vector<std::pair<String, String>> entries)
{
    std::ranges::sort(entries, [](const auto & lhs, const auto & rhs)
    {
        const int case_insensitive_result = Poco::icompare(lhs.first, rhs.first);
        if (case_insensitive_result != 0)
            return case_insensitive_result < 0;
        return lhs.first < rhs.first;
    });

    String result;
    for (const auto & [name, description] : entries)
    {
        const String trimmed_description = boost::algorithm::trim_copy(description);
        if (trimmed_description.empty())
            continue;
        if (!result.empty())
            result += "\n\n";
        result += "### " + name + " {#" + documentationAnchor(name) + "}\n\n" + trimmed_description;
    }
    return result;
}

void replaceDocumentationPlaceholder(String & document, std::string_view placeholder, std::string_view value)
{
    if (const size_t offset = document.find(placeholder); offset != String::npos)
        document.replace(offset, placeholder.size(), value);
}

String normalizeMdxForMarkdown(String document)
{
    constexpr std::string_view comment_prefix = "{/*";
    constexpr std::string_view comment_suffix = "*/}";

    size_t offset = 0;
    while ((offset = document.find(comment_prefix, offset)) != String::npos)
    {
        const size_t comment_end = document.find(comment_suffix, offset + comment_prefix.size());
        if (comment_end == String::npos)
            break;
        document.erase(offset, comment_end + comment_suffix.size() - offset);
    }

    for (const std::string_view component : {"Tip", "Note", "Info", "Warning", "Important", "Danger"})
    {
        /// A callout tag usually occupies a line of its own; remove that line as a whole, so that stripping the tag
        /// does not leave a blank line behind in the rendered Markdown.
        replaceAll(document, "<" + String(component) + ">\n", "");
        replaceAll(document, "</" + String(component) + ">\n", "");
        replaceAll(document, "<" + String(component) + ">", "");
        replaceAll(document, "</" + String(component) + ">", "");
    }

    return boost::algorithm::trim_copy(document);
}

void appendSystemTableSection(String & result, std::string_view title, std::string_view anchor, const String & body)
{
    const String trimmed_body = boost::algorithm::trim_copy(body);
    if (trimmed_body.empty())
        return;
    if (!result.empty())
        result += "\n\n";
    result += "## " + String(title) + " {#" + String(anchor) + "}\n\n" + trimmed_body;
}

struct SystemTableCommentSections
{
    String description;
    String columns_notes;
    String examples;
    String see_also;
};

SystemTableCommentSections parseSystemTableComment(const String & comment)
{
    SystemTableCommentSections result;
    String * current_section = &result.description;
    bool has_section_markers = false;

    size_t offset = 0;
    while (offset <= comment.size())
    {
        const size_t line_end = comment.find('\n', offset);
        const std::string_view line(
            comment.data() + offset,
            line_end == String::npos ? comment.size() - offset : line_end - offset);
        const String trimmed_line = boost::algorithm::trim_copy(String(line));

        if (trimmed_line == ".description")
        {
            current_section = &result.description;
            has_section_markers = true;
        }
        else if (trimmed_line == ".columns_notes")
        {
            current_section = &result.columns_notes;
            has_section_markers = true;
        }
        else if (trimmed_line == ".examples")
        {
            current_section = &result.examples;
            has_section_markers = true;
        }
        else if (trimmed_line == ".see_also")
        {
            current_section = &result.see_also;
            has_section_markers = true;
        }
        else
        {
            if (!current_section->empty())
                *current_section += '\n';
            current_section->append(line.data(), line.size());
        }

        if (line_end == String::npos)
            break;
        offset = line_end + 1;
    }

    if (!has_section_markers)
    {
        result.description = comment;
        return result;
    }

    result.description = boost::algorithm::trim_copy(result.description);
    result.columns_notes = boost::algorithm::trim_copy(result.columns_notes);
    result.examples = boost::algorithm::trim_copy(result.examples);
    result.see_also = boost::algorithm::trim_copy(result.see_also);
    return result;
}

/// Render every attached system table with the same page-level structure.
String renderSystemTableDoc(const String & table_name, const String & comment, const ColumnsDescription & columns)
{
    const auto documentation = parseSystemTableComment(comment);
    String result;
    appendSystemTableSection(
        result,
        "Description",
        "description",
        normalizeMdxForMarkdown(documentation.description));
    String columns_section = renderSystemTableColumns(table_name, columns);
    const String columns_notes = normalizeMdxForMarkdown(documentation.columns_notes);
    if (!columns_notes.empty())
    {
        if (!columns_section.empty())
            columns_section += "\n\n";
        columns_section += columns_notes;
    }
    appendSystemTableSection(result, "Columns", "columns", columns_section);
    appendSystemTableSection(result, "Examples", "examples", normalizeMdxForMarkdown(documentation.examples));
    appendSystemTableSection(result, "See also", "see-also", normalizeMdxForMarkdown(documentation.see_also));

    if (result.contains("{{PROFILE_EVENTS}}"))
    {
        std::vector<std::pair<String, String>> profile_events;
        for (ProfileEvents::Event event = ProfileEvents::Event(0); event < ProfileEvents::end(); ++event)
            profile_events.emplace_back(ProfileEvents::getName(event), ProfileEvents::getDocumentation(event));
        replaceDocumentationPlaceholder(result, "{{PROFILE_EVENTS}}", renderDescriptionCatalog(std::move(profile_events)));
    }

    if (result.contains("{{CURRENT_METRICS}}"))
    {
        std::vector<std::pair<String, String>> current_metrics;
        for (CurrentMetrics::Metric metric = CurrentMetrics::Metric(0); metric < CurrentMetrics::end(); ++metric)
            current_metrics.emplace_back(CurrentMetrics::getName(metric), CurrentMetrics::getDocumentation(metric));
        replaceDocumentationPlaceholder(result, "{{CURRENT_METRICS}}", renderDescriptionCatalog(std::move(current_metrics)));
    }

    if (result.contains("{{ASYNCHRONOUS_METRICS}}"))
    {
        std::vector<std::pair<String, String>> asynchronous_metrics;
        asynchronous_metrics.reserve(std::size(ASYNCHRONOUS_METRIC_DOCUMENTATION));
        for (const auto & [name, description] : ASYNCHRONOUS_METRIC_DOCUMENTATION)
            asynchronous_metrics.emplace_back(String(name), String(description));
        replaceDocumentationPlaceholder(result, "{{ASYNCHRONOUS_METRICS}}", renderDescriptionCatalog(std::move(asynchronous_metrics)));
    }

    return result;
}

}

ColumnsDescription StorageSystemDocumentation::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the entity, e.g. `domainWithoutWWW` or `MergeTree`."},
        {"type", make_intrusive<DataTypeEnum8>(getTypeEnumValues()), "The kind of the entity, e.g. `Function` or `Table Engine`."},
        {"description", make_intrusive<DataTypeString>(),
            "The reference documentation of the entity rendered as Markdown, assembled from the embedded documentation "
            "and including syntax, examples and other structured parts, if any. Website pages may add MDX-only preambles "
            "or guidance outside their generated bodies."},
        {"source", make_intrusive<DataTypeString>(),
            "The path to the source file where the entity's documentation is defined, relative to the repository root. "
            "Empty if the source location is unknown."},
    };
}

void StorageSystemDocumentation::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    {
        /// The signature of a regular function is read from its resolver. Creating the resolver of every function is
        /// not a use of these functions by the query, so it must not get into `query_log.used_functions`: this is the
        /// guard that the read of `system.functions` has for the same reason.
        Context::SuppressQueryFactoriesInfoScope suppress_factory_info;
        addFunctionLike(res_columns, EntityType::Function, FunctionFactory::instance(), context);
    }
    addFunctionLike(res_columns, EntityType::AggregateFunction, AggregateFunctionFactory::instance(), context);
    addFunctionLike(res_columns, EntityType::WindowFunction, WindowFunctionFactory::instance(), context);

    {
        const auto & factory = TableFunctionFactory::instance();
        for (const auto & name : factory.getAllRegisteredNames())
        {
            if (factory.isAlias(name))
            {
                const auto & canonical = factory.aliasTo(name);
                const auto canonical_documentation = factory.tryGetDocumentation(canonical);
                addRow(res_columns, EntityType::TableFunction, name, "Alias of `" + canonical + "`.",
                    canonical_documentation ? makeRepoRelative(canonical_documentation->source) : String{});
                continue;
            }

            const auto documentation = factory.tryGetDocumentation(name);
            /// Skip table functions without public documentation (no docs at all or internal-only).
            if (!documentation || documentation->category == FunctionDocumentation::Category::Internal)
                continue;
            addRow(res_columns, EntityType::TableFunction, name, renderFunctionDoc(*documentation), makeRepoRelative(documentation->source));
        }
    }

    for (const auto & [name, creator] : StorageFactory::instance().getAllStorages())
        addRow(res_columns, EntityType::TableEngine, name, renderDoc(creator.documentation), makeRepoRelative(creator.documentation.source));

    for (const auto & [name, creator] : DatabaseFactory::instance().getDatabaseEngines())
        addRow(res_columns, EntityType::DatabaseEngine, name, renderDoc(creator.documentation), makeRepoRelative(creator.documentation.source));

    addDocumentedWithAliases(res_columns, EntityType::DataType, DataTypeFactory::instance());
    addDocumented(res_columns, EntityType::DictionaryLayout, DictionaryFactory::instance());
    addDocumented(res_columns, EntityType::DictionarySource, DictionarySourceFactory::instance());

    for (const auto & combinator : AggregateFunctionCombinatorFactory::instance().getAllAggregateFunctionCombinators())
    {
        if (combinator.combinator_ptr->isForInternalUsageOnly())
            continue;
        addRow(res_columns, EntityType::AggregateFunctionCombinator, combinator.name, renderDoc(combinator.documentation),
            makeRepoRelative(combinator.documentation.source));
    }

    addDocumented(res_columns, EntityType::DataSkippingIndex, MergeTreeIndexFactory::instance());
    addDocumented(res_columns, EntityType::DiskType, DiskFactory::instance());

    const SettingsHistory settings_history = buildSettingsHistory(Settings{}, getSettingsChangesHistory());
    const SettingsHistory merge_tree_settings_history = buildSettingsHistory(MergeTreeSettings{}, getMergeTreeSettingsChangesHistory());
    /// Server settings are not covered by the `compatibility` setting, so no history of their changes is recorded.
    const SettingsHistory server_settings_history;

    addSettingsLike(res_columns, EntityType::Setting, Settings{}, SETTINGS_SOURCE, settings_history);
    addSettingAliases(res_columns, EntityType::Setting, Settings{}, SETTINGS_SOURCE, settings_history);
    addSettingsLike(res_columns, EntityType::MergeTreeSetting, MergeTreeSettings{}, MERGE_TREE_SETTINGS_SOURCE, merge_tree_settings_history);
    addSettingAliases(res_columns, EntityType::MergeTreeSetting, MergeTreeSettings{}, MERGE_TREE_SETTINGS_SOURCE, merge_tree_settings_history);
    addSettingsLike(res_columns, EntityType::ServerSetting, ServerSettings{}, SERVER_SETTINGS_SOURCE, server_settings_history);

    /// The format dictionary is keyed by the lower-cased name; `creators.name` carries the original case.
    for (const auto & name_and_creators : FormatFactory::instance().getAllFormats())
    {
        const auto & creators = name_and_creators.second;
        addRow(res_columns, EntityType::Format, creators.name, renderDoc(creators.documentation), makeRepoRelative(creators.documentation.source));
    }

    for (const auto & [name, documentation] : CompressionCodecFactory::instance().getCodecDocumentations())
        addRow(res_columns, EntityType::CompressionCodec, name, renderDoc(documentation), makeRepoRelative(documentation.source));

    for (ProfileEvents::Event event = ProfileEvents::Event(0); event < ProfileEvents::end(); ++event)
        addRow(res_columns, EntityType::ProfileEvent, String(ProfileEvents::getName(event)),
            boost::algorithm::trim_copy(String(ProfileEvents::getDocumentation(event))), PROFILE_EVENTS_SOURCE);

    for (CurrentMetrics::Metric metric = CurrentMetrics::Metric(0); metric < CurrentMetrics::end(); ++metric)
        addRow(res_columns, EntityType::CurrentMetric, String(CurrentMetrics::getName(metric)),
            boost::algorithm::trim_copy(String(CurrentMetrics::getDocumentation(metric))), CURRENT_METRICS_SOURCE);

    /// Asynchronous metrics and their descriptions are produced at runtime and held by the global instance.
    /// They are available only on the server (the instance may be absent, e.g. in clickhouse-local).
    if (const auto * asynchronous_metrics = context->getAsynchronousMetrics())
    {
        for (const auto & [name, value] : asynchronous_metrics->getValues())
            addRow(res_columns, EntityType::AsynchronousMetric, name,
                value.documentation ? boost::algorithm::trim_copy(String(value.documentation)) : String{},
                makeRepoRelative(value.source));
    }

    /// SQL statement documentation is stored in the parsers which parse them
    for (const auto & creator : ParserRegistry::instance().getCreators())
        for (const auto & [name, documentation] : creator()->getDocumentation())
            addRow(res_columns, EntityType::Statement, name, renderDoc(documentation), makeRepoRelative(documentation.source));

    /// System-table documentation is stored in each attached table's metadata comment. A structured comment uses
    /// section markers such as `.description` and `.examples`; an ordinary comment remains a concise fallback.
    const auto system_database = DatabaseCatalog::instance().tryGetDatabase(DatabaseCatalog::SYSTEM_DATABASE);
    std::unordered_set<String> documented_system_tables;
    if (system_database)
    {
        for (auto iterator = system_database->getTablesIterator(context); iterator->isValid(); iterator->next())
        {
            const String table_name = iterator->name();
            if (const auto & table = iterator->table())
            {
                /// An `Alias` table takes its metadata from its target, which is not resolved when it is in a
                /// database that the query asked not to contact.
                if (const auto * alias = table->as<StorageAlias>(); alias && alias->isTargetHiddenFromSystemTables(context))
                    continue;
                const auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
                if (metadata_snapshot)
                {
                    documented_system_tables.insert(table_name);
                    /// Persisted comments identify schema-specific system logs even when their configuration has
                    /// since been removed. Prefer that owner over the canonical name's default registration.
                    const char * documentation_source = getSystemTableDocumentationSourceFromComment(metadata_snapshot->comment);
                    if (!documentation_source)
                        documentation_source = getSystemTableDocumentationSource(table_name);
                    addRow(
                        res_columns,
                        EntityType::SystemTable,
                        table_name,
                        renderSystemTableDoc(table_name, metadata_snapshot->comment, metadata_snapshot->getColumns()),
                        makeRepoRelative(documentation_source));
                }
            }
        }
    }

    /// `system.asynchronous_metrics` is attached only by the server, because it needs a live `AsynchronousMetrics`
    /// instance. Its documentation, however, is owned by the source and does not depend on that instance, so the page
    /// is rendered from the source-owned comment and the static column description wherever the table is missing -
    /// in particular in `clickhouse-local`, which is how the documentation generator reads this table.
    if (!documented_system_tables.contains("asynchronous_metrics"))
    {
        addRow(
            res_columns,
            EntityType::SystemTable,
            "asynchronous_metrics",
            renderSystemTableDoc(
                "asynchronous_metrics", ASYNCHRONOUS_METRICS_DOCUMENTATION, StorageSystemAsynchronousMetrics::getColumnsDescription()),
            makeRepoRelative(ASYNCHRONOUS_METRICS_DOCUMENTATION_SOURCE));
        documented_system_tables.insert("asynchronous_metrics");
    }

    /// The `system.zookeeper*`, `system.keeper_*` and `system.transactions` tables are attached only where ZooKeeper,
    /// an in-process Keeper or experimental transactions are configured, but their documentation is owned by the source
    /// just like every other system table's. Attach them to a scratch in-memory database - which is never registered in
    /// `DatabaseCatalog`, so the tables do not become queryable - and render their pages from its metadata comments.
    /// This is what makes the documentation generator, which reads this table through `clickhouse-local`, see them.
    auto documentation_only_database = std::make_shared<DatabaseMemory>(DatabaseCatalog::SYSTEM_DATABASE, context);
    attachSystemTablesGatedOnZooKeeper(context, *documentation_only_database);
#if USE_NURAFT
    attachSystemTablesGatedOnKeeperServer(context, *documentation_only_database);
#endif
    attachSystemTablesGatedOnTransactions(context, *documentation_only_database);

    for (auto iterator = documentation_only_database->getTablesIterator(context, {}, false); iterator->isValid(); iterator->next())
    {
        const String table_name = iterator->name();
        if (documented_system_tables.contains(table_name))
            continue;
        const auto & table = iterator->table();
        if (!table)
            continue;
        const auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
        if (!metadata_snapshot)
            continue;
        addRow(
            res_columns,
            EntityType::SystemTable,
            table_name,
            renderSystemTableDoc(table_name, metadata_snapshot->comment, metadata_snapshot->getColumns()),
            makeRepoRelative(getSystemTableDocumentationSource(table_name)));
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDocumentation) }
