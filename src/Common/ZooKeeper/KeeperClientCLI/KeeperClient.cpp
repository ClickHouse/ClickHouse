#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <IO/Operators.h>
#include <Common/ZooKeeper/KeeperClientCLI/KeeperClient.h>
#include <Common/ZooKeeper/KeeperClientCLI/Commands.h>
#include <Common/ZooKeeper/KeeperClientCLI/Parser.h>
#include <Parsers/TokenIterator.h>
#include <algorithm>
#include <optional>
#include <string>
#include <string_view>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

void writeExpected(WriteBuffer & out, const Expected & expected)
{
    if (expected.variants.empty())
        return;

    out << (expected.variants.size() == 1 ? ": expected " : ": expected one of: ");
    const char * separator = "";
    for (const char * variant : expected.variants)
    {
        out << separator << variant;
        separator = ", ";
    }
}

struct CompletionPath
{
    String parent;
    String child;
    std::string_view typed_child;
    char quote = 0;
};

/// Parse the unfinished argument in one pass. A space inside a quote or after a
/// backslash splits the line editor's last word, but belongs to the same path.
CompletionPath parseCompletionPath(std::string_view args)
{
    CompletionPath path;
    size_t child_start = 0;
    for (size_t i = 0; i < args.size(); ++i)
    {
        const char c = args[i];
        if (c == '\\' && i + 1 < args.size() && (args[i + 1] == '\\' || args[i + 1] == (path.quote ? path.quote : ' ')))
            path.child += args[++i];
        else if (c == '/')
        {
            path.parent += path.child;
            path.parent += '/';
            path.child.clear();
            child_start = i + 1;
        }
        else if (path.quote && c == path.quote)
            path.quote = 0;
        else if (!path.quote && (c == '\'' || c == '"'))
            path.quote = c;
        else if (!path.quote && std::string_view(KeeperClientBase::WORD_BREAK_CHARACTERS).contains(c))
        {
            path = {};
            child_start = i + 1;
        }
        else
            path.child += c;
    }
    path.typed_child = args.substr(child_start);
    return path;
}

String escapeQuotedName(std::string_view name, char quote)
{
    String result;
    for (char c : name)
    {
        if (c == quote || c == '\\')
            result += '\\';
        result += c;
    }
    return result;
}

/// Only extend the text the user typed. In particular, a name that needs quoting
/// cannot be offered for a bare prefix, even if its unescaped spelling matches.
std::optional<String> completeChild(const CompletionPath & path, const String & child)
{
    if (!child.starts_with(path.child))
        return std::nullopt;

    String formatted;
    if (path.quote)
    {
        if (path.typed_child.starts_with(path.quote))
            formatted += path.quote;
        formatted += escapeQuotedName(child, path.quote);
    }
    else
    {
        formatted = formatKeeperNodeName(child);
        if (formatted.starts_with('\''))
            return std::nullopt;
    }
    if (!formatted.starts_with(path.typed_child))
        return std::nullopt;
    return std::move(formatted).substr(path.typed_child.size());
}

void shrinkCommonPrefix(String & prefix, std::string_view value)
{
    size_t length = std::mismatch(prefix.begin(), prefix.end(), value.begin(), value.end()).first - prefix.begin();
    while (length && length < prefix.size() && UTF8::isContinuationOctet(prefix[length]))
        --length;
    prefix.resize(length);
}

/// Keep at most the requested number of candidates. Once the list overflows,
/// only the shared prefix and total count are needed for the dashboard prompt.
void addCompletion(KeeperCompletionResult & result, String value, size_t limit)
{
    ++result.count;
    if (!limit || result.count <= limit)
    {
        result.completions.emplace_back(std::move(value));
        return;
    }
    if (!result.completions.empty())
    {
        result.common_prefix = std::move(result.completions.front());
        for (size_t i = 1; i < result.completions.size(); ++i)
            shrinkCommonPrefix(result.common_prefix, result.completions[i]);
        result.completions.clear();
    }
    shrinkCommonPrefix(result.common_prefix, value);
}

void appendDirectorySlash(String & completion, const Coordination::Response & response)
{
    using enum Coordination::Error;
    if (response.error != ZOK && response.error != ZNONODE && response.error != ZNOAUTH)
        throw Coordination::Exception(response.error);

    if (response.error == ZOK && dynamic_cast<const Coordination::ExistsResponse &>(response).stat.numChildren > 0)
        completion += '/';
}

void appendDirectorySlashes(
    zkutil::ZooKeeper & keeper,
    const String & parent,
    const VectorWithMemoryTracking<std::string_view> & children,
    std::vector<String> & completions)
{
    const bool multi_read = keeper.isFeatureEnabled(KeeperFeatureFlag::MULTI_READ);
    for (size_t begin = 0; begin < children.size(); begin += zkutil::MULTI_BATCH_SIZE)
    {
        const size_t end = std::min(begin + zkutil::MULTI_BATCH_SIZE, children.size());
        if (multi_read)
        {
            Coordination::Requests requests;
            requests.reserve(end - begin);
            for (size_t i = begin; i < end; ++i)
                requests.emplace_back(zkutil::makeExistsRequest(zkutil::joinZooKeeperPath(parent, children[i])));

            /// The aggregate error can be the first child's error. Inspect each
            /// response separately so one denied stat doesn't hide its siblings.
            Coordination::Responses responses;
            const auto code = keeper.tryMultiNoThrow(requests, responses);
            if (responses.size() != requests.size())
                throw Coordination::Exception(code == Coordination::Error::ZOK ? Coordination::Error::ZMARSHALLINGERROR : code);
            for (size_t i = begin; i < end; ++i)
                appendDirectorySlash(completions[i], *responses[i - begin]);
        }
        else
        {
            VectorWithMemoryTracking<zkutil::ZooKeeper::FutureExists> futures;
            futures.reserve(end - begin);
            for (size_t i = begin; i < end; ++i)
                futures.emplace_back(keeper.asyncTryExistsNoThrow(zkutil::joinZooKeeperPath(parent, children[i])));
            for (size_t i = begin; i < end; ++i)
                appendDirectorySlash(completions[i], futures[i - begin].get());
        }
    }
}

KeeperClientBase::CommandsMap createCommandsMap()
{
    KeeperClientBase::CommandsMap commands;
    Command list[] =
    {
        std::make_shared<LSCommand>(),
        std::make_shared<LSRCommand>(),
        std::make_shared<CDCommand>(),
        std::make_shared<SetCommand>(),
        std::make_shared<CreateCommand>(),
        std::make_shared<TouchCommand>(),
        std::make_shared<GetCommand>(),
        std::make_shared<ExistsCommand>(),
        std::make_shared<GetStatCommand>(),
        std::make_shared<FindSuperNodes>(),
        std::make_shared<DeleteStaleBackups>(),
        std::make_shared<FindBigFamily>(),
        std::make_shared<RMCommand>(),
        std::make_shared<RMRCommand>(),
        std::make_shared<ReconfigCommand>(),
        std::make_shared<SyncCommand>(),
        std::make_shared<HelpCommand>(),
        std::make_shared<FourLetterWordCommand>(),
        std::make_shared<GetDirectChildrenNumberCommand>(),
        std::make_shared<GetAllChildrenNumberCommand>(),
        std::make_shared<CPCommand>(),
        std::make_shared<CPRCommand>(),
        std::make_shared<MVCommand>(),
        std::make_shared<MVRCommand>(),
        std::make_shared<GetAclCommand>(),
        std::make_shared<WaitWatchCommand>(),
    };

    for (auto & command : list)
        commands.emplace(command->getName(), std::move(command));

    return commands;
}

VectorWithMemoryTracking<String> createRegisteredCommandNames(const KeeperClientBase::CommandsMap & commands)
{
    VectorWithMemoryTracking<String> names;
    names.reserve(commands.size() + four_letter_word_commands.size());

    for (const auto & [name, _] : commands)
        names.push_back(name);

    for (const auto & command : four_letter_word_commands)
        names.push_back(command);

    std::sort(names.begin(), names.end());
    return names;
}

}

String formatKeeperNodeName(const String & name)
{
    /// parseKeeperArg in bare mode only consumes BareWord, Slash, Dot, Number,
    /// Minus tokens. Any other character (semicolons, parens, quotes, operators,
    /// control chars, non-ASCII, etc.) would stop the parser. We check whether
    /// each byte is safe for bare output; spaces and backslashes are safe with
    /// escaping; everything else that the tokenizer treats specially needs quoting.
    bool needs_escaping = false; /// spaces/backslashes — can use backslash escaping
    bool needs_quoting = name.contains("--"); /// The lexer treats two dashes as a comment.
    for (unsigned char c : name)
    {
        if (c == ' ' || c == '\\')
            needs_escaping = true;
        else if (!isWordCharASCII(c) && c != '/' && c != '.' && c != '-')
            needs_quoting = true;
    }

    if (!needs_escaping && !needs_quoting)
        return name;

    /// If the name only has spaces and backslashes, use backslash escaping.
    /// This preserves prefix matching for tab completion (the user types bare
    /// characters, and the escaped form shares the same prefix).
    if (!needs_quoting)
    {
        String result;
        result.reserve(name.size() + 4);
        for (unsigned char c : name)
        {
            if (c == ' ' || c == '\\')
                result += '\\';
            result += static_cast<char>(c);
        }
        return result;
    }

    /// Name contains characters not safe for bare output (semicolons, parens,
    /// quotes, non-ASCII, etc.) — must use single-quoted form with \' and \\
    /// escaping. Unquoted completion skips these names; they are offered only
    /// after the user opens a quote (`ls /dir/'`).
    return "'" + escapeQuotedName(name, '\'') + "'";
}

const KeeperClientBase::CommandsMap & KeeperClientBase::getCommands()
{
    static const CommandsMap commands = createCommandsMap();
    return commands;
}

KeeperCompletionResult KeeperClientBase::completeQueryPrefix(
    std::string_view prefix, const std::function<zkutil::ZooKeeperPtr()> & get_zookeeper, size_t limit) const
{
    KeeperCompletionResult result;
    const auto command_start = std::min(prefix.find_first_not_of(WORD_BREAK_CHARACTERS), prefix.size());
    const auto command_end = prefix.find_first_of(WORD_BREAK_CHARACTERS, command_start);
    if (command_end == std::string_view::npos)
    {
        result.replace_start = command_start;
        static const auto names = createRegisteredCommandNames(getCommands());
        const auto typed = prefix.substr(command_start);
        for (const auto & name : names)
        {
            if (name.starts_with(typed))
                addCompletion(result, name, limit);
        }
        return result;
    }

    result.replace_start = prefix.find_last_of(WORD_BREAK_CHARACTERS) + 1;
    const auto word = prefix.substr(result.replace_start);
    const auto path = parseCompletionPath(prefix.substr(command_end));
    const String parent = path.parent.empty() ? cwd : getAbsolutePath(path.parent);
    auto keeper = get_zookeeper();
    if (!keeper)
        return result;

    try
    {
        const auto children = keeper->getChildren(parent);
        VectorWithMemoryTracking<std::string_view> matches;
        for (const auto & child : children)
        {
            auto extension = completeChild(path, child);
            if (!extension)
                continue;
            addCompletion(result, std::move(*extension), limit);
            if (!limit || result.count <= limit)
                matches.emplace_back(child);
        }

        /// Distinct siblings cannot share a trailing slash or a closing quote.
        /// The common prefix therefore needs no child metadata.
        if (limit && result.count > limit)
        {
            result.common_prefix.insert(0, word);
            return result;
        }

        appendDirectorySlashes(*keeper, parent, matches, result.completions);
    }
    catch (const Coordination::Exception &)
    {
        /// Without `MULTI_READ`, a denied child stat can expire the TCP session.
        /// Keep any names already returned by the readable parent.
        if (result.completions.empty())
            return result;
    }

    if (path.quote)
    {
        for (auto & completion : result.completions)
            if (!completion.ends_with('/'))
                completion += path.quote;
    }

    std::sort(result.completions.begin(), result.completions.end());
    for (auto & completion : result.completions)
        completion.insert(0, word);
    return result;
}

String KeeperClientBase::executeFourLetterCommand(const String & /* command */)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "4lwc is not implemented");
}

void KeeperClientBase::askConfirmation(const String & prompt, std::function<void()> && callback)
{
    if (!ask_confirmation)
    {
        callback();
        return;
    }

    cout << prompt << " Continue?\n" << flush;
    waiting_confirmation = true;
    confirmation_callback = callback;
}

String KeeperClientBase::getAbsolutePath(const String & relative) const
{
    /// A ZooKeeper path, not a filesystem one, so it is joined and normalized as a string.
    /// `weakly_canonical` - which this used to call - stats every prefix against the local
    /// filesystem and resolves any symlink it finds there, which for a znode path is both wasted
    /// work and wrong; and `std::filesystem` on Windows treats `\` as a separator and reads the
    /// path through the active code page. `lexicallyNormalizeZooKeeperPath` leaves no trailing
    /// separator, so there is nothing to trim afterwards.
    if (relative.starts_with('/'))
        return zkutil::lexicallyNormalizeZooKeeperPath(relative);
    return zkutil::lexicallyNormalizeZooKeeperPath(zkutil::joinZooKeeperPath(cwd, relative));
}

void KeeperClientBase::executeQueryText(const String & text)
{
    if (waiting_confirmation)
    {
        waiting_confirmation = false;
        if (text.size() == 1 && (text == "y" || text == "Y"))
            confirmation_callback();
        return;
    }

    const char * begin = text.data();
    const char * end = begin + text.size();

    /// Tokenize once for the entire input. We use skip_insignificant=false
    /// so that whitespace tokens are explicit — needed for `\ ` (escaped space)
    /// handling in parseKeeperArg. We avoid tryParseQuery because it rejects
    /// Error tokens (like `\`) during its lookahead scan.
    Tokens tokens(begin, end, 0, false);
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    while (!pos->isEnd())
    {
        /// Skip leading whitespace and semicolons (to support multi statements).
        while (!pos->isEnd() && (pos->type == TokenType::Whitespace || pos->type == TokenType::Semicolon))
            ++pos;

        if (pos->isEnd())
            break;

        KeeperParser parser;
        ASTPtr res;
        Expected expected;
        const char * statement_begin = pos->begin;
        bool parsed = parser.parse(pos, res, expected);

        if (!parsed || !res)
        {
            /// Report the furthest position the parser reached and what it expected there,
            /// unless it failed on the command name itself.
            const char * error_pos = statement_begin;
            if (expected.max_parsed_pos && expected.max_parsed_pos > statement_begin)
                error_pos = expected.max_parsed_pos;

            cerr << "Syntax error at position " << (error_pos - begin);
            if (error_pos > statement_begin)
                writeExpected(cerr, expected);
            cerr << "\n" << flush;
            return;
        }

        /// Skip trailing whitespace after the parsed command.
        while (!pos->isEnd() && pos->type == TokenType::Whitespace)
            ++pos;

        /// After a command, the next token must be a semicolon (statement
        /// separator) or end-of-stream. Anything else is trailing garbage
        /// (e.g. "create /x v garbage") — report without executing.
        if (!pos->isEnd() && pos->type != TokenType::Semicolon)
        {
            cerr << "Syntax error: unexpected trailing input at position " << (pos->begin - begin);
            /// An optional argument which failed to parse, e.g. a misspelled mode of `create`.
            if (expected.max_parsed_pos == pos->begin)
                writeExpected(cerr, expected);
            cerr << "\n" << flush;
            return;
        }

        auto * query = res->as<ASTKeeperQuery>();

        auto command = getCommands().find(query->command);
        command->second->execute(query, this);
    }
}

void KeeperClientBase::processQueryText(const String & text)
{
    try
    {
        executeQueryText(text);
    }
    catch (Coordination::Exception & err)
    {
        cerr << err.message() << "\n" << flush;
    }
}

KeeperClientBase::KeeperClientBase(WriteBuffer & cout_, WriteBuffer & cerr_)
    : cout(cout_), cerr(cerr_)
{
}

}
