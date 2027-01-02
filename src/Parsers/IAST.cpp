#include <Parsers/IAST.h>
#include <Parsers/HiddenSecretsCollector.h>

#include <IO/Operators.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Array.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Poco/String.h>
#include <Common/SecretString.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>

#include <algorithm>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Verify that we did not increase the size of IAST by accident.
static_assert(sizeof(IAST) <= 32);

void intrusive_ptr_add_ref(const IAST * p) noexcept
{
    p->ref_counter.fetch_add(1, std::memory_order_relaxed);
}

void intrusive_ptr_release(const IAST * p) noexcept
{
    if (p->ref_counter.fetch_sub(1, std::memory_order_acq_rel) == 1)
    {
        struct LinkedList
        {
            ASTs children;
            LinkedList * next = nullptr;

            static LinkedList * create(IAST * ptr)
            {
                if (ptr->children.empty())
                {
                    delete ptr;
                    return nullptr;
                }

                ASTs children;
                children.swap(ptr->children);
                void * storage = dynamic_cast<void *>(ptr);
                ptr->~IAST();
                LinkedList * elem = new (storage) LinkedList;
                elem->children.swap(children);
                return elem;
            }
        };

        static_assert(sizeof(LinkedList) <= sizeof(IAST));

        const IAST * const_ptr = p;
        IAST * ptr = const_cast<IAST *>(const_ptr);

        LinkedList * list_head = LinkedList::create(ptr);

        while (list_head)
        {
            ASTs children;
            children.swap(list_head->children);
            {
                LinkedList * next = list_head->next;
                list_head->~LinkedList();
                operator delete(list_head);
                list_head = next;
            }

            for (auto & child : children)
            {
                if (child == nullptr || child->use_count() != 1)
                    continue;

                ptr = const_cast<IAST *>(child.detach());
                chassert(ptr->ref_counter.fetch_sub(1, std::memory_order_acq_rel) == 1);

                LinkedList * elem = LinkedList::create(ptr);
                if (elem)
                {
                    elem->next = list_head;
                    list_head = elem;
                }
            }
        }
    }
}

namespace ErrorCodes
{
    extern const int TOO_BIG_AST;
    extern const int TOO_DEEP_AST;
    extern const int UNKNOWN_ELEMENT_IN_AST;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

IAST::IAST(const IAST & other)
    : TypePromotion<IAST>()
    , children(other.children)
    , ref_counter(0)
    , flags_storage(other.flags_storage)
{
}

IAST & IAST::operator=(const IAST & other)
{
    if (this == &other)
        return *this;
    children = other.children;
    flags_storage = other.flags_storage;
    return *this;
}

IAST::~IAST() = default;

size_t IAST::size() const
{
    size_t res = 1;
    for (const auto & child : children)
        res += child->size();

    return res;
}

size_t IAST::checkSize(size_t max_size) const
{
    checkStackSize();
    size_t res = 1;
    for (const auto & child : children)
        res += child->checkSize(max_size);

    if (res > max_size)
        throw Exception(ErrorCodes::TOO_BIG_AST, "AST is too big. Maximum: {}", max_size);

    return res;
}


IASTHash IAST::getTreeHash(bool ignore_aliases) const
{
    SipHash hash_state;
    updateTreeHash(hash_state, ignore_aliases);
    return getSipHash128AsPair(hash_state);
}


void IAST::updateTreeHash(SipHash & hash_state, bool ignore_aliases) const
{
    checkStackSize();
    updateTreeHashImpl(hash_state, ignore_aliases);
    hash_state.update(children.size());
    for (const auto & child : children)
        child->updateTreeHash(hash_state, ignore_aliases);
}


void IAST::updateTreeHashImpl(SipHash & hash_state, bool /*ignore_aliases*/) const
{
    auto id = getID();
    hash_state.update(id.data(), id.size());
}


size_t IAST::checkDepthImpl(size_t max_depth) const
{
    VectorWithMemoryTracking<std::pair<ASTPtr, size_t>> stack;
    stack.reserve(children.size());

    for (const auto & i: children)
        stack.push_back({i, 1});

    size_t res = 0;

    while (!stack.empty())
    {
        auto top = stack.back();
        stack.pop_back();

        if (top.second >= max_depth)
            throw Exception(ErrorCodes::TOO_DEEP_AST, "AST is too deep. Maximum: {}", max_depth);

        res = std::max(res, top.second);

        for (const auto & i: top.first->children)
            stack.push_back({i, top.second + 1});
    }

    return res;
}

/** `CLICKHOUSE_PARSER_NO_FORMATTING` builds a parser that cannot turn an AST back into SQL.
  *
  * Formatting is a fifth of the standalone parser, and nothing in it can be left out piecemeal: it
  * is one virtual function reached from every AST node, so the linker keeps all 116 implementations
  * as long as a single call goes through that slot. Cutting the calls here cuts all of it - the
  * formatters themselves, the secret masking they run afterwards, and everything only they use.
  *
  * Parsing itself does reach the formatter in a normal build, in the handful of places that have to
  * keep a fragment of the query as a string - see `astText`, which is where that switches over to
  * the query text. Everything else that formats does so to describe an AST node in an error
  * message, and gets a placeholder here: an exception thrown by a build that only parses is either
  * a syntax error, which quotes the query text rather than the AST, or a logical error, which comes
  * with a stack trace.
  */
String IAST::formatWithPossiblyHidingSensitiveData(
    size_t max_length,
    bool one_line,
    bool show_secrets,
    bool print_pretty_type_names,
    IdentifierQuotingRule identifier_quoting_rule,
    IdentifierQuotingStyle identifier_quoting_style,
    bool ignore_redundant_parentheses) const
{
#if defined(CLICKHOUSE_PARSER_NO_FORMATTING)
    UNUSED(max_length, one_line, show_secrets, print_pretty_type_names, identifier_quoting_rule, identifier_quoting_style,
        ignore_redundant_parentheses);
    return "<AST>";  /// Only ever reaches an error message - see above.
#else
    WriteBufferFromOwnString buf;
    FormatSettings settings(one_line);
    settings.show_secrets = show_secrets;
    settings.print_pretty_type_names = print_pretty_type_names;
    settings.identifier_quoting_rule = identifier_quoting_rule;
    settings.identifier_quoting_style = identifier_quoting_style;
    settings.ignore_redundant_parentheses = ignore_redundant_parentheses;
    if (!show_secrets)
    {
        HiddenSecretsCollector hidden_secrets;
        return wipeSensitiveDataAndCutToLength(formatHidingSecrets(*this, settings, hidden_secrets), max_length, true);
    }
    format(buf, settings);
    return wipeSensitiveDataAndCutToLength(buf.str(), max_length, false);
#endif
}

String astText(const IAST & ast, std::string_view source_text)
{
#if defined(CLICKHOUSE_PARSER_NO_FORMATTING)
    UNUSED(ast);
    return String(source_text);
#else
    UNUSED(source_text);
    return ast.formatWithSecretsOneLine();
#endif
}

String IAST::formatForLogging(size_t max_length) const
{
    return formatWithPossiblyHidingSensitiveData(
        /*max_length=*/max_length,
        /*one_line=*/true,
        /*show_secrets=*/false,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks);
}

String IAST::formatForErrorMessage() const
{
    String text = formatWithPossiblyHidingSensitiveData(
        /*max_length=*/0,
        /*one_line=*/true,
        /*show_secrets=*/false,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks);

    /// Tables and joins are formatted with a separator in front.
    trimLeft(text);
    return text;
}

template <typename StringType>
StringType IAST::formatWithSecretsOneLine() const
{
    return StringType(formatWithPossiblyHidingSensitiveData(
        /*max_length=*/0,
        /*one_line=*/true,
        /*show_secrets=*/true,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks));
}

template String IAST::formatWithSecretsOneLine<String>() const;
template SecretString IAST::formatWithSecretsOneLine<SecretString>() const;

String IAST::formatWithSecretsMultiLine() const
{
    return formatWithPossiblyHidingSensitiveData(
        /*max_length=*/0,
        /*one_line=*/false,
        /*show_secrets=*/true,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks);
}

String IAST::formatIgnoringRedundantParentheses() const
{
    return formatWithPossiblyHidingSensitiveData(
        /*max_length=*/0,
        /*one_line=*/true,
        /*show_secrets=*/true,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks,
        /*ignore_redundant_parentheses=*/true);
}

bool IAST::childrenHaveSecretParts() const
{
    checkStackSize();

    for (const auto & child : children)
    {
        if (child->hasSecretParts())
            return true;
    }
    return false;
}

void IAST::cloneChildren()
{
    checkStackSize();
    for (auto & child : children)
        child = child->clone();
}

String IAST::validatePointersToChildren() const
{
    /// The number of references to each node that its parents account for, and one of the parents for the message.
    struct Referenced
    {
        size_t count = 0;
        const IAST * parent = nullptr;
    };

    UnorderedMapWithMemoryTracking<const IAST *, Referenced> referenced;
    VectorWithMemoryTracking<const IAST *> stack{this};

    auto add = [&](const IAST * parent, const IAST * node)
    {
        auto [it, inserted] = referenced.try_emplace(node);
        ++it->second.count;
        it->second.parent = parent;
        if (inserted)
            stack.push_back(node);
    };

    while (!stack.empty())
    {
        const IAST * node = stack.back();
        stack.pop_back();

        for (const auto & child : node->children)
            if (child)
                add(node, child.get());

        const ASTPtr * children_begin = node->children.data();
        const ASTPtr * children_end = children_begin + node->children.size();

        /// The members are only read here.
        const_cast<IAST *>(node)->forEachPointerToChild([&](const IAST **, ASTPtr * smart)
        {
            if (smart && *smart && !(smart >= children_begin && smart < children_end))
                add(node, smart->get());
        });
    }

    for (const auto & [node, info] : referenced)
    {
        if (node == this)
            continue;

        if (node->use_count() != info.count)
            return fmt::format(
                "AST node '{}' has {} references, but its parents (such as '{}') account for {}: "
                "either the tree is shared, or a member that points to the node is not listed in `forEachPointerToChild`",
                node->getID(), node->use_count(), info.parent->getID(), info.count);
    }

    return {};
}

MutableASTPtr IAST::mutate(ASTPtr && ptr)
{
    if (!ptr)
        return {};

    if (ptr->use_count() > 1)
    {
        MutableASTPtr res = ptr->clone();
        ptr.reset();
        return res;
    }

    /// Nobody else refers to the node, so nobody can observe that it is modified.
    return MutableASTPtr(const_cast<IAST *>(ptr.detach()), /* add_ref = */ false);
}

IAST & IAST::mutateInPlace(ASTPtr & ptr)
{
    if (!ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to modify AST subtree which is nullptr");

    if (ptr->use_count() > 1)
        ptr = ptr->clone();

    return const_cast<IAST &>(*ptr);
}

IAST & IAST::mutableChild(size_t index)
{
    if (index >= children.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");

    return mutableChildImpl(children[index]);
}

IAST & IAST::mutableChildImpl(ASTPtr & slot)
{
    const IAST * child = slot.get();
    if (!child)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to modify AST subtree which is nullptr");

    /// The usual case: `slot` is the only reference.
    if (child->use_count() == 1)
        return const_cast<IAST &>(*child);

    /// A child can be referenced by its parent more than once: from `children` and from the members.
    /// It is shared only if there are other references.
    size_t own_references = 0;
    bool slot_is_counted = false;

    for (const auto & elem : children)
    {
        if (elem.get() == child)
        {
            ++own_references;
            slot_is_counted |= (&elem == &slot);
        }
    }

    const ASTPtr * children_begin = children.data();
    const ASTPtr * children_end = children_begin + children.size();

    forEachPointerToChild([&](const IAST **, ASTPtr * smart)
    {
        /// The elements of `children` are counted above, in case a class reports them as its members.
        if (smart && smart->get() == child && !(smart >= children_begin && smart < children_end))
        {
            ++own_references;
            slot_is_counted |= (smart == &slot);
        }
    });

    if (!slot_is_counted)
        ++own_references;

    if (child->use_count() == own_references)
        return const_cast<IAST &>(*child);

    MutableASTPtr copy = child->clone();
    IAST & res = *copy;

    for (auto & elem : children)
        if (elem.get() == child)
            elem = copy;

    /// Keep `child` alive until all the pointers to it are replaced.
    ASTPtr holder = std::move(slot);
    updatePointerToChild(child, copy);
    slot = std::move(copy);

    return res;
}

IAST & IAST::mutableChildImpl(const IAST * child)
{
    for (auto & elem : children)
        if (elem.get() == child)
            return mutableChildImpl(elem);

    throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");
}


String IAST::getColumnName() const
{
    WriteBufferFromOwnString write_buffer;
    appendColumnName(write_buffer);
    return write_buffer.str();
}


String IAST::getColumnNameWithoutAlias() const
{
    WriteBufferFromOwnString write_buffer;
    appendColumnNameWithoutAlias(write_buffer);
    return write_buffer.str();
}


void IAST::FormatSettings::writeIdentifier(WriteBuffer & ostr, const String & name, bool ambiguous) const
{
    checkIdentifier(name);
    bool must_quote
        = (identifier_quoting_rule == IdentifierQuotingRule::Always
           || (ambiguous && identifier_quoting_rule == IdentifierQuotingRule::WhenNecessary));

    if (identifier_quoting_rule == IdentifierQuotingRule::UserDisplay && !must_quote)
    {
        // Quote `name` if it is one of the keywords when `identifier_quoting_rule` is `IdentifierQuotingRule::UserDisplay`
        const auto & keyword_set = getKeyWordSet();
        must_quote = keyword_set.contains(Poco::toUpper(name));
    }
    else if (identifier_quoting_rule == IdentifierQuotingRule::AlwaysUnlessUpperCase && !must_quote)
    {
        /// An external database that folds an unquoted identifier to lower case (PostgreSQL) resolves a
        /// quoted name without upper-case characters to the same column as the unquoted one, so quoting it
        /// is always safe and keeps reserved words such as `where` parsable. Quoting a name that contains
        /// upper-case characters, on the contrary, would turn `Foo` into a case-sensitive reference instead
        /// of the folded `foo`, so such a name is left alone.
        must_quote = std::none_of(name.begin(), name.end(), [](char c) { return isUpperAlphaASCII(c); });
    }

    switch (identifier_quoting_style)
    {
        case IdentifierQuotingStyle::Backticks:
        {
            if (must_quote)
                writeBackQuotedString(name, ostr);
            else
                writeProbablyBackQuotedString(name, ostr);
            break;
        }
        case IdentifierQuotingStyle::DoubleQuotes:
        {
            if (must_quote)
                writeDoubleQuotedString(name, ostr);
            else
                writeProbablyDoubleQuotedString(name, ostr);
            break;
        }
        case IdentifierQuotingStyle::BackticksMySQL:
        {
            if (must_quote)
                writeBackQuotedStringMySQL(name, ostr);
            else
                writeProbablyBackQuotedStringMySQL(name, ostr);
            break;
        }
        case IdentifierQuotingStyle::DoubleQuotesPostgreSQL:
        {
            if (must_quote)
                writeDoubleQuotedStringPostgreSQL(name, ostr);
            else
                writeProbablyDoubleQuotedStringPostgreSQL(name, ostr);
            break;
        }
        case IdentifierQuotingStyle::BackticksSQLite:
        case IdentifierQuotingStyle::BackticksMySQLRemote:
            if (must_quote)
                writeBackQuotedStringSQLite(name, ostr);
            else
                writeProbablyBackQuotedStringSQLite(name, ostr);
            break;
    }
}

void IAST::FormatSettings::checkIdentifier(const String & name) const
{
    if (enforce_strict_identifier_format)
    {
        bool is_word_char_identifier = std::all_of(name.begin(), name.end(), isWordCharASCII);
        if (!is_word_char_identifier)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Identifier '{}' contains characters other than alphanumeric and cannot be when enforce_strict_identifier_format is enabled",
                name);
        }
    }
}

void IAST::dumpTree(WriteBuffer & ostr, size_t indent) const
{
    checkStackSize();
    String indent_str(indent, '-');
    ostr << indent_str << getID() << '\n';
    for (const auto & child : children)
    {
        if (!child)
            throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_AST, "Can't dump a nullptr child");
        child->dumpTree(ostr, indent + 1);
    }
}

std::string IAST::dumpTree(size_t indent) const
{
    WriteBufferFromOwnString wb;
    dumpTree(wb, indent);
    return wb.str();
}

void IAST::writeJSON(WriteBuffer &) const
{
    /// Fail closed: an AST node without its own `writeJSON` override has no faithful JSON
    /// representation. The default would emit `{"type": getID(), ...}` using `getID`, which
    /// the deserialization factory does not recognize, so `parseQueryToJSON` would silently
    /// produce a document that `formatQueryFromJSON` / the `clickhouse_json` dialect cannot
    /// read back. Reject such queries here instead of emitting lossy JSON.
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "AST node of type '{}' does not support JSON serialization (this query is not supported by parseQueryToJSON)",
        getID());
}

void IAST::readJSON(const Poco::JSON::Object & json)
{
    /// Default: read children from the "children" array.
    if (json.has("children"))
    {
        auto arr = json.getArray("children");
        if (!arr)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'children' is not a JSON array during AST JSON deserialization");
        children.reserve(arr->size());
        for (unsigned int i = 0; i < arr->size(); ++i)
        {
            auto child_obj = arr->getObject(i);
            if (!child_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'children' array during AST JSON deserialization", i);
            children.push_back(IAST::createFromJSON(*child_obj));
        }
    }

    /// Aliases are read by ASTWithAlias subclasses via JSONObjectReader::readAlias
    /// in their own readJSON overrides, so we don't handle them here.
}

/// Decide how to emit `parenthesized` parens. When the node has an alias and we are not in an
/// operator-chain context (`frame.need_parens == false`), defer to `ASTWithAlias::formatImpl` so
/// it can emit `(expr) AS alias` instead of `(expr AS alias)` — only the former re-formats to
/// itself and keeps the format-parse-format round-trip stable.
///
/// In operator-chain context (`frame.need_parens == true`) we keep the parens here so the output
/// is `(expr AS alias)`, because the parser would not accept `(expr) AS alias OP rhs` at the top
/// level of a SELECT element / WHERE clause (the alias terminates the SELECT element parser).
static bool decideParensEmission(const IAST & node, const IAST::FormatSettings & settings, IAST::FormatStateStacked & frame)
{
    const bool parens = node.isParenthesized() && !frame.wrapped_in_parens && !settings.ignore_redundant_parentheses;
    frame.wrapped_in_parens = false;
    if (!parens)
        return false;

    if (!frame.need_parens)
    {
        if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(&node);
            with_alias && !with_alias->alias.empty() && !dynamic_cast<const ASTSubquery *>(&node))
        {
            /// Skip the deferral for `ASTSubquery`: its `formatImplWithoutAlias` already emits
            /// `(SELECT ...)` itself, so deferring would produce `((SELECT ...)) AS alias`,
            /// and the parser collapses `((SELECT ...))` to a non-parenthesized subquery,
            /// breaking the round-trip. The default `(formatImpl-output)` wrapping in
            /// `IAST::format` produces `((SELECT ...) AS alias)` which round-trips cleanly.
            frame.parenthesize_alias_inner_only = true;
            frame.current_function = nullptr;
            frame.list_element_index = 0;
            return false;
        }
    }

    /// A multi-element tuple literal naturally formats as `(elem, elem, ...)` — the
    /// parens are part of the value's representation, not grouping parens. Emitting the
    /// `parenthesized` flag's parens on top of that would produce `((1, 2))` for inputs
    /// like `(((1), (2)))` or `NOT ((1, 1, 1))`, where the canonical form is a single
    /// pair. Suppress them here. The aliased-tuple case (`((1, 2)) AS a`) is already
    /// handled by the alias-deferral branch above and remains unaffected.
    if (const auto * literal = dynamic_cast<const ASTLiteral *>(&node);
        literal && literal->value.getType() == Field::Types::Tuple
            && literal->value.safeGet<Tuple>().size() > 1)
    {
        return false;
    }

    /// `ASTSubquery` without an alias always emits its own enclosing `(SELECT ...)` parens.
    /// Adding the `parenthesized` flag's parens on top would produce `((SELECT ...))`,
    /// which the parser collapses back to a non-parenthesized subquery, breaking the
    /// format-parse-format round-trip. The aliased case is different: there `((SELECT ...) AS alias)`
    /// is the canonical form (the alias-deferral branch above explicitly skips `ASTSubquery` so
    /// the outer parens are emitted here instead), so we only suppress when the alias is empty.
    if (const auto * subquery = dynamic_cast<const ASTSubquery *>(&node); subquery && subquery->alias.empty())
        return false;

    /// In function-call form (`allow_operators = false`, set by `EXPLAIN SYNTAX`), an operator
    /// AST is rendered as `funcname(arg1, arg2, ...)` — the function call's own `(...)` parens
    /// already group the expression. Emitting the `parenthesized` flag's outer parens on top
    /// produces redundant grouping like `(multiply(a, b))` at the top level of e.g. a `GROUP BY`
    /// item or a subquery argument. This mirrors the per-argument suppression done inside
    /// `ASTFunction::formatImplWithoutAlias` (where each function-call argument carries
    /// `wrapped_in_parens = true`), extending it to the call sites where the `ASTFunction` is not
    /// itself a function-call argument. The normal formatting path (`allow_operators = true`)
    /// is unchanged so non-`EXPLAIN SYNTAX` callers still round-trip the user's parens.
    if (!frame.allow_operators && dynamic_cast<const ASTFunction *>(&node))
        return false;

    frame.need_parens = false;
    frame.current_function = nullptr;
    frame.list_element_index = 0;
    return true;
}

/// These four are the only calls through the `formatImpl` slot. See the comment on
/// `formatWithPossiblyHidingSensitiveData` for why removing them removes the whole formatter.
#if defined(CLICKHOUSE_PARSER_NO_FORMATTING)

void IAST::format(WriteBuffer & ostr, const FormatSettings & settings) const
{
    UNUSED(ostr, settings);
}

void IAST::format(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    UNUSED(ostr, settings, state, frame);
}

void IAST::format(FormattingBuffer out) const
{
    UNUSED(out);
}

void IAST::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    UNUSED(ostr, settings, state, frame);
}

#else

void IAST::format(WriteBuffer & ostr, const FormatSettings & settings) const
{
    FormatState state;
    FormatStateStacked frame;
    const bool parens = decideParensEmission(*this, settings, frame);
    if (parens)
        ostr.write('(');
    formatImpl(ostr, settings, state, std::move(frame));
    if (parens)
        ostr.write(')');
}

void IAST::format(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    checkStackSize();
    const bool parens = decideParensEmission(*this, settings, frame);
    if (parens)
        ostr.write('(');
    formatImpl(ostr, settings, state, std::move(frame));
    if (parens)
        ostr.write(')');
}

void IAST::format(FormattingBuffer out) const
{
    checkStackSize();
    const bool parens = decideParensEmission(*this, out.settings, out.frame);
    if (parens)
        out.ostr.write('(');
    formatImpl(out.ostr, out.settings, out.state, out.frame);
    if (parens)
        out.ostr.write(')');
}

void IAST::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    formatImpl(FormattingBuffer{ostr, settings, state, std::move(frame)});
}

#endif

void IAST::formatImpl(FormattingBuffer /*out*/) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown element in AST: {}", getID());
}

}
