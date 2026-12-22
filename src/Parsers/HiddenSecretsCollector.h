#pragma once

#include <Core/Types.h>

#include <string_view>

namespace DB
{

class ASTFunction;
class ASTIdentifier;
class IAST;
class Field;

/// The values that formatting a query with its secrets hidden (`IAST::FormatSettings::hidden_secrets`) replaces with
/// `[HIDDEN]`, which the messages of the query hide too (`CurrentThread::attachQuerySecrets`). Values shorter than 8
/// bytes are left out: they are unlikely credentials and would hide the same bytes in unrelated text.
class HiddenSecretsCollector
{
public:
    /// A part of the query that is hidden whole: its text, and the values of the string literals in it.
    void add(const IAST & hidden);
    void add(const Field & hidden);
    /// A text of the query that is shown as `masked`, where parts of it are `[HIDDEN]`.
    void add(std::string_view original, std::string_view masked);
    /// A part of the query that is shown as `masked`, which can hide it whole.
    void add(const IAST & original, std::string_view masked);
    /// A text of the query that is hidden whole, as it is written.
    void addText(std::string_view text) { addValue(text); }
    /// The values of the literals of `ast` and of the settings and query parameters of its `SET` / `SETTINGS`.
    void addLiterals(const IAST & ast);
    /// The values of the literal tokens of `text` (numbers, strings, heredocs), which `normalizeQueryKeepNames` replaces
    /// with `?`: also the values that the parser keeps outside of literals, like the pattern of `COLUMNS`.
    void addLiteralsOfText(std::string_view text);

    Strings extractValues() &&;

private:
    void addValue(std::string_view value);
    void addEscaped(const String & value, String (*quote)(std::string_view));
    void addScalar(const Field & scalar);
    void addIdentifier(const ASTIdentifier & identifier);
    void addQuotedParts(std::string_view text);
    void addMembers(const Field & composite);
    /// The keys, strings and integers of `text`, and whether it is JSON.
    bool addJSONMembers(std::string_view text);
    void addJSONString(std::string_view value);
    void addJSONMembersOfCast(const ASTFunction & cast);

    Strings values;
};

}
