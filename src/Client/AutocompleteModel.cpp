#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstring>
#include <string>
#include <vector>
#include <base/defines.h>

#include <Client/AutocompleteModel.h>
#include <Common/StringUtils.h>
#include <Parsers/Lexer.h>
#include <Parsers/CommonParsers.h>


static std::string toUpperCaseString(const char * begin, const char * end)
{
    std::string result;

    result.reserve(end - begin);

    for (const char * ptr = begin; ptr != end; ++ptr)
    {
        result += static_cast<char>(std::toupper(static_cast<unsigned char>(*ptr)));
    }

    return result;
}

bool AutocompleteModel::isTokenIdentifier(const DB::Token & token) const
{
    if (token.type == DB::TokenType::QuotedIdentifier)
    {
        return true;
    }
    if (token.type != DB::TokenType::BareWord)
    {
        return false;
    }
    std::string token_content_uppercase = toUpperCaseString(token.begin, token.end);
    if (DB::getKeyWordSet().contains(token_content_uppercase))
    {
        return false;
    }
    return true;
}

bool AutocompleteModel::isTokenLiteral(const DB::Token & token) const
{
    return (
        token.type == DB::TokenType::StringLiteral || token.type == DB::TokenType::Number
        || toUpperCaseString(token.begin, token.end) == "NULL");
}

bool AutocompleteModel::isBadRec(const std::string & rec) const
{
    return rec.empty() || rec == bos || rec == literal_placeholder;
}

std::vector<AutocompleteModel::Prediction>
AutocompleteModel::predictNextWords(DB::Lexer & lexer, std::string_view required_prefix, size_t limit) const
{
    /// Do not gate on whether any history was seeded: `clickhouse-local` usually has no query log,
    /// and a fresh session whose history load failed still learns from queries entered this
    /// session. `KneserNey::empty` guards the empty-model case below, so with no data we simply
    /// return no completions.
    Tokens tokens;
    if (!preprocessTokens(lexer, tokens) || markov.empty())
        return {};

    /// `addQuery` left-pads every training query with BOS markers, so the query-start n-grams the
    /// model learns are BOS-prefixed. Pad the prediction context the same way, otherwise the first
    /// `markov_order - 1` real tokens of a query (the common positions right after `SELECT`,
    /// `INSERT`, ...) could never match the full-order query-start statistics and would always back
    /// off to shorter contexts.
    tokens.contexts.insert(tokens.contexts.begin(), markov_order - 1, bos);

    /// The candidates are filtered before they are ranked, not after: the few best words of the
    /// whole vocabulary rarely begin with what is typed.
    const bool case_insensitive
        = std::none_of(required_prefix.begin(), required_prefix.end(), [](char c) { return isUpperAlphaASCII(c); });
    auto is_candidate = [&](const std::string & word)
    {
        if (isBadRec(word) || word.size() < required_prefix.size())
            return false;
        const std::string_view beginning = std::string_view(word).substr(0, required_prefix.size());
        return case_insensitive ? equalsCaseInsensitive(beginning, required_prefix) : beginning == required_prefix;
    };

    std::vector<Prediction> predictions;
    for (auto & prediction : markov.predictNext(tokens.contexts, limit, is_candidate))
    {
        bool after_space = false;
        if (!tokens.contexts.empty())
        {
            auto spaced = spaced_after_punctuation.find(gapKey(tokens.contexts.back(), contextOfWord(prediction.word)));
            after_space = spaced != spaced_after_punctuation.end() && spaced->second;
        }
        predictions.push_back(Prediction{
            .word = std::move(prediction.word), .probability = static_cast<double>(prediction.score), .after_space = after_space});
    }
    return predictions;
}

void AutocompleteModel::addQuery(DB::Lexer & lexer)
{
    if (markov_order == 0)
    {
        return;
    }

    Tokens tokens;
    if (!preprocessTokens(lexer, tokens) || tokens.words.empty())
        return;

    /// The queries are learned from the oldest to the newest, so the way the user types now wins.
    for (size_t i = 1; i < tokens.contexts.size(); ++i)
        if (tokens.gaps[i] != Gap::NotAfterPunctuation)
            spaced_after_punctuation.insert_or_assign(gapKey(tokens.contexts[i - 1], tokens.contexts[i]), tokens.gaps[i] == Gap::Spaced);

    tokens.words.insert(tokens.words.begin(), markov_order - 1, bos);
    tokens.contexts.insert(tokens.contexts.begin(), markov_order - 1, bos);

    markov.addFullQuery(tokens.contexts, tokens.words);

    /// TODO: maybe increase only if the model has changed?
    markov.incTimestamp();
}

bool AutocompleteModel::isBareWordEqualToString(const DB::Token & token, const std::string & str) const
{
    return token.type == DB::TokenType::BareWord && toUpperCaseString(token.begin, token.end) == str;
}


void AutocompleteModel::squashTokens(
    std::vector<DB::Token> & tokens, size_t start_index, size_t end_index, const std::string & operator_literal) const
{
    auto it = bare_words_operators.find(operator_literal);
    if (it != bare_words_operators.end())
    {
        const char * begin_replacement = it->c_str();
        const char * end_replacement = begin_replacement + std::strlen(begin_replacement);
        DB::Token new_token(DB::TokenType::BareWord, begin_replacement, end_replacement);

        tokens.erase(tokens.begin() + start_index, tokens.begin() + end_index + 1);

        tokens.insert(tokens.begin() + start_index, new_token);
    }
}


void AutocompleteModel::squashOperatorTokens(std::vector<DB::Token> & tokens) const
{
    if (tokens.size() < 3)
    {
        return;
    }

    size_t initial_size = tokens.size();
    size_t replaced_2_cnt = 0;
    size_t replaced_3_cnt = 0;
    std::vector<std::string> after_not = {"BETWEEN", "IN", "LIKE", "EXISTS"};
    std::vector<std::string> before_not = {"AND", "OR"};

    for (size_t i = 1; i != tokens.size(); ++i)
    {
        if (i >= 2)
        {
            if (isBareWordEqualToString(tokens[i - 2], "GLOBAL") && isBareWordEqualToString(tokens[i - 1], "NOT")
                && isBareWordEqualToString(tokens[i], "IN"))
            {
                squashTokens(tokens, i - 2, i, "GLOBAL NOT IN");
                i -= 2;
                replaced_3_cnt++;
                continue;
            }
        }

        if (isBareWordEqualToString(tokens[i - 1], "GLOBAL") && isBareWordEqualToString(tokens[i], "IN"))
        {
            squashTokens(tokens, i - 1, i, "GLOBAL IN");
            i--;
            replaced_2_cnt++;
            continue;
        }

        /// After squashing we decrement `i` and must restart the outer loop, otherwise the checks
        /// below would read `tokens[i - 1]` with a possibly-zero `i` (e.g. an incomplete `NOT IN x `
        /// squashes the first two tokens, leaving `i == 0` and reading before the vector). A plain
        /// `continue` inside the inner `for` would only restart the inner loop, so use a flag.
        bool squashed = false;

        for (const auto & word : after_not)
        {
            if (isBareWordEqualToString(tokens[i - 1], "NOT") && isBareWordEqualToString(tokens[i], word))
            {
                std::string operator_literal = "NOT ";
                operator_literal += word;
                squashTokens(tokens, i - 1, i, operator_literal);
                i--;
                replaced_2_cnt++;
                squashed = true;
                break;
            }
        }

        if (squashed)
            continue;

        for (const auto & word : before_not)
        {
            if (isBareWordEqualToString(tokens[i - 1], word) && isBareWordEqualToString(tokens[i], "NOT"))
            {
                std::string operator_literal = word;
                operator_literal += " NOT";
                squashTokens(tokens, i - 1, i, operator_literal);
                i--;
                replaced_2_cnt++;
                squashed = true;
                break;
            }
        }

        if (squashed)
            continue;


        if (tokens[i - 1].type == DB::TokenType::Minus)
        {
            if (i >= 2 && !(isTokenIdentifier(tokens[i - 2]) || isTokenLiteral(tokens[i - 2])))
            {
                // If the current token is a Number, squash the Minus and Number tokens
                if (tokens[i].type == DB::TokenType::Number)
                {
                    const char * begin_replacement = tokens[i - 1].begin;
                    const char * end_replacement = tokens[i].end;
                    DB::Token new_token(DB::TokenType::Number, begin_replacement, end_replacement);

                    tokens.erase(tokens.begin() + i - 1, tokens.begin() + i + 1);

                    tokens.insert(tokens.begin() + i - 1, new_token);

                    i--;
                    replaced_2_cnt++;
                }
            }
        }
    }
    chassert(tokens.size() == initial_size - replaced_2_cnt - 2 * replaced_3_cnt);
}

bool AutocompleteModel::isSquashedOperator(const DB::Token & token)
{
    auto it = bare_words_operators.find(std::string(token.begin, token.end));
    return it != bare_words_operators.end() && it->data() == token.begin;
}

std::string AutocompleteModel::gapKey(const std::string & previous_context, const std::string & context)
{
    /// A zero byte separates the two: no token of a query has it, except inside a quoted identifier.
    std::string key;
    key.reserve(previous_context.size() + 1 + context.size());
    key += previous_context;
    key += '\0';
    key += context;
    return key;
}

std::string AutocompleteModel::contextOfWord(const std::string & word)
{
    const char * end = word.data() + word.size();
    DB::Lexer lexer(word.data(), end);
    DB::Token token = lexer.nextToken();
    /// A negative number is a single token of the model, see `squashOperatorTokens`.
    if (token.type == DB::TokenType::Minus)
        token = lexer.nextToken();
    const bool is_literal = token.end == end
        && (token.type == DB::TokenType::StringLiteral || token.type == DB::TokenType::Number || token.type == DB::TokenType::HereDoc);
    return is_literal ? literal_placeholder : toLowerCopyASCII(word);
}

AutocompleteModel::Tokens AutocompleteModel::tokensToStrings(const std::vector<DB::Token> & tokens) const
{
    Tokens result;
    result.words.reserve(tokens.size());
    result.contexts.reserve(tokens.size());
    result.gaps.reserve(tokens.size());
    for (size_t i = 0; i < tokens.size(); ++i)
    {
        const auto & token = tokens[i];

        Gap gap = Gap::NotAfterPunctuation;
        if (i > 0 && !isWordCharASCII(tokens[i - 1].end[-1]))
        {
            /// A token of the query that is not the first one has the text of the query before it.
            /// A multi-word operator is not in the text of the query, and it is a word: there is
            /// whitespace between it and a punctuation mark.
            gap = isSquashedOperator(token) || isWhitespaceASCII(token.begin[-1]) ? Gap::Spaced : Gap::Glued;
        }
        result.gaps.push_back(gap);

        std::string word(token.begin, token.end);
        if (token.type == DB::TokenType::StringLiteral || token.type == DB::TokenType::Number
            || token.type == DB::TokenType::HereDoc)
        {
            /// In a context, a literal stands for any literal: it pools the statistics of e.g.
            /// `LIMIT 10` and `LIMIT 100` into one n-gram, so what follows a literal does not
            /// depend on its value. As the next token, a literal is predicted with its value, the
            /// way the user typed it: after `LIMIT`, the limits that the user has given before.
            /// A literal that cannot be drawn as a hint (it is long, or it has a line break or
            /// another control character) is learned as the placeholder, which is never predicted
            /// (see `isBadRec`). The `NULL` keyword-like literal is an ordinary word.
            const bool is_predicted = word.size() <= max_predicted_literal_size
                && std::none_of(word.begin(), word.end(), isControlASCII);

            result.contexts.push_back(literal_placeholder);
            if (is_predicted)
                result.words.push_back(std::move(word));
            else
                result.words.push_back(literal_placeholder);
        }
        else
        {
            /// As the next token, a word is kept exactly as typed, keywords included.
            /// Canonicalizing keywords (e.g. upper-casing them) looks tempting, but a keyword can
            /// only be told from an identifier by parsing: `default` and `system` are common
            /// *identifiers* that collide with keyword names, and rewriting them made the model
            /// predict `DEFAULT` and `SYSTEM` after `FROM`. In a context, the case does not
            /// matter: the user who has `SELECT` in the history and types `select` now is in the
            /// same place of a query, and the identifiers that differ only by the case are too
            /// rare to keep the statistics of such contexts apart.
            result.contexts.push_back(toLowerCopyASCII(word));
            result.words.push_back(std::move(word));
        }
    }
    chassert(result.words.size() == tokens.size());
    chassert(result.contexts.size() == tokens.size());
    chassert(result.gaps.size() == tokens.size());
    return result;
}


bool AutocompleteModel::preprocessTokens(DB::Lexer & lexer, Tokens & tokens) const
{
    std::vector<DB::Token> tokens_from_lexer{};

    while (true)
    {
        DB::Token token = lexer.nextToken();

        if (token.isEnd())
            break;

        if (token.isError())
            return false;

        if (!token.isSignificant())
            continue;

        tokens_from_lexer.push_back(token);
    }

    squashOperatorTokens(tokens_from_lexer);

    tokens = tokensToStrings(tokens_from_lexer);
    return true;
}


const std::string AutocompleteModel::bos = "<BOS>";

/// The angle brackets make a collision with a real token impossible: the lexer never produces them
/// as part of a bare word.
const std::string AutocompleteModel::literal_placeholder = "<LITERAL>";

const std::unordered_set<std::string> AutocompleteModel::bare_words_operators{
    "AND",
    "OR",
    "NOT",
    "AND NOT",
    "OR NOT",
    "IN",
    "NOT IN",
    "LIKE",
    "NOT LIKE",
    "BETWEEN",
    "NOT BETWEEN",
    "GLOBAL IN",
    "GLOBAL NOT IN",
    "EXISTS",
    "NOT EXISTS",
};
