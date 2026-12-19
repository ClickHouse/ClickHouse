#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_set>
#include <vector>
#include <Parsers/Lexer.h>
#include <Client/MarkovModel.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


/// Predicts the next SQL token from a Kneser-Ney n-gram (Markov) model seeded from the user's
/// query history and updated with every query entered during the session.
///
/// A token has two forms in the model:
///  - As the next token to predict, it is kept exactly as it was typed, whatever it is: a keyword,
///    an identifier, a punctuation mark or an operator, a literal with its value.
///  - As a part of the context that the next token is predicted from, it is normalized. It is
///    compared without regard to the case, so `select` and `SELECT` are the same context. And
///    every literal is the same placeholder, so what follows `LIMIT 10` is learned from the
///    queries with any other limit as well.
/// Multi-word operators (`NOT IN`, `GLOBAL NOT IN`, ...) are squashed into single tokens.
///
/// The model also remembers whether a token was typed after whitespace when it followed a
/// punctuation mark (see `Gap`): a prediction that is shown right after a punctuation mark is typed
/// the same way, `SELECT * FROM` but `count(*)`.
///
/// This is the Markov-only core. A small transformer that predicts the *type* of the next token
/// (literal / identifier / operator / keyword) to route per-type Markov models can be layered on
/// top in a follow-up without changing this interface.
class AutocompleteModel
{
private:
    /// The next token is predicted from up to `markov_order - 1` previous ones. A long context is
    /// what tells a query that is typed again from a query that only begins the same way: on a
    /// corpus of example queries, the predictions that the model is sure of were right more often
    /// with every token of the context up to five, and about as often with more.
    size_t markov_order = 6;

    KneserNey markov = KneserNey(markov_order);

    /// Left-padding marker so a query's first real tokens still have a full-order context.
    static const std::string bos;

    /// Stands for every literal in a context, and for a literal that is not predicted as it is
    /// (see `tokensToStrings`).
    static const std::string literal_placeholder;

    /// A literal is predicted with its value if it is not longer than this and is in one line:
    /// a prediction is drawn as a hint in the line that is being typed, or as a row below it.
    static constexpr size_t max_predicted_literal_size = 256;

    /// How a token is typed after a token that does not end with a word character (a punctuation
    /// mark, an operator, a quoted identifier, a string literal): right after it, or after
    /// whitespace. After a token that ends with a word character it does not matter: no prediction
    /// is shown there before a word break is typed.
    enum class Gap : uint8_t
    {
        NotAfterPunctuation,
        Glued,
        Spaced,
    };

    /// The tokens of a (partial) query in the two forms, see above: one string of each per token.
    struct Tokens
    {
        std::vector<std::string> words;
        std::vector<std::string> contexts;
        std::vector<Gap> gaps;
    };

    /// Whether a token was typed after whitespace when it followed a punctuation mark: `Gap::Spaced`
    /// or `Gap::Glued` in the query that was learned last, by `gapKey` of the two tokens.
    DB::UnorderedMapWithMemoryTracking<std::string, bool> spaced_after_punctuation;

    /// Both tokens are in the form of a context, so the answer does not depend on the case of
    /// a word or on the value of a literal.
    [[nodiscard]] static std::string gapKey(const std::string & previous_context, const std::string & context);

    /// The form that a predicted word has as a context.
    [[nodiscard]] static std::string contextOfWord(const std::string & word);

    /// A multi-word operator that was made of several tokens of the query, see `squashTokens`.
    [[nodiscard]] static bool isSquashedOperator(const DB::Token & token);

    const static std::unordered_set<std::string> bare_words_operators;

    [[nodiscard]] bool isBareWordEqualToString(const DB::Token & token, const std::string & str) const;

    [[nodiscard]] bool isTokenIdentifier(const DB::Token & token) const;
    [[nodiscard]] bool isTokenLiteral(const DB::Token & token) const;

    void squashTokens(std::vector<DB::Token> & tokens, size_t start_index, size_t end_index, const std::string & operator_literal) const;
    void squashOperatorTokens(std::vector<DB::Token> & tokens) const;

    [[nodiscard]] Tokens tokensToStrings(const std::vector<DB::Token> & tokens) const;

    /// Lex `lexer` into the tokens that the Markov model consumes.
    /// Returns false if the text cannot be lexed (e.g. it ends inside a string literal).
    [[nodiscard]] bool preprocessTokens(DB::Lexer & lexer, Tokens & tokens) const;

    /// The words of the model that are not tokens of a query, so they are never shown: the padding
    /// marker and the literal placeholder.
    [[nodiscard]] bool isBadRec(const std::string & rec) const;

public:
    struct Prediction
    {
        std::string word;
        /// The estimate of the model for the probability of the word in this context.
        double probability = 0;
        /// The context ends with a punctuation mark, and after it this word was typed after
        /// whitespace: right after the punctuation mark, the word is to be shown after a space.
        bool after_space = false;
    };

    /// Predict up to `limit` next tokens for the (partial) query in `lexer`, most likely first.
    /// Only the tokens that begin with `required_prefix` are considered - without regard to the
    /// case if it has no upper case letters, the way the completion matches the word being typed.
    std::vector<Prediction> predictNextWords(DB::Lexer & lexer, std::string_view required_prefix, size_t limit) const;

    /// Feed a completed query into the model so subsequent predictions reflect it.
    void addQuery(DB::Lexer & lexer);
};
