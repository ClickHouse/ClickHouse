#pragma once

#include <cstddef>
#include <string>
#include <unordered_set>
#include <vector>
#include <Parsers/Lexer.h>
#include <Client/MarkovModel.h>


/// Predicts the next SQL tokens from a Kneser-Ney n-gram (Markov) model seeded from the user's
/// query history and updated with every query entered during the session. The model works on a
/// lightly normalized token stream: multi-word operators (`NOT IN`, `GLOBAL NOT IN`, ...) are
/// squashed into single tokens and string/numeric literals are replaced with a placeholder (so
/// that literal values from the query history are never replayed as predictions, and so that
/// queries differing only in literals share their statistics).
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

    /// Stand-in for string/numeric literal tokens (see `tokensToStrings`).
    static const std::string literal_placeholder;

    const static std::unordered_set<std::string> bare_words_operators;
    const static std::unordered_set<DB::TokenType> operator_types;

    bool isBareWordEqualToString(const DB::Token & token, const std::string & str) const;

    bool isTokenIdentifier(const DB::Token & token) const;
    bool isTokenLiteral(const DB::Token & token) const;
    bool isTokenOperator(const DB::Token & prev_token, const DB::Token & token) const;

    void squashTokens(std::vector<DB::Token> & tokens, size_t start_index, size_t end_index, const std::string & operator_literal) const;
    void squashOperatorTokens(std::vector<DB::Token> & tokens) const;

    std::vector<std::string> tokensToStrings(const std::vector<DB::Token> & tokens) const;

    /// Drop candidates that must not or cannot usefully be shown: the padding marker, the literal
    /// placeholder, empty strings, and punctuation-only tokens.
    bool isBadRec(const std::string & rec) const;

public:
    struct Prediction
    {
        std::string word;
        /// The estimate of the model for the probability of the word in this context.
        double probability;
    };

    /// Lex `lexer` into the normalized token-string stream the Markov model consumes.
    /// Returns false if the text cannot be lexed (e.g. it ends inside a string literal).
    bool preprocessTokens(DB::Lexer & lexer, std::vector<std::string> & tokens) const;

    /// Predict up to `limit` next tokens for the (partial) query in `lexer`, most likely first.
    /// Only the tokens that begin with `required_prefix` are considered - without regard to the
    /// case if it has no upper case letters, the way the completion matches the word being typed.
    std::vector<Prediction> predictNextWords(DB::Lexer & lexer, std::string_view required_prefix, size_t limit) const;

    /// Feed a completed query into the model so subsequent predictions reflect it.
    void addQuery(DB::Lexer & lexer);
};
