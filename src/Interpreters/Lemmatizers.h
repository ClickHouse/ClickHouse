#pragma once

#include "config.h"

#if USE_NLP

#include <base/types.h>
#include <Poco/Util/Application.h> // IWYU pragma: keep

#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>


namespace Poco::Util
{
    class AbstractConfiguration;
}

namespace DB
{

/// Lemmatizer working with the binary models of LemmaGen (https://github.com/vpodpecan/lemmagen3).
/// A model is a "ripple-down rules" tree over word suffixes: walking it from the last character of a word
/// leads to a rule "replace the suffix of length N with string S".
class Lemmatizer
{
public:
    /// The contents of a model file.
    explicit Lemmatizer(String model_);

    /// The lemma is `stem` followed by `suffix`. `stem` is a prefix of `word`, `suffix` points into the model.
    struct Lemma
    {
        std::string_view stem;
        std::string_view suffix;
    };

    [[nodiscard]] Lemma lemmatize(std::string_view word) const;

private:
    /// The tree without the leading 4-byte length.
    String model;

    [[nodiscard]] UInt8 readByte(size_t pos) const;
    [[nodiscard]] size_t readAddress(size_t pos) const;
};


/// Lemmatizers by language. The `en` model is built in, the others are configured in `<lemmatizers>`,
/// which also overrides the built-in model.
class Lemmatizers
{
public:
    using LemmPtr = std::shared_ptr<const Lemmatizer>;

    explicit Lemmatizers(const Poco::Util::AbstractConfiguration & config);

    LemmPtr getLemmatizer(const String & name);

private:
    std::mutex mutex;
    std::unordered_map<String, LemmPtr> lemmatizers;
    std::unordered_map<String, String> paths;
};

}

#endif
