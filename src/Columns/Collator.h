#pragma once

#include <array>
#include <optional>
#include <string>

#include <boost/noncopyable.hpp>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

struct UCollator;
struct CollationRanks;

/// Represents available locales for collations.
class AvailableCollationLocales : private boost::noncopyable
{
public:

    struct LocaleAndLanguage
    {
        std::string locale_name; /// ISO locale code
        std::optional<std::string> language; /// full language name in English
    };

    using AvailableLocalesMap = DB::UnorderedMapWithMemoryTracking<std::string, LocaleAndLanguage>;
    using LocalesVector = DB::VectorWithMemoryTracking<LocaleAndLanguage>;

    static const AvailableCollationLocales & instance();

    /// Get all collations with names in sorted order
    [[nodiscard]] LocalesVector getAvailableCollations() const;

    /// Check that collation is supported
    [[nodiscard]] bool isCollationSupported(const std::string & locale_name) const;

private:
    AvailableCollationLocales();

    AvailableLocalesMap locales_map;
};

class Collator : private boost::noncopyable
{
public:
    explicit Collator(const std::string & locale_);
    ~Collator();

    int compare(const char * str1, size_t length1, const char * str2, size_t length2) const;

    /// Unconditional primary ranks by byte. Zero means the byte cannot decide a comparison here.
    [[nodiscard]] const std::array<unsigned char, 256> & getPrimaryRanks() const;

    [[nodiscard]] const std::string & getLocale() const;

    bool operator==(const Collator & other) const { return this->getLocale() == other.getLocale(); }

private:
    std::string locale;
    UCollator * collator;
    /// Shared by the collators of the same locale, see `compare`.
    const CollationRanks * ranks = nullptr;
};
