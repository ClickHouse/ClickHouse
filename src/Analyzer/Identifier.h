#pragma once

#include <vector>
#include <string>

#include <fmt/format.h>

#include <Common/StringUtils.h>

namespace DB
{

/** Identifier consists from identifier parts.
  * Each identifier part is arbitrary long sequence of digits, underscores, lowercase and uppercase letters.
  * Example: a, a.b, a.b.c.
  */
class Identifier
{
public:
    Identifier() = default;

    /// Create Identifier from parts
    explicit Identifier(const std::vector<std::string> & parts_);
    explicit Identifier(std::vector<std::string> && parts_);

    /// Create Identifier from full name, full name is split with '.' as separator.
    explicit Identifier(const std::string & full_name_);
    explicit Identifier(std::string && full_name_);

    [[nodiscard]] const std::string & getFullName() const
    {
        return full_name;
    }

    [[nodiscard]] const std::vector<std::string> & getParts() const
    {
        return parts;
    }

    [[nodiscard]] size_t getPartsSize() const
    {
        return parts.size();
    }

    [[nodiscard]] bool empty() const
    {
        return parts.empty();
    }

    [[nodiscard]] bool isEmpty() const
    {
        return parts.empty();
    }

    [[nodiscard]] bool isShort() const
    {
        return parts.size() == 1;
    }

    [[nodiscard]] bool isCompound() const
    {
        return parts.size() > 1;
    }

    [[nodiscard]] const std::string & at(size_t index) const
    {
        if (index >= parts.size())
            throw std::out_of_range("identifier access part is out of range");

        return parts[index];
    }

    const std::string & operator[](size_t index) const
    {
        return parts[index];
    }

    [[nodiscard]] const std::string & front() const
    {
        return parts.front();
    }

    [[nodiscard]] const std::string & back() const
    {
        return parts.back();
    }

    /// Returns true, if identifier starts with part, false otherwise
    bool startsWith(const std::string_view & part)
    {
        return !parts.empty() && parts[0] == part;
    }

    /// Returns true, if identifier ends with part, false otherwise
    bool endsWith(const std::string_view & part)
    {
        return !parts.empty() && parts.back() == part;
    }

    using const_iterator = std::vector<std::string>::const_iterator;

    [[nodiscard]] const_iterator begin() const
    {
        return parts.begin();
    }

    [[nodiscard]] const_iterator end() const
    {
        return parts.end();
    }

    void popFirst(size_t parts_to_remove_size);

    void popFirst()
    {
        popFirst(1);
    }

    void pop_front() /// NOLINT
    {
        popFirst();
    }

    void popLast(size_t parts_to_remove_size);

    void popLast()
    {
        popLast(1);
    }

    void pop_back() /// NOLINT
    {
        popLast();
    }

    void push_back(std::string && part) /// NOLINT
    {
        emplace_back(std::move(part));
    }

    void push_back(const std::string & part) /// NOLINT
    {
        emplace_back(part);
    }

    template <typename ...Args>
    void emplace_back(Args&&... args) /// NOLINT
    {
        parts.emplace_back(std::forward<Args>(args)...);
        bool was_not_empty = parts.size() != 1;
        if (was_not_empty)
            full_name += '.';
        full_name += parts.back();
    }
private:
    std::vector<std::string> parts;
    std::string full_name;
};

inline bool operator==(const Identifier & lhs, const Identifier & rhs)
{
    return lhs.getFullName() == rhs.getFullName();
}

inline bool operator!=(const Identifier & lhs, const Identifier & rhs)
{
    return !(lhs == rhs);
}

/// Copy of `identifier` with every part ASCII-lower-cased.
/// Built from a lowered vector of parts so a quoted part containing a dot is not re-split.
inline Identifier lowerCaseIdentifierParts(const Identifier & identifier)
{
    std::vector<std::string> lowered_parts;
    lowered_parts.reserve(identifier.getPartsSize());
    for (const auto & part : identifier.getParts())
        lowered_parts.push_back(toLowerCopyASCII(part));
    return Identifier(std::move(lowered_parts));
}

inline std::ostream & operator<<(std::ostream & stream, const Identifier & identifier)
{
    stream << identifier.getFullName();
    return stream;
}

using Identifiers = std::vector<Identifier>;

/// View for Identifier
class IdentifierView
{
public:
    IdentifierView() = default;

    IdentifierView(const Identifier & identifier) /// NOLINT
        : full_name_view(identifier.getFullName())
        , parts_start_it(identifier.begin())
        , parts_end_it(identifier.end())
    {}

    [[nodiscard]] std::string_view getFullName() const
    {
        return full_name_view;
    }

    [[nodiscard]] size_t getPartsSize() const
    {
        return parts_end_it - parts_start_it;
    }

    [[nodiscard]] size_t getLength() const
    {
        return full_name_view.length();
    }

    [[nodiscard]] bool empty() const
    {
        return parts_start_it == parts_end_it;
    }

    [[nodiscard]] bool isEmpty() const
    {
        return parts_start_it == parts_end_it;
    }

    [[nodiscard]] bool isShort() const
    {
        return getPartsSize() == 1;
    }

    [[nodiscard]] bool isCompound() const
    {
        return getPartsSize() > 1;
    }

    [[nodiscard]] std::string_view at(size_t index) const
    {
        if (index >= getPartsSize())
            throw std::out_of_range("identifier access part is out of range");

        return *(parts_start_it + index);
    }

    std::string_view operator[](size_t index) const
    {
        return *(parts_start_it + index);
    }

    [[nodiscard]] std::string_view front() const
    {
        return *parts_start_it;
    }

    [[nodiscard]] std::string_view back() const
    {
        return *(parts_end_it - 1);
    }

    [[nodiscard]] bool startsWith(std::string_view part) const
    {
        return !isEmpty() && *parts_start_it == part;
    }

    [[nodiscard]] bool endsWith(std::string_view part) const
    {
        return !isEmpty() && *(parts_end_it - 1) == part;
    }

    void popFirst(size_t parts_to_remove_size);

    void popFirst()
    {
        popFirst(1);
    }

    void popLast(size_t parts_to_remove_size);

    void popLast()
    {
        popLast(1);
    }

    using const_iterator = Identifier::const_iterator;

    [[nodiscard]] const_iterator begin() const
    {
        return parts_start_it;
    }

    [[nodiscard]] const_iterator end() const
    {
        return parts_end_it;
    }
private:
    std::string_view full_name_view;
    const_iterator parts_start_it;
    const_iterator parts_end_it;
};

inline bool operator==(const IdentifierView & lhs, const IdentifierView & rhs)
{
    return lhs.getFullName() == rhs.getFullName();
}

inline bool operator!=(const IdentifierView & lhs, const IdentifierView & rhs)
{
    return !(lhs == rhs);
}

inline std::ostream & operator<<(std::ostream & stream, const IdentifierView & identifier_view)
{
    stream << identifier_view.getFullName();
    return stream;
}

}

template <>
struct std::hash<DB::Identifier>
{
    size_t operator()(const DB::Identifier & identifier) const
    {
        std::hash<std::string> hash;
        return hash(identifier.getFullName());
    }
};

template <>
struct std::hash<DB::IdentifierView>
{
    size_t operator()(const DB::IdentifierView & identifier) const
    {
        std::hash<std::string_view> hash;
        return hash(identifier.getFullName());
    }
};

/// See https://fmt.dev/latest/api.html#formatting-user-defined-types

template <>
struct fmt::formatter<DB::Identifier>
{
    constexpr static auto parse(format_parse_context & ctx)
    {
        const auto * it = ctx.begin();
        const auto * end = ctx.end();

        /// Only support {}.
        if (it != end && *it != '}')
            throw fmt::format_error("invalid format");

        return it;
    }

    template <typename FormatContext>
    auto format(const DB::Identifier & identifier, FormatContext & ctx) const
    {
        return fmt::format_to(ctx.out(), "{}", identifier.getFullName());
    }
};

template <>
struct fmt::formatter<DB::IdentifierView>
{
    constexpr static auto parse(format_parse_context & ctx)
    {
        const auto * it = ctx.begin();
        const auto * end = ctx.end();

        /// Only support {}.
        if (it != end && *it != '}')
            throw fmt::format_error("invalid format");

        return it;
    }

    template <typename FormatContext>
    auto format(const DB::IdentifierView & identifier_view, FormatContext & ctx) const
    {
        return fmt::format_to(ctx.out(), "{}", identifier_view.getFullName());
    }
};
