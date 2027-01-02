#pragma once

#include <Access/Common/AccessType.h>
#include <base/unaligned.h>
#include <bitset>
#include <cstring>
#include <vector>
#include <unordered_map>


namespace DB
{
using Strings = std::vector<String>;

/// Represents a combination of access types which can be granted globally, on databases, tables, columns, etc.
/// For example "SELECT, CREATE USER" is an access type.
class AccessFlags
{
public:
    AccessFlags(AccessType type); /// NOLINT

    /// The same as AccessFlags(AccessType::NONE).
    AccessFlags() = default;

    /// Constructs from a string like "SELECT".
    AccessFlags(std::string_view keyword); /// NOLINT

    /// The same, but for callers that are only asking whether the keyword names an access type -
    /// the parser checking which alternative it is looking at, for instance. Returns false rather
    /// than throwing when it does not.
    static bool tryFromKeyword(std::string_view keyword, AccessFlags & result);

    /// Constructs from a list of strings like "SELECT, UPDATE, INSERT".
    AccessFlags(const std::vector<std::string_view> & keywords); /// NOLINT
    AccessFlags(const Strings & keywords); /// NOLINT

    AccessFlags(const AccessFlags & src) = default;
    AccessFlags(AccessFlags && src) = default;
    AccessFlags & operator =(const AccessFlags & src) = default;
    AccessFlags & operator =(AccessFlags && src) = default;

    /// Returns the access type which contains two specified access types.
    AccessFlags & operator |=(const AccessFlags & other) { flags |= other.flags; return *this; }
    friend AccessFlags operator |(const AccessFlags & left, const AccessFlags & right) { return AccessFlags(left) |= right; }

    /// Returns the access type which contains the common part of two access types.
    AccessFlags & operator &=(const AccessFlags & other) { flags &= other.flags; return *this; }
    friend AccessFlags operator &(const AccessFlags & left, const AccessFlags & right) { return AccessFlags(left) &= right; }

    /// Returns the access type which contains only the part of the first access type which is not the part of the second access type.
    /// (lhs - rhs) is the same as (lhs & ~rhs).
    AccessFlags & operator -=(const AccessFlags & other) { flags &= ~other.flags; return *this; }
    friend AccessFlags operator -(const AccessFlags & left, const AccessFlags & right) { return AccessFlags(left) -= right; }

    AccessFlags operator ~() const { AccessFlags res; res.flags = ~flags; return res; }

    [[nodiscard]] bool isEmpty() const { return flags.none(); }
    [[nodiscard]] bool isAll() const { return flags.all(); }
    explicit operator bool() const { return !isEmpty(); }
    [[nodiscard]] bool contains(const AccessFlags & other) const { return (flags & other.flags) == other.flags; }
    [[nodiscard]] bool isGlobalWithParameter() const;
    bool validateParameter(String & parameter, std::function<void(const char *)> add_to_expected) const;
    enum ParameterType
    {
        NONE,
        SOURCE,
        TABLE_ENGINE,
        NAMED_COLLECTION,
        USER_NAME,
        DEFINER,
    };
    [[nodiscard]] ParameterType getParameterType() const;
    [[nodiscard]] std::unordered_map<ParameterType, AccessFlags> splitIntoParameterTypes() const;

    friend bool operator ==(const AccessFlags & left, const AccessFlags & right) { return left.flags == right.flags; }
    friend bool operator !=(const AccessFlags & left, const AccessFlags & right) { return !(left == right); }
    friend bool operator <(const AccessFlags & left, const AccessFlags & right) noexcept
    {
        if constexpr (std::endian::native == std::endian::big)
        {
            static_assert(sizeof(Flags) % sizeof(uint64_t) == 0);
            constexpr size_t chunks = sizeof(Flags) / sizeof(uint64_t);

            const auto * left_bytes = reinterpret_cast<const char *>(&left.flags);
            const auto * right_bytes = reinterpret_cast<const char *>(&right.flags);

            for (size_t i = 0; i < chunks; ++i)
            {
                const uint64_t left_word = unalignedLoadLittleEndian<uint64_t>(left_bytes + i * sizeof(uint64_t));
                const uint64_t right_word = unalignedLoadLittleEndian<uint64_t>(right_bytes + i * sizeof(uint64_t));
                if (left_word != right_word)
                    return left_word < right_word;
            }
            return false;
        }
        else
            return std::memcmp(&left.flags, &right.flags, sizeof(Flags)) < 0;
    }
    friend bool operator >(const AccessFlags & left, const AccessFlags & right) { return right < left; }
    friend bool operator <=(const AccessFlags & left, const AccessFlags & right) { return !(right < left); }
    friend bool operator >=(const AccessFlags & left, const AccessFlags & right) { return !(left < right); }

    void clear() { flags.reset(); }

    /// Returns a comma-separated list of keywords, like "SELECT, CREATE USER, UPDATE".
    [[nodiscard]] String toString() const;

    /// Returns a list of access types.
    [[nodiscard]] std::vector<AccessType> toAccessTypes() const;

    /// Returns a list of keywords.
    [[nodiscard]] std::vector<std::string_view> toKeywords() const;

    /// Returns all the flags.
    /// These are the same as (allGlobalFlags() | allDatabaseFlags() | allTableFlags() | allColumnsFlags() | allDictionaryFlags()).
    static AccessFlags allFlags();

    /// Returns all the global flags.
    static AccessFlags allGlobalFlags();

    static AccessFlags allGlobalWithParameterFlags();

    /// Returns all the flags related to a database.
    static AccessFlags allDatabaseFlags();

    /// Returns all the flags related to a table.
    static AccessFlags allTableFlags();

    /// Returns all the flags related to a column.
    static AccessFlags allColumnFlags();

    /// Returns all the flags related to a dictionary.
    static AccessFlags allDictionaryFlags();

    /// Returns all the flags related to a named collection.
    static AccessFlags allNamedCollectionFlags();

    /// Returns all the flags related to a user.
    static AccessFlags allUserNameFlags();

    /// Returns all the flags related to a definer.
    static AccessFlags allDefinerFlags();

    /// Returns all the flags related to a table engine.
    static AccessFlags allTableEngineFlags();

    /// Returns all the flags related to a source.
    static AccessFlags allSourceFlags();

    /// Returns the flags of the deprecated source access types (`FILE`, ..., `SOURCES`) granted on `*.*`.
    static AccessFlags allDeprecatedSourceFlags();

    /// Returns all the flags which could be granted on the global level.
    /// The same as allFlags().
    static AccessFlags allFlagsGrantableOnGlobalLevel();

    /// Returns all the flags which could be granted on the global with parameter level.
    static AccessFlags allFlagsGrantableOnGlobalWithParameterLevel();

    /// Returns all the flags which could be granted on the database level.
    /// Returns allDatabaseFlags() | allTableFlags() | allDictionaryFlags() | allColumnFlags().
    static AccessFlags allFlagsGrantableOnDatabaseLevel();

    /// Returns all the flags which could be granted on the table level.
    /// Returns allTableFlags() | allDictionaryFlags() | allColumnFlags().
    static AccessFlags allFlagsGrantableOnTableLevel();

    /// Returns all the flags which could be granted on the global level.
    /// The same as allColumnFlags().
    static AccessFlags allFlagsGrantableOnColumnLevel();

    /// Every access type that is not a group takes one bit. Raise it when the access types do not fit:
    /// otherwise the server cannot start (`std::bitset::set` throws `std::out_of_range` at static initialization).
    static constexpr size_t SIZE = 512;
private:
    using Flags = std::bitset<SIZE>;
    Flags flags;

    AccessFlags(const Flags & flags_) : flags(flags_) {} /// NOLINT
};

AccessFlags operator |(AccessType left, AccessType right);
AccessFlags operator &(AccessType left, AccessType right);
AccessFlags operator -(AccessType left, AccessType right);
AccessFlags operator ~(AccessType x);

}
