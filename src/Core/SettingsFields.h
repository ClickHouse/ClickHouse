#pragma once

#include <Core/Field.h>
#include <Core/MultiEnum.h>
#include <base/types.h>
#include <Common/SecretString.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Poco/Timespan.h>
#include <Poco/URI.h>

#include <cstddef>
#include <string_view>

namespace DB
{
class ReadBuffer;
class WriteBuffer;


/** Type-erased operation table for setting fields.
  * One static instance per concrete SettingField type (not per setting).
  * Used by the Accessor in BaseSettings.h for runtime dispatch without virtual methods.
  */
struct SettingFieldOps
{
    void (*assign_from_field)(void * setting, const Field & value);
    Field (*to_field)(const void * setting);
    String (*to_string)(const void * setting);
    void (*parse_from_string)(void * setting, const String & str);
    /// Binary serialization is only implemented by the types used in settings which are serialized
    /// with `BaseSettings::writeChangedBinary` (object storage settings); null for the other types.
    void (*write_binary)(const void * setting, WriteBuffer & out);
    void (*read_binary)(void * setting, ReadBuffer & in);
    /// Typed copy, used to reset a setting to its declared default by copying from a canonical
    /// default-constructed Data instance. A typed `operator=` preserves all members of the source
    /// (e.g. `SettingFieldMaxThreads::is_auto`, see issue #103120) that would be lost through a
    /// `Field` round-trip when `operator Field` is non-invertible.
    void (*typed_copy)(void * dst, const void * src);
    /// Type-level utilities (operate on temporaries, no Data instance needed)
    Field (*cast_value)(const Field & value);
    String (*value_to_string)(const Field & value);
    Field (*string_to_value)(const String & str);
    /// Byte offset of the `changed` flag within the setting.
    size_t changed_offset;
};

/// Named template functions for type-erased dispatch.
/// Using named functions instead of lambdas avoids creating unique closure types per instantiation,
/// which reduces compilation overhead.
template <typename T> void settingFieldAssignFromField(void * p, const Field & f) { *static_cast<T *>(p) = f; }
template <typename T> Field settingFieldToField(const void * p) { return static_cast<Field>(*static_cast<const T *>(p)); }
template <typename T> String settingFieldToString(const void * p) { return static_cast<const T *>(p)->toString(); }
template <typename T> void settingFieldParseFromString(void * p, const String & s) { static_cast<T *>(p)->parseFromString(s); }
template <typename T> void settingFieldWriteBinary(const void * p, WriteBuffer & out) { static_cast<const T *>(p)->writeBinary(out); }
template <typename T> void settingFieldReadBinary(void * p, ReadBuffer & in) { static_cast<T *>(p)->readBinary(in); }
template <typename T> void settingFieldTypedCopy(void * dst, const void * src) { *static_cast<T *>(dst) = *static_cast<const T *>(src); }
template <typename T> Field settingFieldCastValue(const Field & f) { T temp; temp = f; return static_cast<Field>(temp); }
template <typename T> String settingFieldValueToString(const Field & f) { T temp; temp = f; return temp.toString(); }
template <typename T> Field settingFieldStringToValue(const String & s) { T temp; temp.parseFromString(s); return static_cast<Field>(temp); }

template <typename T>
concept SettingFieldWithBinarySerialization = requires(const T & c, T & m, WriteBuffer & out, ReadBuffer & in)
{
    c.writeBinary(out);
    m.readBinary(in);
};

template <typename T>
constexpr auto settingFieldWriteBinaryOp()
{
    if constexpr (SettingFieldWithBinarySerialization<T>)
        return &settingFieldWriteBinary<T>;
    else
        return static_cast<void (*)(const void *, WriteBuffer &)>(nullptr);
}

template <typename T>
constexpr auto settingFieldReadBinaryOp()
{
    if constexpr (SettingFieldWithBinarySerialization<T>)
        return &settingFieldReadBinary<T>;
    else
        return static_cast<void (*)(void *, ReadBuffer &)>(nullptr);
}

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Winvalid-offsetof"
template <typename T>
constexpr size_t settingFieldChangedOffset()
{
    return offsetof(T, changed);
}
#pragma clang diagnostic pop

/// Generate a SettingFieldOps instance for a concrete SettingField type.
/// Instantiated once per type (not per setting) — the static local is shared.
template <typename T>
const SettingFieldOps & settingFieldOps()
{
    static const SettingFieldOps ops =
    {
        &settingFieldAssignFromField<T>, &settingFieldToField<T>,
        &settingFieldToString<T>, &settingFieldParseFromString<T>, settingFieldWriteBinaryOp<T>(), settingFieldReadBinaryOp<T>(),
        &settingFieldTypedCopy<T>,
        &settingFieldCastValue<T>, &settingFieldValueToString<T>, &settingFieldStringToValue<T>,
        settingFieldChangedOffset<T>(),
    };
    return ops;
}

/** One setting for any type.
  * Stores a value within itself, as well as a flag - whether the value was changed.
  * This is done so that you can send to the remote servers only changed settings (or explicitly specified in the config) values.
  * That is, if the configuration was not specified in the config and was not dynamically changed, it is not sent to the remote server,
  *  and the remote server will use its default value.
  *
  * Empty base class — concrete types provide their own methods with matching signatures.
  * Type-erased dispatch is done through SettingFieldOps function pointers, not virtual methods.
  */
template <typename T>
struct SettingFieldNumber
{
    using Type = T;
    using ValueType = T;

    Type value;
    bool changed = false;

    explicit SettingFieldNumber(Type x = 0);
    explicit SettingFieldNumber(const Field & f);
    SettingFieldNumber(const SettingFieldNumber &) = default;
    SettingFieldNumber & operator=(const SettingFieldNumber &) = default;

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    SettingFieldNumber & operator=(Type x);
    SettingFieldNumber & operator=(const Field & f);

    operator Type() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    [[nodiscard]] String toString() const;
    void parseFromString(const String & str);

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

using SettingFieldUInt64 = SettingFieldNumber<UInt64>;
using SettingFieldInt64 = SettingFieldNumber<Int64>;
using SettingFieldUInt32 = SettingFieldNumber<UInt32>;
using SettingFieldInt32 = SettingFieldNumber<Int32>;
using SettingFieldFloat = SettingFieldNumber<float>;
using SettingFieldDouble = SettingFieldNumber<double>;
using SettingFieldBool = SettingFieldNumber<bool>;

/** Wraps any SettingField to support special value 'auto' that can be checked with `is_auto` flag.
  */
template <typename Base>
struct SettingAutoWrapper final
{
    constexpr static auto keyword = "auto";
    static bool isAuto(const Field & f) { return f.getType() == Field::Types::String && f.safeGet<String>() == keyword; }
    static bool isAuto(const String & str) { return str == keyword; }

    using Type = Base::Type;

    Base base;
    bool is_auto = false;
    bool changed = false;

    explicit SettingAutoWrapper() : is_auto(true) {}
    explicit SettingAutoWrapper(Type val) : is_auto(false) { base = Base(val); }
    SettingAutoWrapper(const SettingAutoWrapper &) = default;
    SettingAutoWrapper & operator=(const SettingAutoWrapper &) = default;

    explicit SettingAutoWrapper(const Field & f)
        : is_auto(isAuto(f))
    {
        if (!is_auto)
            base = Base(f);
    }

    SettingAutoWrapper & operator=(const Field & f)
    {
        changed = true;
        if (is_auto = isAuto(f); !is_auto)
            base = f;
        return *this;
    }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    explicit operator Field() const { return is_auto ? Field(keyword) : Field(base); }

    [[nodiscard]] String toString() const { return is_auto ? keyword : base.toString(); }

    void parseFromString(const String & str)
    {
        changed = true;
        if (is_auto = isAuto(str); !is_auto)
            base.parseFromString(str);
    }

    void writeBinary(WriteBuffer & out) const
    {
        if (is_auto)
            Base().writeBinary(out); /// serialize default value
        else
            base.writeBinary(out);
    }

    /// Settings are serialized only if changed, and a changed setting holds an explicit value instead of `auto`.
    void readBinary(ReadBuffer & in) { changed = true; is_auto = false; base.readBinary(in); }

    [[nodiscard]] Type valueOr(Type default_value) const { return is_auto ? default_value : base.value; }
    [[nodiscard]] std::optional<Type> valueOrNullopt() const { return is_auto ? std::optional<Type>(std::nullopt) : base.value; }
};

using SettingFieldBoolAuto = SettingAutoWrapper<SettingFieldBool>;
using SettingFieldUInt64Auto = SettingAutoWrapper<SettingFieldUInt64>;
using SettingFieldInt64Auto = SettingAutoWrapper<SettingFieldInt64>;
using SettingFieldFloatAuto = SettingAutoWrapper<SettingFieldFloat>;
using SettingFieldUInt32Auto = SettingAutoWrapper<SettingFieldUInt32>;
using SettingFieldInt32Auto = SettingAutoWrapper<SettingFieldInt32>;
using SettingFieldDoubleAuto = SettingAutoWrapper<SettingFieldDouble>;

/// A Bool setting with a third, named value: accepts everything a Bool accepts plus `Keyword::value`.
/// Mirrors `SettingAutoWrapper`: `base` holds the Bool, `is_keyword` tells that the third value is set.
/// The members are defined in SettingsFields.cpp, which instantiates the struct for every keyword.
template <typename Keyword>
struct SettingFieldTriBool
{
    constexpr static std::string_view keyword = Keyword::value;

    SettingFieldBool base;
    bool is_keyword = false;
    bool changed = false;

    explicit SettingFieldTriBool(bool x = false) : base(x) {}
    explicit SettingFieldTriBool(const Field & f);
    SettingFieldTriBool(const SettingFieldTriBool &) = default;
    SettingFieldTriBool & operator=(const SettingFieldTriBool &) = default;
    SettingFieldTriBool & operator=(const Field & f);

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    explicit operator Field() const;
    [[nodiscard]] String toString() const;
    void parseFromString(const String & str);
};

struct SettingFieldKeywordForce
{
    constexpr static std::string_view value = "force";
};

using SettingFieldBoolForce = SettingFieldTriBool<SettingFieldKeywordForce>;

/* Similar to SettingFieldUInt64Auto with small differences to behave like regular UInt64, supported to compatibility.
 * When setting to 'auto' it becomes equal to  the number of processor cores without taking into account SMT.
 * A value of 0 is also treated as 'auto', so 'auto' is parsed and serialized in the same way as 0.
 */
struct SettingFieldMaxThreads final
{
    bool is_auto;
    UInt64 value;
    bool changed = false;

    using ValueType = UInt64;

    explicit SettingFieldMaxThreads(UInt64 x = 0) : is_auto(!x), value(is_auto ? getAuto() : x)  {}
    explicit SettingFieldMaxThreads(const Field & f);
    SettingFieldMaxThreads(const SettingFieldMaxThreads &) = default;
    SettingFieldMaxThreads & operator=(const SettingFieldMaxThreads &) = default;

    SettingFieldMaxThreads & operator=(UInt64 x) { is_auto = !x; value = is_auto ? getAuto() : x; changed = true; return *this; }
    SettingFieldMaxThreads & operator=(const Field & f);

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator UInt64() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    /// Writes "auto(<number>)" instead of simple "<number>" if `is_auto == true`.
    [[nodiscard]] String toString() const;
    void parseFromString(const String & str);

private:
    static UInt64 getAuto();
};


enum class SettingFieldTimespanUnit : uint8_t
{
    Millisecond,
    Second
};

template <SettingFieldTimespanUnit unit_>
struct SettingFieldTimespan final
{
    using Unit = SettingFieldTimespanUnit;
    static constexpr Unit unit = unit_;
    static constexpr UInt64 microseconds_per_unit = (unit == SettingFieldTimespanUnit::Millisecond) ? 1000 : 1000000;
    Int64 microseconds = 0;
    bool changed = false;

    static Int64 microsecondsFromUnits(UInt64 units);

    explicit SettingFieldTimespan() = default;
    explicit SettingFieldTimespan(const Poco::Timespan & x) : microseconds(x.totalMicroseconds()) {}
    SettingFieldTimespan(const SettingFieldTimespan &) = default;
    SettingFieldTimespan & operator=(const SettingFieldTimespan &) = default;

    explicit SettingFieldTimespan(UInt64 x) : microseconds(microsecondsFromUnits(x)) {}
    explicit SettingFieldTimespan(const Field & f);

    SettingFieldTimespan & operator =(const Poco::Timespan & x) { microseconds = x.totalMicroseconds(); changed = true; return *this; }

    SettingFieldTimespan & operator =(UInt64 x) { microseconds = microsecondsFromUnits(x); changed = true; return *this; }
    SettingFieldTimespan & operator =(const Field & f);

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator Poco::Timespan() const { return Poco::Timespan(microseconds); } /// NOLINT

    explicit operator UInt64() const { return microseconds / static_cast<Int64>(microseconds_per_unit); }
    explicit operator Field() const;

    [[nodiscard]] Int64 totalMicroseconds() const { return microseconds; }
    [[nodiscard]] Int64 totalMilliseconds() const { return microseconds / 1000; }
    [[nodiscard]] Int64 totalSeconds() const { return microseconds / 1000000; }

    [[nodiscard]] String toString() const;
    void parseFromString(const String & str);

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

using SettingFieldSeconds = SettingFieldTimespan<SettingFieldTimespanUnit::Second>;
using SettingFieldMilliseconds = SettingFieldTimespan<SettingFieldTimespanUnit::Millisecond>;


struct SettingFieldString final
{
    String value;
    bool changed = false;
    using ValueType = String;

    explicit SettingFieldString(std::string_view str = {}) : value(str) {}
    explicit SettingFieldString(const String & str) : SettingFieldString(std::string_view{str}) {}
    explicit SettingFieldString(String && str) : value(std::move(str)) {}
    explicit SettingFieldString(const char * str) : SettingFieldString(std::string_view{str}) {}
    explicit SettingFieldString(const Field & f) : SettingFieldString(f.safeGet<String>()) {}
    SettingFieldString(const SettingFieldString &) = default;
    SettingFieldString & operator=(const SettingFieldString &) = default;

    SettingFieldString & operator =(std::string_view str) { value = str; changed = true; return *this; }
    SettingFieldString & operator =(const String & str) { *this = std::string_view{str}; return *this; }
    SettingFieldString & operator =(String && str) { value = std::move(str); changed = true; return *this; }
    SettingFieldString & operator =(const char * str) { *this = std::string_view{str}; return *this; }
    SettingFieldString & operator =(const Field & f) { *this = f.safeGet<String>(); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const String &() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    [[nodiscard]] String toString() const { return value; }
    void parseFromString(const String & str) { *this = str; }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

struct SettingFieldSecretString final
{
    SecretString value;
    bool changed = false;
    using ValueType = SecretString;

    explicit SettingFieldSecretString(std::string_view str = {}) : value(str) {}
    explicit SettingFieldSecretString(const String & str) : SettingFieldSecretString(std::string_view{str}) {}
    explicit SettingFieldSecretString(const char * str) : SettingFieldSecretString(std::string_view{str}) {}
    explicit SettingFieldSecretString(const Field & f) : SettingFieldSecretString(f.safeGet<String>()) {}
    SettingFieldSecretString(const SettingFieldSecretString &) = default;
    SettingFieldSecretString & operator=(const SettingFieldSecretString &) = default;

    SettingFieldSecretString & operator =(const SecretString & str) { value = str; changed = true; return *this; }
    SettingFieldSecretString & operator =(std::string_view str) { value = str; changed = true; return *this; }
    SettingFieldSecretString & operator =(const String & str) { *this = std::string_view{str}; return *this; }
    SettingFieldSecretString & operator =(const char * str) { *this = std::string_view{str}; return *this; }
    SettingFieldSecretString & operator =(const Field & f) { *this = f.safeGet<String>(); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const SecretString &() const { return value; } /// NOLINT
    explicit operator Field() const { return String(value); }

    [[nodiscard]] String toString() const { return String(value); }
    void parseFromString(const String & str) { *this = str; }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

/// A `Map(String, String)` setting. `Syntax` decides which forms of the value are accepted.
template <typename Syntax>
struct SettingFieldMapWithSyntax final
{
public:
    Map value;
    bool changed = false;

    explicit SettingFieldMapWithSyntax(const Map & map = {}) : value(map) {}
    explicit SettingFieldMapWithSyntax(Map && map) : value(std::move(map)) {}
    explicit SettingFieldMapWithSyntax(const Field & f);
    SettingFieldMapWithSyntax(const SettingFieldMapWithSyntax &) = default;
    SettingFieldMapWithSyntax & operator=(const SettingFieldMapWithSyntax &) = default;

    SettingFieldMapWithSyntax & operator =(const Map & map) { value = map; changed = true; return *this; }
    SettingFieldMapWithSyntax & operator =(Map && map) { value = std::move(map); changed = true; return *this; }
    SettingFieldMapWithSyntax & operator =(const Field & f);

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const Map &() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    [[nodiscard]] String toString() const;
    void parseFromString(const String & str);
    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

namespace SettingFieldMapSyntax
{
    struct MapLiteral;
    struct MapLiteralOrKeysAsValues;
    struct MapLiteralOrKeyValueList;
}

/// The map literal only: `{'a':'x','b':'y'}`.
using SettingFieldMap = SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteral>;

/// The map literal: `{'a':'x','b':'y'}`,
/// or an array of keys which become the values too: `['a', 'b']` is read as `{'a':'a','b':'b'}`.
using SettingFieldMapOrKeysAsValues = SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteralOrKeysAsValues>;

/// The map literal: `{'a':'x','b':'y'}`,
/// or a list of keys and values without quotes: `a:x,b:y` is read as `{'a':'x','b':'y'}`.
/// A key or a value with a comma, a colon, a quote or a brace can be written only in the map literal.
using SettingFieldMapOrKeyValueList = SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteralOrKeyValueList>;

struct SettingFieldChar final
{
public:
    char value;
    bool changed = false;

    explicit SettingFieldChar(char c = '\0') : value(c) {}
    explicit SettingFieldChar(const Field & f);
    SettingFieldChar(const SettingFieldChar &) = default;
    SettingFieldChar & operator=(const SettingFieldChar &) = default;

    SettingFieldChar & operator =(char c) { value = c; changed = true; return *this; }
    SettingFieldChar & operator =(const Field & f);

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator char() const { return value; } /// NOLINT
    explicit operator Field() const { return toString(); }

    [[nodiscard]] String toString() const { return String(&value, 1); }
    void parseFromString(const String & str);

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};


struct SettingFieldURI final
{
    Poco::URI value;
    bool changed = false;

    explicit SettingFieldURI(const Poco::URI & uri = {}) : value(uri) {}
    explicit SettingFieldURI(const String & str) : SettingFieldURI(parseURI(str)) {}
    explicit SettingFieldURI(const char * str) : SettingFieldURI(parseURI(str)) {}
    explicit SettingFieldURI(const Field & f) : SettingFieldURI(f.safeGet<String>()) {}
    SettingFieldURI(const SettingFieldURI &) = default;
    SettingFieldURI & operator=(const SettingFieldURI &) = default;

    SettingFieldURI & operator =(const Poco::URI & x) { value = x; changed = true; return *this; }
    SettingFieldURI & operator =(const String & str) { *this = parseURI(str); return *this; }
    SettingFieldURI & operator =(const char * str) { *this = parseURI(str); return *this; }
    SettingFieldURI & operator =(const Field & f) { *this = f.safeGet<String>(); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const Poco::URI &() const { return value; } /// NOLINT
    explicit operator String() const { return toString(); }
    explicit operator Field() const { return toString(); }

    [[nodiscard]] String toString() const { return value.toString(); }
    void parseFromString(const String & str) { *this = str; }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);

    /// `Poco::URI` reports a malformed string with a `Poco::SyntaxException`, which is not a `DB::Exception`, so
    /// the name of the setting could not be added to it and the user would see a bare "Syntax error: ...".
    /// Convert it here so that a rejected URI is reported like any other rejected setting value.
    static Poco::URI parseURI(const String & str);
};


/** Template class to define enum-based settings.
  * Example of usage:
  *
  * mysettings.h:
  * enum Gender { Male, Female };
  * DECLARE_SETTING_ENUM(SettingFieldGender, Gender)
  *
  * mysettings.cpp:
  * IMPLEMENT_SETTING_ENUM(SettingFieldGender, ExceptionType,
  *                        {{"Male", Gender::Male}, {"Female", Gender::Female}})
  */
template <typename EnumT, typename Traits>
struct SettingFieldEnum final
{
    using EnumType = EnumT;
    using ValueType = EnumT;

    EnumType value;
    bool changed = false;

    explicit SettingFieldEnum(EnumType x = EnumType{}) : value(x) {}
    explicit SettingFieldEnum(const Field & f) : SettingFieldEnum(Traits::fromString(f.safeGet<String>())) {}
    SettingFieldEnum(const SettingFieldEnum &) = default;
    SettingFieldEnum & operator=(const SettingFieldEnum &) = default;

    SettingFieldEnum & operator =(EnumType x) { value = x; changed = true; return *this; }
    SettingFieldEnum & operator =(const Field & f) { *this = Traits::fromString(f.safeGet<String>()); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator EnumType() const { return value; } /// NOLINT
    explicit operator Field() const { return toString(); }

    [[nodiscard]] String toString() const { return Traits::toString(value); }
    void parseFromString(const String & str) { *this = Traits::fromString(str); }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);
};

struct SettingFieldEnumHelpers
{
    static void writeBinary(std::string_view str, WriteBuffer & out);
    static String readBinary(ReadBuffer & in);
};

template <typename EnumT, typename Traits>
void SettingFieldEnum<EnumT, Traits>::writeBinary(WriteBuffer & out) const
{
    SettingFieldEnumHelpers::writeBinary(toString(), out);
}

template <typename EnumT, typename Traits>
void SettingFieldEnum<EnumT, Traits>::readBinary(ReadBuffer & in)
{
    *this = Traits::fromString(SettingFieldEnumHelpers::readBinary(in));
}

// Mostly like SettingFieldEnum, but can have multiple enum values (or none) set at once.
template <typename Enum, typename Traits>
struct SettingFieldMultiEnum final
{
    using EnumType = Enum;
    using ValueType = std::vector<Enum>;

    ValueType value;
    bool changed = false;

    explicit SettingFieldMultiEnum(ValueType v = ValueType{}) : value{std::move(v)} {}
    explicit SettingFieldMultiEnum(EnumType e) : value{e} {}
    explicit SettingFieldMultiEnum(const Field & f) : value(parseValueFromString(f.safeGet<String>())) {}
    SettingFieldMultiEnum(const SettingFieldMultiEnum &) = default;
    SettingFieldMultiEnum & operator=(const SettingFieldMultiEnum &) = default;

    SettingFieldMultiEnum & operator= (ValueType x) { changed = true; value = std::move(x); return *this; }
    SettingFieldMultiEnum & operator= (const Field & x) { parseFromString(x.safeGet<String>()); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator ValueType() const { return value; } /// NOLINT
    explicit operator Field() const { return toString(); }
    operator MultiEnum<EnumType>() const /// NOLINT
    {
        MultiEnum<EnumType> res;
        for (const auto & v : value)
            res.set(v);
        return res;
    }

    [[nodiscard]] String toString() const
    {
        constexpr String separator = ",";
        String result;
        for (const auto & v : value)
        {
            result += Traits::toString(v);
            result += separator;
        }

        if (!result.empty())
            result.erase(result.size() - separator.size());

        return result;
    }
    void parseFromString(const String & str) { *this = parseValueFromString(str); }

private:
    static ValueType parseValueFromString(const std::string_view str)
    {
        constexpr String separators=", ";

        ValueType result;
        UnorderedSetWithMemoryTracking<EnumType> values_set;

        //to avoid allocating memory on substr()
        const std::string_view str_view{str};

        auto value_start = str_view.find_first_not_of(separators);
        while (value_start != std::string::npos)
        {
            auto value_end = str_view.find_first_of(separators, value_start + 1);
            if (value_end == std::string::npos)
                value_end = str_view.size();

            auto value = Traits::fromString(str_view.substr(value_start, value_end - value_start));
            /// Deduplicate values
            auto [_, inserted] = values_set.emplace(value);
            if (inserted)
                result.push_back(value);

            value_start = str_view.find_first_not_of(separators, value_end);
        }

        return result;
    }
};

/// Setting field for specifying user-defined timezone. It is basically a string, but it needs validation.
/// The value is the canonical name of the time zone, see `DateLUTImpl::normalizeTimeZoneName`: a name
/// from `system.time_zones` or `Fixed/UTC±HH:MM:SS`. An alias - an abbreviation like `PST` or an offset
/// like `+03:00` - is replaced by the name it stands for when it is assigned. The text of the setting
/// travels further than the session: to the client with every query, to the other servers of a
/// distributed query, into the commands of a mutation. This way a peer of a version that does not
/// know the aliases gets a name that it knows.
struct SettingFieldTimezone final
{
    String value;
    bool changed = false;

    explicit SettingFieldTimezone(std::string_view str = {}) : value(validatedTimezone(str)) {}
    explicit SettingFieldTimezone(const String & str) : value(validatedTimezone(str)) {}
    explicit SettingFieldTimezone(const char * str) : value(validatedTimezone(str)) {}
    explicit SettingFieldTimezone(const Field & f) : value(validatedTimezone(f.safeGet<String>())) {}
    SettingFieldTimezone(const SettingFieldTimezone &) = default;
    SettingFieldTimezone & operator=(const SettingFieldTimezone & other);

    SettingFieldTimezone & operator =(std::string_view str) { assignValue(validatedTimezone(str)); changed = true; return *this; }
    SettingFieldTimezone & operator =(const String & str) { *this = std::string_view{str}; return *this; }
    SettingFieldTimezone & operator =(const char * str) { *this = std::string_view{str}; return *this; }
    SettingFieldTimezone & operator =(const Field & f) { *this = f.safeGet<String>(); return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const String &() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    [[nodiscard]] String toString() const { return value; }
    void parseFromString(const String & str) { *this = str; }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);

    /// Incremented after the value of any `SettingFieldTimezone` changes.
    static UInt64 getValueVersion();

private:
    void assignValue(std::string_view new_value);

    /// The canonical name of the time zone, or an exception if there is no such time zone.
    /// An empty name stays empty: it stands for the time zone of the server.
    static String validatedTimezone(std::string_view tz_str);
};

/// Can keep a value of any type. Used for user-defined settings.
struct SettingFieldCustom final
{
    Field value;
    bool changed = false;

    explicit SettingFieldCustom(const Field & f = {}) : value(f) {}
    SettingFieldCustom(const SettingFieldCustom &) = default;
    SettingFieldCustom & operator=(const SettingFieldCustom &) = default;

    SettingFieldCustom & operator =(const Field & f) { value = f; changed = true; return *this; }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    explicit operator Field() const { return value; }

    [[nodiscard]] String toString(bool show_secrets = true) const;
    void parseFromString(const String & str);
};

struct SettingFieldNonZeroUInt64 : public SettingFieldUInt64
{
public:
    explicit SettingFieldNonZeroUInt64(UInt64 x = 1);
    explicit SettingFieldNonZeroUInt64(const Field & f);

    SettingFieldNonZeroUInt64 & operator=(UInt64 x);
    SettingFieldNonZeroUInt64 & operator=(const Field & f);

    void parseFromString(const String & str);
    void readBinary(ReadBuffer & in);

private:
    void checkValueNonZero() const;
};

/// For quantities that are bounded by a 32-bit counter, where a wider value could only ever be
/// narrowed on use. Unlike `SettingFieldUInt32`, an out-of-range value is rejected rather than
/// silently wrapped: `readIntText` defaults to `DO_NOT_CHECK_OVERFLOW`, so `SettingFieldUInt32`
/// turns "10000000000" into 1410065408, which is exactly the wrap this type exists to prevent.
struct SettingFieldNonZeroUInt32 : public SettingFieldUInt32
{
public:
    explicit SettingFieldNonZeroUInt32(UInt32 x = 1);
    explicit SettingFieldNonZeroUInt32(const Field & f);

    SettingFieldNonZeroUInt32 & operator=(UInt32 x);
    SettingFieldNonZeroUInt32 & operator=(const Field & f);

    void parseFromString(const String & str);
    void readBinary(ReadBuffer & in);

private:
    void checkValueNonZero() const;
};

/// A `UInt64` that is 0 or at least 2, for a limit on the inputs that a merge reads at once: 0 means no
/// limit, and 1 is rejected, because a merge of one input removes none. Every way of setting the value
/// checks it, including the string that a serialized query plan carries.
struct SettingFieldUInt64ZeroOrAtLeastTwo : public SettingFieldUInt64
{
public:
    explicit SettingFieldUInt64ZeroOrAtLeastTwo(UInt64 x = 0);
    explicit SettingFieldUInt64ZeroOrAtLeastTwo(const Field & f);

    SettingFieldUInt64ZeroOrAtLeastTwo & operator=(UInt64 x);
    SettingFieldUInt64ZeroOrAtLeastTwo & operator=(const Field & f);

    void parseFromString(const String & str);
    void readBinary(ReadBuffer & in);

private:
    void checkValue() const;
};

}
