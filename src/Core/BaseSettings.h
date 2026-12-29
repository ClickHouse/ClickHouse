#pragma once

#include <Core/SettingIndex.h>
#include <Core/SettingsFields.h>
#include <Core/SettingsTierType.h>
#include <IO/Operators.h>
#include <IO/VarInt.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SettingsChanges.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <type_traits>
#include <unordered_map>

#include <boost/blank.hpp>


namespace boost::program_options
{
    class options_description;
}

namespace DB
{

class ReadBuffer;
class WriteBuffer;

/** A settings sequence on the wire is a list of name/value pairs, and both the number of pairs and
  * the size of each name and value come from the peer. There are a few thousand declared settings
  * and a handful of custom ones per query, so bound the number of pairs: otherwise a peer can keep
  * the server allocating one pair at a time without a limit, and in interserver mode the settings of
  * a query are read before its secret hash is checked.
  */
static constexpr size_t MAX_SETTINGS_IN_A_SEQUENCE = 65536;

/** The name of a setting or of a query parameter is an identifier, so a name declared longer than
  * this is rejected before any of it is read. The bound is the same as for the strings of the `Hello`
  * packet.
  *
  * The value of a setting or of a parameter keeps the generic string bound: it is query-sized data
  * (a parameter is substituted into the query), and the query text itself has to be read at that
  * bound before the interserver hash that covers it can be checked, so a tighter bound here would
  * only break large parameters without lowering what a peer can make the server allocate.
  */
static constexpr size_t MAX_SETTING_NAME_SIZE = 64 * 1024;

/// Utility functions and types used by the BaseSettings template class.
/// These are implementation details that handle serialization, error reporting,
/// and metadata management for settings.
struct BaseSettingsHelpers
{
    /// Error handling
    [[noreturn]] static void throwSettingNotFound(std::string_view name);
    [[noreturn]] static void throwTooManySettings(std::string_view what);
    [[noreturn]] static void throwNoBinarySerialization(std::string_view name, std::string_view type);
    [[noreturn]] static void throwValuelessSettingIsNotBool(std::string_view name, std::string_view type);
    [[noreturn]] static void throwValuelessSettingIsNotBool(std::string_view name);
    [[noreturn]] static void throwValuelessSettingHasValue(std::string_view name);
    static void warningSettingNotFound(std::string_view name);
    static constexpr size_t MAX_UNKNOWN_SETTINGS_FOR_LOGGING = 3;
    static constexpr size_t MAX_UNKNOWN_SETTING_NAME_SIZE_FOR_LOGGING = 128;
    /// Returns true (and logs a warning) if `e` is `BAD_ARGUMENTS` or a parse error (`isParseError`); other errors are not skipped.
    static bool skipInvalidSettingValue(std::string_view name, const Exception & e);
    static void flushWarnings();

    /// The value as it is echoed in the "while setting '<name>' to value <value>" context of a rejected value.
    /// A URI-typed setting may carry basic-auth credentials, so a password of the form `scheme://user:password@`
    /// is masked the same way it is masked in queries.
    static String formatValueForErrorMessage(const Field & value);
    static String formatValueForErrorMessage(String str);

    /// Serialization helpers
    static void writeString(std::string_view str, WriteBuffer & out);
    static String readString(ReadBuffer & in);
    /// The name of a setting or a query parameter, bounded by `MAX_SETTING_NAME_SIZE`.
    static String readName(ReadBuffer & in);

    /// Setting metadata flags
    enum Flags : UInt64
    {
        IMPORTANT = 0x01,  /// Setting affects query results, cannot be ignored by older versions
        CUSTOM = 0x02,     /// User-defined custom setting
        TIER = 0x1c,       /// 0b11100 == 3 bits for tier level (PRODUCTION/BETA/PRIVATE_PREVIEW/EXPERIMENTAL)
        /// Flag indicating that the setting is baked into a client object built from the settings (e.g. the S3 client
        /// of an object storage), so a change of the setting requires rebuilding that client.
        /// See `hasChangesAffectingClient`. Currently only used in S3RequestSettings.
        AFFECTS_CLIENT = 0x20,
        /// Flag indicating that a setting of a table can also be set for a database, which applies it to all its tables.
        /// See `isDatabaseAndTableSetting`. Currently only used in DataLakeStorageSettings, for the tables of a
        /// `DataLakeCatalog` database.
        DATABASE_AND_TABLE_SETTING = 0x40,
        /// Flag indicating that changes from config can be picked up without server restart.
        /// Currently only works in CoordinationSettings.
        HOT_RELOAD = 0x80,
        /// Flag indicating that a `Bool` setting only permits using a feature and does not change the behavior of
        /// queries that work without it. See `Settings::getFeatureGateNames`. Currently only used in Settings.
        FEATURE_GATE = 0x100,
    };

    static SettingsTierType getTier(UInt64 flags);
    static void writeFlags(Flags flags, WriteBuffer & out);
    static UInt64 readFlags(ReadBuffer & in);

private:
    /// For logging the summary of unknown settings instead of logging each one separately.
    /// Defined out of line: a definition in the header gives every shared object its own copy.
    static thread_local Strings unknown_settings;
    static thread_local bool unknown_settings_warning_logged;
};

/// Maps a Traits type to its owning settings class (e.g. `SettingsTraits` -> `Settings`,
/// `MergeTreeSettingsTraits` -> `MergeTreeSettings`). The specialization is emitted by
/// `IMPLEMENT_SETTINGS_EXTERN_` next to the per-setting `SettingIndex` extern variables,
/// so it is visible exactly where `(*impl)[Setting::name]` is used.
///
/// `BaseSettings::operator[]` uses this to constrain the SettingIndex parameter to the
/// owning class, so a `SettingIndex<MergeTreeSettings, ...>` cannot be applied to a
/// `BaseSettings<SettingsTraits>` instance (which would otherwise reinterpret bytes at
/// the wrong layout offset).
template <typename Traits>
struct SettingsOwner;

/** Template class to define collections of settings with compile-time metadata.
  *
  * OVERVIEW:
  * This template provides a type-safe, compile-time-checked settings system.
  * Settings are defined via macros that generate metadata and accessor functions.
  *
  * DESIGN RATIONALE:
  * - Type safety: Each setting has a specific type (UInt64, Bool, String, etc.)
  * - Performance: No runtime lookups for direct member access
  * - Metadata: Descriptions, default values, and flags are compile-time constants
  * - Serialization: Built-in support for reading/writing settings
  *
  * USAGE EXAMPLE:
  * See the detailed example in the comments below.
  *
  * WORKFLOW:
  * 1. Define your settings list with DECLARE() macros in a .cpp file
  * 2. Use DECLARE_SETTINGS_TRAITS() to generate the trait struct
  * 3. Use IMPLEMENT_SETTINGS_TRAITS() to implement the accessor
  * 4. Derive your SettingsImpl from BaseSettings<YourTraits>
  * 5. Use IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR to enable settings.member syntax
  *
  * VALIDATION:
  * If you create a new setting, please also add it to:
  * ./utils/check-style/check-settings-style for validation
  *
  * DETAILED EXAMPLE:
  *
  * mysettings.h:
  * -------------
  * #include <Core/BaseSettingsFwdMacros.h>
  * #include <Core/SettingsFields.h>
  *
  * #define MY_SETTINGS_SUPPORTED_TYPES(CLASS_NAME, M) \
  *      M(CLASS_NAME, Float) \
  *      M(CLASS_NAME, String) \
  *      M(CLASS_NAME, UInt64)
  *
  * MY_SETTINGS_SUPPORTED_TYPES(MySettings, DECLARE_SETTING_TRAIT)
  *
  * struct MySettings
  * {
  *     MySettings();
  *     ~MySettings();
  *
  *     MY_SETTINGS_SUPPORTED_TYPES(MySettings, DECLARE_SETTING_SUBSCRIPT_OPERATOR)
  * private:
  *     std::unique_ptr<MySettingsImpl> impl;
  * };
  *
  * mysettings.cpp:
  * ---------------
  * #include <Core/BaseSettings.h>
  * #include <Core/BaseSettingsFwdMacrosImpl.h>
  *
  * #define APPLY_FOR_MYSETTINGS(DECLARE, DECLARE_WITH_ALIAS) \
  *     DECLARE(UInt64, a, 100, "Description of a", 0) \
  *     DECLARE(Float, f, 3.11, "Description of f", IMPORTANT) \
  *     DECLARE(String, s, "default", "Description of s", 0) \
  *     DECLARE_WITH_ALIAS(String, experimental, "default", "Description", 0, stable)
  *     DECLARE_WITH_ALIAS(String, renamed_twice, "default", "Description", 0, SETTING_ALIASES(old_name, older_name))
  *
  * DECLARE_SETTINGS_TRAITS(MySettingsTraits, APPLY_FOR_MYSETTINGS, MY_SETTINGS_SUPPORTED_TYPES)
  * IMPLEMENT_SETTINGS_TRAITS(MySettingsTraits, APPLY_FOR_MYSETTINGS, MySettings, MySetting)
  *
  * MY_SETTINGS_SUPPORTED_TYPES(MySettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)
  */
/// The name a custom setting is stored under. Identity, unless a settings class shares its namespace
/// with another one: `Settings` addresses a `MergeTreeSettings` setting through a `merge_tree_`-prefixed
/// custom setting, and such a setting can have two names, which have to reach the same value.
template <class TTraits>
std::string_view resolveCustomSettingName(std::string_view name)
{
    return name;
}

template <class TTraits>
class BaseSettings : public TTraits::Data
{
    /// Hash function for efficient string lookups in custom settings map
    struct StringHash
    {
        using is_transparent = void;
        size_t operator()(std::string_view txt) const { return std::hash<std::string_view>{}(txt); }
    };
    using CustomSettingMap = UnorderedMapWithMemoryTracking<String, SettingFieldCustom, StringHash, std::equal_to<>>;

public:
    BaseSettings() = default;
    BaseSettings(const BaseSettings &) = default;
    BaseSettings(BaseSettings &&) noexcept = default;

    /// Direct field access via SettingIndex offset. Allows (*impl)[Setting::name] syntax
    /// inside settings .cpp files where Impl methods need to read/write individual fields.
    /// The Owner template parameter is checked against the owning class of TTraits at
    /// function-instantiation time, so a SettingIndex from a different settings class is a
    /// hard compile error rather than silently reinterpreting bytes at the wrong layout offset.
    /// (The check lives in the body, not the signature, so the SettingsOwner specialization
    /// only needs to be visible at the call site, not at every BaseSettings<TTraits> class
    /// instantiation point.)
    template <typename Owner, typename FieldType>
    const FieldType & operator[](SettingIndex<Owner, FieldType> index) const
    {
        static_assert(std::is_same_v<Owner, typename SettingsOwner<TTraits>::type>,
                      "SettingIndex belongs to a different settings class than this BaseSettings");
        /* `index.offset` is relative to `Traits::Data`; convert from `this` (a real Impl object) */
        /* to its `Data` base subobject via a well-defined static_cast, then add the field offset. */
        const auto * data = static_cast<const typename TTraits::Data *>(this);
        return *reinterpret_cast<const FieldType *>(reinterpret_cast<const char *>(data) + index.offset);
    }
    template <typename Owner, typename FieldType>
    FieldType & operator[](SettingIndex<Owner, FieldType> index)
    {
        static_assert(std::is_same_v<Owner, typename SettingsOwner<TTraits>::type>,
                      "SettingIndex belongs to a different settings class than this BaseSettings");
        auto * data = static_cast<typename TTraits::Data *>(this);
        return *reinterpret_cast<FieldType *>(reinterpret_cast<char *>(data) + index.offset);
    }
    BaseSettings & operator=(const BaseSettings &) = default;
    BaseSettings & operator=(BaseSettings &&) noexcept = default;
    ~BaseSettings() = default;

    using Traits = TTraits;

    /// Set a setting by name. A derived settings class can define its own `set`, which `applyChange` calls.
    void set(std::string_view name, const Field & value);

    /// Forcibly store `name` as a custom (string-valued) field, even when it collides with a
    /// built-in setting. Used to transport query parameters (whose user-chosen names may match a
    /// setting name) through the `Settings` serialization without parsing the value as the colliding
    /// setting's type. Only valid when `Traits::allow_custom_settings`.
    void setCustom(std::string_view name, const Field & value);

    /// Get the value of a setting
    [[nodiscard]] Field get(std::string_view name) const;

    /// Try to get a setting value; returns false if setting doesn't exist
    bool tryGet(std::string_view name, Field & value) const;

    /// Check if a setting has been changed from its default value
    [[nodiscard]] bool isChanged(std::string_view name) const;

    /// Get all changed settings as a SettingsChanges struct
    [[nodiscard]] SettingsChanges changes() const;

    /// Apply a single setting change with the `set` of the class of `self`
    template <typename Self>
    void applyChange(this Self & self, const SettingChange & change);

    /// Apply multiple setting changes with the `set` of the class of `self`
    template <typename Self>
    void applyChanges(this Self & self, const SettingsChanges & changes);

    /// Reject `SET name` with no value unless `name` is a Bool setting. Every path that applies or
    /// validates a `SettingChange` has to call this, not only `applyChange`: `Context` applies
    /// query-level changes through `Context::setSetting`, which takes a name and a value and cannot
    /// see how the change was written, and its constraint check converts the value first, which
    /// would report the type error as `BAD_GET` from the wrong layer.
    void checkShorthandChange(const SettingChange & change) const;
    void checkShorthandChanges(const SettingsChanges & changes) const;

    /// Resets all the settings to their default values
    void resetToDefault();

    /// Resets specified setting to its default value
    void resetToDefault(std::string_view name);

    /// Clears the `changed` flag of the specified built-in setting while keeping its current value.
    /// The setting keeps acting locally (readers see the value) but is no longer serialized to a
    /// remote server, which only receives changed settings. No-op for custom settings.
    void markUnchanged(std::string_view name);

    /// Check if a setting exists (either built-in or custom)
    [[nodiscard]] bool has(std::string_view name) const { return hasBuiltin(name) || hasCustom(name); }

    /// Check if a built-in setting exists (excludes custom settings)
    static bool hasBuiltin(std::string_view name);

    /// Check if a custom setting exists
    [[nodiscard]] bool hasCustom(std::string_view name) const;

    /// Get the type name of a setting (e.g., "UInt64", "String")
    [[nodiscard]] std::string_view getTypeName(std::string_view name) const;

    /// Get the default value of a setting as a string
    [[nodiscard]] String getDefaultValueString(std::string_view name) const;

    /// Get the description of a setting
    [[nodiscard]] std::string_view getDescription(std::string_view name) const;

    /// Get the tier (PRODUCTION/BETA/PRIVATE_PREVIEW/EXPERIMENTAL) of a setting
    [[nodiscard]] SettingsTierType getTier(std::string_view name) const;

    /// Tier of a built-in setting. Unlike `getTier`, ignores custom settings and returns nullopt instead of throwing when no setting exists.
    static std::optional<SettingsTierType> tryGetTierOfBuiltin(std::string_view name);

    // ========================================================================
    // VALIDATION & CONVERSION (static utilities)
    // ========================================================================

    /// Checks if it's possible to assign a field to a specified value and throws an exception if not.
    /// This function doesn't change the fields, it performs check only.
    static void checkCanSet(std::string_view name, const Field & value);

    /// Conversions without changing the fields.
    static Field castValueUtil(std::string_view name, const Field & value);
    static String valueToStringUtil(std::string_view name, const Field & value);
    static Field stringToValueUtil(std::string_view name, const String & str);

    /// Write changed settings: every value is serialized as a string preceded by flags.
    void write(WriteBuffer & out) const;

    /// Read settings written by `write`.
    /// With `skip_invalid_values`, a non-important setting whose value is rejected keeps its default instead of failing the read.
    /// Non-important settings with unknown names are skipped: the first few names go to `unknown_names` if given,
    /// otherwise a warning is logged. Returns the number of skipped settings.
    size_t read(ReadBuffer & in, bool skip_invalid_values = false, Strings * unknown_names = nullptr);

    /// Write only changed settings in binary format.
    /// Used for serialization of object storage settings (`S3Settings`, `DataLakeStorageSettings`),
    /// including by code outside of this repository, so do not remove it as unused.
    /// Only the setting types used there implement binary serialization (see `SettingFieldOps`).
    void writeChangedBinary(WriteBuffer & out) const;

    /// Read settings in binary format
    void readBinary(ReadBuffer & in);

    /// Same result as `read` on a fresh object followed by `changes`, without materializing all settings.
    static SettingsChanges readChanges(ReadBuffer & in);

    /// Copy settings with HOT_RELOAD flag from `new_settings` into `this`.
    /// Leave other settings unchanged.
    void updateHotReloadableSettings(const BaseSettings & new_settings);

    /// Returns true if some setting with the AFFECTS_CLIENT flag is changed in `new_settings` and has a different value
    /// than in `this`. Mirrors the semantics of the `updateIfChanged` methods of the settings wrappers (only the settings
    /// changed in `new_settings` are applied): tells whether applying `new_settings` requires rebuilding the client.
    [[nodiscard]] bool hasChangesAffectingClient(const BaseSettings & new_settings) const;

    /// Convert all settings to a human-readable string (for debugging)
    [[nodiscard]] std::string toString() const;

    /// Represents a reference to a setting field.
    class SettingFieldRef
    {
    public:
        [[nodiscard]] const String & getName() const;
        [[nodiscard]] std::string_view getPath() const;
        [[nodiscard]] Field getValue() const;
        void setValue(const Field & value);
        [[nodiscard]] String getValueString(bool show_secrets) const;
        [[nodiscard]] String getDefaultValueString(bool show_secrets) const;
        [[nodiscard]] bool isValueChanged() const;
        [[nodiscard]] std::string_view getTypeName() const;
        [[nodiscard]] std::string_view getDescription() const;
        [[nodiscard]] bool isCustom() const;
        [[nodiscard]] SettingsTierType getTier() const;
        [[nodiscard]] bool isHotReload() const;

        bool operator==(const SettingFieldRef & other) const { return (getName() == other.getName()) && (getValue() == other.getValue()); }
        bool operator!=(const SettingFieldRef & other) const { return !(*this == other); }

    private:
        friend class BaseSettings;
        BaseSettings * settings;
        const typename Traits::Accessor * accessor;
        size_t index;
        std::conditional_t<Traits::allow_custom_settings, typename CustomSettingMap::iterator *, boost::blank> custom_setting;
    };

    enum SkipFlags
    {
        SKIP_NONE = 0,
        SKIP_CHANGED = 0x01,
        SKIP_UNCHANGED = 0x02,
        SKIP_BUILTIN = 0x04,
        SKIP_CUSTOM = 0x08,
        SKIP_ALL = SKIP_CHANGED | SKIP_UNCHANGED | SKIP_CUSTOM | SKIP_BUILTIN,
    };

    class Iterator
    {
    public:
        Iterator & operator++();
        Iterator operator++(int); /// NOLINT
        const SettingFieldRef & operator *() const { return field_ref; }
        SettingFieldRef & operator *() { return field_ref; }

        bool operator ==(const Iterator & other) const;
        bool operator !=(const Iterator & other) const { return !(*this == other); }

    private:
        friend class BaseSettings;
        Iterator(BaseSettings & settings_, const typename Traits::Accessor & accessor_, SkipFlags skip_flags_);
        void doSkip();
        void setPointerToCustomSetting();

        SettingFieldRef field_ref;
        std::conditional_t<Traits::allow_custom_settings, typename CustomSettingMap::iterator, boost::blank> custom_settings_iterator;
        SkipFlags skip_flags;
    };

    class Range
    {
    public:
        Range(BaseSettings & settings_, SkipFlags skip_flags_) : settings(settings_), accessor(Traits::Accessor::instance()), skip_flags(skip_flags_) {}
        [[nodiscard]] Iterator begin() const { return Iterator(settings, accessor, skip_flags); }
        [[nodiscard]] Iterator end() const { return Iterator(settings, accessor, SKIP_ALL); }

    private:
        BaseSettings & settings;
        const typename Traits::Accessor & accessor;
        SkipFlags skip_flags;
    };

    class MutableRange
    {
    public:
        MutableRange(BaseSettings & settings_, SkipFlags skip_flags_) : settings(settings_), accessor(Traits::Accessor::instance()), skip_flags(skip_flags_) {}
        Iterator begin() { return Iterator(settings, accessor, skip_flags); }
        Iterator end() { return Iterator(settings, accessor, SKIP_ALL); }

    private:
        BaseSettings & settings;
        const typename Traits::Accessor & accessor;
        SkipFlags skip_flags;
    };

    [[nodiscard]] Range all(SkipFlags skip_flags = SKIP_NONE) const { return Range{const_cast<BaseSettings<Traits> &>(*this), skip_flags}; }
    MutableRange allMutable(SkipFlags skip_flags = SKIP_NONE) { return MutableRange{*this, skip_flags}; }
    [[nodiscard]] Range allChanged() const { return all(SKIP_UNCHANGED); }
    [[nodiscard]] Range allUnchanged() const { return all(SKIP_CHANGED); }

    [[nodiscard]] Iterator begin() const { return allChanged().begin(); }
    [[nodiscard]] Iterator end() const { return allChanged().end(); }

private:
    template <typename OnBuiltin, typename OnCustom>
    static size_t readImpl(ReadBuffer & in, Strings * unknown_names, OnBuiltin && on_builtin, OnCustom && on_custom);

    SettingFieldCustom & getCustomSetting(std::string_view name);
    [[nodiscard]] const SettingFieldCustom & getCustomSetting(std::string_view name) const;
    [[nodiscard]] const SettingFieldCustom * tryGetCustomSetting(std::string_view name) const;

protected:
    std::conditional_t<Traits::allow_custom_settings, CustomSettingMap, boost::blank> custom_settings_map;
};

template <typename TTraits>
void BaseSettings<TTraits>::set(std::string_view name, const Field & value)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    /// An unknown name is resolved outside the block that adds the context: its message already names
    /// the setting (and suggests a correction), so nothing has to be added to it.
    const size_t index = accessor.find(name);
    if (index == static_cast<size_t>(-1))
    {
        getCustomSetting(name) = value;
        return;
    }

    /// A value of the wrong type or out of range is reported by the setting field itself, which does not
    /// know its own name: `SETTINGS max_threads = 'abc'` used to say only "Cannot parse input: expected
    /// 'eof' before: 'abc'", and `SETTINGS max_block_size = 0` only "A setting's value has to be greater
    /// than 0". Name the setting and the value, the way `stringToValueUtil` already does.
    try
    {
        accessor.setValue(*this, index, value);
    }
    catch (Exception & e)
    {
        e.addMessage("while setting '{}' to value {}", name, BaseSettingsHelpers::formatValueForErrorMessage(value));
        throw;
    }
}

template <typename TTraits>
void BaseSettings<TTraits>::setCustom(std::string_view name, const Field & value)
{
    /// Deliberately do NOT resolve aliases here. Custom fields carry user-chosen names — query
    /// parameters are transported this way — and must be preserved exactly. Resolving an alias would
    /// store e.g. a `--param_enable_analyzer` value under the canonical `allow_experimental_analyzer`,
    /// so `SELECT {enable_analyzer:String}` could no longer find it. Genuine custom settings are not
    /// aliases of built-in settings, so skipping resolution is a no-op for them.
    getCustomSetting(name) = value;
}

template <typename TTraits>
Field BaseSettings<TTraits>::get(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getValue(*this, index);
    return static_cast<Field>(getCustomSetting(name));
}

template <typename TTraits>
bool BaseSettings<TTraits>::tryGet(std::string_view name, Field & value) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
    {
        value = accessor.getValue(*this, index);
        return true;
    }
    if (const auto * custom_setting = tryGetCustomSetting(name))
    {
        value = static_cast<Field>(*custom_setting);
        return true;
    }
    return false;
}

template <typename TTraits>
bool BaseSettings<TTraits>::isChanged(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.isValueChanged(*this, index);
    return tryGetCustomSetting(name) != nullptr;
}

template <typename TTraits>
SettingsChanges BaseSettings<TTraits>::changes() const
{
    SettingsChanges res;
    for (const auto & field : *this)
        res.emplace_back(field.getName(), field.getValue());
    return res;
}

template <typename TTraits>
void BaseSettings<TTraits>::checkShorthandChange(const SettingChange & change) const
{
    /// `SET name` without a value means `SET name = true`, which only makes sense for a Bool*
    /// settings. This is where the settings schema is known, so this is where it is checked.
    if (!change.shorthand)
        return;

    if (std::string_view type = getTypeName(change.name); !type.starts_with("Bool"))
        BaseSettingsHelpers::throwValuelessSettingIsNotBool(change.name, type);

    /// The type alone is not enough. The parser writes `Bool` `true` for the valueless form, but a
    /// `SettingChange` can also arrive from the AST JSON dialect, which is free to pair the flag
    /// with any other value - and for a `Bool*` setting the check above lets that through. Such a
    /// change would execute with the carried value while `ASTSetQuery::formatImpl` renders the bare
    /// name, so `system.query_log` and every other formatter would under-report what ran. This is
    /// the first point after deserialization where an exception is logged with the AST masked
    /// rather than with the raw JSON text, so this is where it is rejected.
    if (change.value != Field(true))
        BaseSettingsHelpers::throwValuelessSettingHasValue(change.name);
}

template <typename TTraits>
void BaseSettings<TTraits>::checkShorthandChanges(const SettingsChanges & changes) const
{
    for (const auto & change : changes)
        checkShorthandChange(change);
}

template <typename TTraits>
template <typename Self>
void BaseSettings<TTraits>::applyChange(this Self & self, const SettingChange & change)
{
    self.checkShorthandChange(change);
    self.set(change.name, change.value);
}

template <typename TTraits>
template <typename Self>
void BaseSettings<TTraits>::applyChanges(this Self & self, const SettingsChanges & changes)
{
    for (const auto & change : changes)
        self.applyChange(change);
}

template <typename TTraits>
void BaseSettings<TTraits>::resetToDefault()
{
    const auto & accessor = Traits::Accessor::instance();
    for (size_t i = 0; i < accessor.size(); i++)
    {
        if (accessor.isValueChanged(*this, i))
            accessor.resetValueToDefault(*this, i);
    }

    if constexpr (Traits::allow_custom_settings)
        custom_settings_map.clear();
}

template <typename TTraits>
void BaseSettings<TTraits>::resetToDefault(std::string_view name)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
    {
        accessor.resetValueToDefault(*this, index);
        return;
    }

    if constexpr (Traits::allow_custom_settings)
        custom_settings_map.erase(String{resolveCustomSettingName<TTraits>(name)});
}

template <typename TTraits>
void BaseSettings<TTraits>::markUnchanged(std::string_view name)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        accessor.setValueChanged(*this, index, false);
}

template <typename TTraits>
bool BaseSettings<TTraits>::hasBuiltin(std::string_view name)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    return (accessor.find(name) != static_cast<size_t>(-1));
}

template <typename TTraits>
bool BaseSettings<TTraits>::hasCustom(std::string_view name) const
{
    name = TTraits::resolveName(name);
    return tryGetCustomSetting(name);
}

template <typename TTraits>
std::string_view BaseSettings<TTraits>::getTypeName(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getTypeName(index);
    if (tryGetCustomSetting(name))
        return "Custom";
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
String BaseSettings<TTraits>::getDefaultValueString(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getDefaultValueString(index);
    if (tryGetCustomSetting(name))
        return {};
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
std::string_view BaseSettings<TTraits>::getDescription(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getDescription(index);
    if (tryGetCustomSetting(name))
        return "Custom";
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
SettingsTierType BaseSettings<TTraits>::getTier(std::string_view name) const
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getTier(index);
    if (tryGetCustomSetting(name))
        return SettingsTierType::PRODUCTION;
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
std::optional<SettingsTierType> BaseSettings<TTraits>::tryGetTierOfBuiltin(std::string_view name)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.getTier(index);
    return std::nullopt;
}

template <typename TTraits>
void BaseSettings<TTraits>::checkCanSet(std::string_view name, const Field & value)
{
    name = TTraits::resolveName(name);
    castValueUtil(name, value);
}

template <typename TTraits>
Field BaseSettings<TTraits>::castValueUtil(std::string_view name, const Field & value)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    const size_t index = accessor.find(name);
    if (index == static_cast<size_t>(-1))
    {
        if constexpr (Traits::allow_custom_settings)
            return value;
        else
            BaseSettingsHelpers::throwSettingNotFound(name);
    }

    /// This is where a value given in a `SETTINGS` clause or by `SET` is checked, so it is where the
    /// message for a value of the wrong type or out of range is produced. The setting field itself does
    /// not know its own name, so name it here, the way `stringToValueUtil` already does.
    try
    {
        return accessor.castValueUtil(index, value);
    }
    catch (Exception & e)
    {
        e.addMessage("while setting '{}' to value {}", name, BaseSettingsHelpers::formatValueForErrorMessage(value));
        throw;
    }
}

template <typename TTraits>
String BaseSettings<TTraits>::valueToStringUtil(std::string_view name, const Field & value)
{
    name = TTraits::resolveName(name);
    const auto & accessor = Traits::Accessor::instance();
    if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
        return accessor.valueToStringUtil(index, value);
    if constexpr (Traits::allow_custom_settings)
        return value.dump();
    else
        BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
Field BaseSettings<TTraits>::stringToValueUtil(std::string_view name, const String & str)
{
    name = TTraits::resolveName(name);
    try
    {
        const auto & accessor = Traits::Accessor::instance();
        if (size_t index = accessor.find(name); index != static_cast<size_t>(-1))
            return accessor.stringToValueUtil(index, str);
        if constexpr (Traits::allow_custom_settings)
            return Field::restoreFromDump(str);
        else
            BaseSettingsHelpers::throwSettingNotFound(name);
    }
    catch (Exception & e)
    {
        /// Settings profiles and constraints from `users.xml` arrive here as strings; a URI value may carry a password.
        e.addMessage("while setting '{}' to value '{}'", name, BaseSettingsHelpers::formatValueForErrorMessage(str));
        throw;
    }
}

template <typename TTraits>
void BaseSettings<TTraits>::write(WriteBuffer & out) const
{
    const auto & accessor = Traits::Accessor::instance();

    for (const auto & field : *this)
    {
        bool is_custom = field.isCustom();
        bool is_important = !is_custom && accessor.isImportant(field.index);

        BaseSettingsHelpers::writeString(field.getName(), out);

        using Flags = BaseSettingsHelpers::Flags;
        Flags flags{};
        if (is_custom)
            flags = static_cast<Flags>(flags | Flags::CUSTOM);
        else if (is_important)
            flags = static_cast<Flags>(flags | Flags::IMPORTANT);
        BaseSettingsHelpers::writeFlags(flags, out);

        BaseSettingsHelpers::writeString(field.getValueString(/* show_secrets */ true), out);
    }

    /// Empty string is a marker of the end of settings.
    BaseSettingsHelpers::writeString(std::string_view{}, out);
}

template <typename TTraits>
void BaseSettings<TTraits>::writeChangedBinary(WriteBuffer & out) const
{
    const auto & accessor = Traits::Accessor::instance();

    size_t num_settings = 0;
    for (auto it = this->begin(); it != this->end(); ++it)
        ++num_settings;

    writeVarUInt(num_settings, out);

    for (const auto & field : *this)
    {
        BaseSettingsHelpers::writeString(field.getName(), out);
        using Flags = BaseSettingsHelpers::Flags;
        Flags flags{};
        BaseSettingsHelpers::writeFlags(flags, out);
        accessor.writeBinary(*this, field.index, out);
    }
}

template <typename TTraits>
void BaseSettings<TTraits>::readBinary(ReadBuffer & in)
{
    const auto & accessor = Traits::Accessor::instance();

    size_t num_settings = 0;
    readVarUInt(num_settings, in);

    if (num_settings > MAX_SETTINGS_IN_A_SEQUENCE)
        BaseSettingsHelpers::throwTooManySettings("settings");

    for (size_t i = 0; i < num_settings; ++i)
    {
        String read_name = BaseSettingsHelpers::readName(in);
        std::string_view name = TTraits::resolveName(read_name);
        size_t index = accessor.find(name);

        std::ignore = BaseSettingsHelpers::readFlags(in);

        if (index == static_cast<size_t>(-1))
            BaseSettingsHelpers::throwSettingNotFound(name);

        accessor.readBinary(*this, index, in);
    }
}

template <typename TTraits>
template <typename OnBuiltin, typename OnCustom>
size_t BaseSettings<TTraits>::readImpl(ReadBuffer & in, Strings * unknown_names, OnBuiltin && on_builtin, OnCustom && on_custom)
{
    const auto & accessor = Traits::Accessor::instance();
    size_t num_settings = 0;
    size_t num_unknown = 0;
    while (true)
    {
        String read_name = BaseSettingsHelpers::readName(in);
        if (read_name.empty() /* empty string is a marker of the end of settings */)
            break;

        ++num_settings;
        if (num_settings > MAX_SETTINGS_IN_A_SEQUENCE)
            BaseSettingsHelpers::throwTooManySettings("settings");

        std::string_view name = TTraits::resolveName(read_name);
        size_t index = accessor.find(name);

        using Flags = BaseSettingsHelpers::Flags;
        UInt64 flags = BaseSettingsHelpers::readFlags(in);
        bool is_important = (flags & Flags::IMPORTANT);
        bool is_custom = (flags & Flags::CUSTOM);

        if (index != static_cast<size_t>(-1))
        {
            on_builtin(index, name, is_important, is_custom, BaseSettingsHelpers::readString(in));
        }
        else if (is_custom && Traits::allow_custom_settings)
        {
            on_custom(resolveCustomSettingName<TTraits>(read_name), BaseSettingsHelpers::readString(in));
        }
        else if (is_important)
        {
            BaseSettingsHelpers::throwSettingNotFound(name);
        }
        else
        {
            ++num_unknown;
            if (!unknown_names)
                BaseSettingsHelpers::warningSettingNotFound(name);
            else if (unknown_names->size() < BaseSettingsHelpers::MAX_UNKNOWN_SETTINGS_FOR_LOGGING)
                unknown_names->emplace_back(name.substr(0, BaseSettingsHelpers::MAX_UNKNOWN_SETTING_NAME_SIZE_FOR_LOGGING));
            BaseSettingsHelpers::readString(in);
        }
    }
    BaseSettingsHelpers::flushWarnings();
    return num_unknown;
}

template <typename TTraits>
size_t BaseSettings<TTraits>::read(ReadBuffer & in, bool skip_invalid_values, Strings * unknown_names)
{
    resetToDefault();
    const auto & accessor = Traits::Accessor::instance();
    return readImpl(
        in,
        unknown_names,
        [&](size_t index, std::string_view name, bool is_important, bool is_custom, const String & value)
        {
            if (is_custom)
            {
                SettingFieldCustom temp;
                temp.parseFromString(value);
                accessor.setValue(*this, index, static_cast<Field>(temp));
            }
            else
            {
                try
                {
                    accessor.setValueString(*this, index, value);
                }
                catch (const Exception & e)
                {
                    if (!skip_invalid_values || is_important || !BaseSettingsHelpers::skipInvalidSettingValue(name, e))
                        throw;
                    /// A failed parse may have assigned the field already.
                    accessor.resetValueToDefault(*this, index);
                }
            }
        },
        [&](std::string_view custom_name, const String & value)
        {
            getCustomSetting(custom_name).parseFromString(value);
        });
}

template <typename TTraits>
SettingsChanges BaseSettings<TTraits>::readChanges(ReadBuffer & in)
{
    static constexpr size_t custom_index = static_cast<size_t>(-1);
    const auto & accessor = Traits::Accessor::instance();
    SettingsChanges res;
    bool sorted_unique = true;
    size_t prev_index = 0;

    auto append = [&](size_t index, std::string_view name, Field && value)
    {
        if (!res.empty() && (prev_index == custom_index || index <= prev_index))
            sorted_unique = false;
        prev_index = index;
        res.emplace_back(name, std::move(value));
    };

    readImpl(
        in,
        nullptr,
        [&](size_t index, std::string_view /* name */, bool /* is_important */, bool is_custom, const String & value)
        {
            Field parsed;
            if (is_custom)
            {
                SettingFieldCustom temp;
                temp.parseFromString(value);
                parsed = accessor.castValueUtil(index, static_cast<Field>(temp));
            }
            else
            {
                parsed = accessor.stringToValueUtil(index, value);
            }
            append(index, accessor.getName(index), std::move(parsed));
        },
        [&](std::string_view custom_name, const String & value)
        {
            SettingFieldCustom temp;
            temp.parseFromString(value);
            append(custom_index, custom_name, static_cast<Field>(temp));
        });

    /// `BaseSettings::write` emits built-in settings in ascending `index` order without duplicates.
    if (sorted_unique)
        return res;

    VectorWithMemoryTracking<std::pair<size_t, size_t>> order;
    order.reserve(res.size());
    for (size_t i = 0; i < res.size(); ++i)
        order.emplace_back(accessor.find(res[i].name), i);

    /// Sort built-in settings by `index` and custom settings last, keeping occurrence order via position.
    std::sort(
        order.begin(),
        order.end(),
        [&](const auto & lhs, const auto & rhs)
        {
            if (lhs.first != rhs.first)
                return lhs.first < rhs.first;
            if (lhs.first == custom_index && res[lhs.second].name != res[rhs.second].name)
                return res[lhs.second].name < res[rhs.second].name;
            return lhs.second < rhs.second;
        });

    auto same_key = [&](const auto & lhs, const auto & rhs)
    {
        return lhs.first == rhs.first && (lhs.first != custom_index || res[lhs.second].name == res[rhs.second].name);
    };

    auto is_last = [&](size_t i)
    {
        return i + 1 == order.size() || !same_key(order[i], order[i + 1]);
    };

    /// Keep only the last occurrence of each setting, matching repeated assignments in `read`.
    size_t unique_count = 0;
    for (size_t i = 0; i < order.size(); ++i)
    {
        if (is_last(i))
            ++unique_count;
    }

    SettingsChanges sorted;
    sorted.reserve(unique_count);
    for (size_t i = 0; i < order.size(); ++i)
    {
        if (is_last(i))
            sorted.push_back(std::move(res[order[i].second]));
    }
    return sorted;
}

template <typename TTraits>
void BaseSettings<TTraits>::updateHotReloadableSettings(const BaseSettings & new_settings)
{
    const auto & accessor = Traits::Accessor::instance();
    for (size_t index = 0; index < accessor.size(); ++index)
    {
        if (!accessor.isHotReload(index))
            continue;
        Field value = accessor.getValue(new_settings, index);
        accessor.setValue(*this, index, value);
    }
}

template <typename TTraits>
bool BaseSettings<TTraits>::hasChangesAffectingClient(const BaseSettings & new_settings) const
{
    const auto & accessor = Traits::Accessor::instance();
    for (size_t index = 0; index < accessor.size(); ++index)
    {
        if (!accessor.affectsClient(index) || !accessor.isValueChanged(new_settings, index))
            continue;
        if (accessor.getValue(*this, index) != accessor.getValue(new_settings, index))
            return true;
    }
    return false;
}

template <typename TTraits>
String BaseSettings<TTraits>::toString() const
{
    WriteBufferFromOwnString out;
    bool first = true;
    for (const auto & setting : *this)
    {
        if (!first)
            out << ", ";
        out << setting.getName() << " = " << applyVisitor(FieldVisitorToString(), setting.getValue());
        first = false;
    }
    return out.str();
}

template <typename TTraits>
bool operator==(const BaseSettings<TTraits> & left, const BaseSettings<TTraits> & right)
{
    auto l = left.begin();
    for (const auto & r : right)
    {
        if ((l == left.end()) || (*l != r))
            return false;
        ++l;
    }
    return l == left.end();
}

template <typename TTraits>
bool operator!=(const BaseSettings<TTraits> & left, const BaseSettings<TTraits> & right)
{
    return !(left == right);
}

template <typename TTraits>
SettingFieldCustom & BaseSettings<TTraits>::getCustomSetting(std::string_view name)
{
    if constexpr (Traits::allow_custom_settings)
    {
        auto it = custom_settings_map.find(resolveCustomSettingName<TTraits>(name));
        if (it == custom_settings_map.end())
            it = custom_settings_map.emplace(String{resolveCustomSettingName<TTraits>(name)}, SettingFieldCustom{}).first;
        return it->second;
    }
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
const SettingFieldCustom & BaseSettings<TTraits>::getCustomSetting(std::string_view name) const
{
    if constexpr (Traits::allow_custom_settings)
    {
        auto it = custom_settings_map.find(resolveCustomSettingName<TTraits>(name));
        if (it != custom_settings_map.end())
            return it->second;
    }
    BaseSettingsHelpers::throwSettingNotFound(name);
}

template <typename TTraits>
const SettingFieldCustom * BaseSettings<TTraits>::tryGetCustomSetting(std::string_view name) const
{
    if constexpr (Traits::allow_custom_settings)
    {
        auto it = custom_settings_map.find(resolveCustomSettingName<TTraits>(name));
        if (it != custom_settings_map.end())
            return &it->second;
    }
    return nullptr;
}

template <typename TTraits>
BaseSettings<TTraits>::Iterator::Iterator(BaseSettings & settings_, const typename Traits::Accessor & accessor_, SkipFlags skip_flags_)
    : skip_flags(skip_flags_)
{
    field_ref.settings = &settings_;
    field_ref.accessor = &accessor_;
    auto & index = field_ref.index;

    if (skip_flags == SKIP_ALL)
    {
        index = accessor_.size();
        if constexpr (Traits::allow_custom_settings)
        {
            custom_settings_iterator = settings_.custom_settings_map.end();
            field_ref.custom_setting = nullptr;
        }
        return;
    }

    if (skip_flags & SKIP_CHANGED)
    {
        skip_flags = static_cast<SkipFlags>(skip_flags | SKIP_CUSTOM);
        if (skip_flags & SKIP_UNCHANGED)
            skip_flags = static_cast<SkipFlags>(skip_flags | SKIP_BUILTIN);
    }

    if (skip_flags & SKIP_BUILTIN)
        index = accessor_.size();
    else
        index = 0;

    if constexpr (Traits::allow_custom_settings)
    {
        if (skip_flags & SKIP_CUSTOM)
            custom_settings_iterator = settings_.custom_settings_map.end();
        else
            custom_settings_iterator = settings_.custom_settings_map.begin();
    }

    doSkip();
    setPointerToCustomSetting();
}

template <typename TTraits>
typename BaseSettings<TTraits>::Iterator & BaseSettings<TTraits>::Iterator::operator++()
{
    const auto & accessor = *field_ref.accessor;
    auto & index = field_ref.index;
    if (index != accessor.size())
        ++index;
    else
    {
        if constexpr (Traits::allow_custom_settings)
            ++custom_settings_iterator;
    }
    doSkip();
    setPointerToCustomSetting();
    return *this;
}

template <typename TTraits>
typename BaseSettings<TTraits>::Iterator BaseSettings<TTraits>::Iterator::operator++(int) /// NOLINT
{
    auto res = *this;
    ++*this;
    return res;
}

template <typename TTraits>
void BaseSettings<TTraits>::Iterator::doSkip()
{
    const auto & accessor = *field_ref.accessor;
    const auto & settings = *field_ref.settings;
    auto & index = field_ref.index;
    if (skip_flags & SKIP_CHANGED)
    {
        while ((index != accessor.size()) && accessor.isValueChanged(settings, index))
            ++index;
    }
    else if (skip_flags & SKIP_UNCHANGED)
    {
        while ((index != accessor.size()) && !accessor.isValueChanged(settings, index))
            ++index;
    }
}

template <typename TTraits>
void BaseSettings<TTraits>::Iterator::setPointerToCustomSetting()
{
    if constexpr (Traits::allow_custom_settings)
    {
        const auto & accessor = *field_ref.accessor;
        const auto & settings = *field_ref.settings;
        const auto & index = field_ref.index;
        if ((index == accessor.size()) && (custom_settings_iterator != settings.custom_settings_map.end()))
            field_ref.custom_setting = &custom_settings_iterator;
        else
            field_ref.custom_setting = nullptr;
    }
}

template <typename TTraits>
bool BaseSettings<TTraits>::Iterator::operator ==(const typename BaseSettings<TTraits>::Iterator & other) const
{
    if constexpr (TTraits::allow_custom_settings)
    {
        if (custom_settings_iterator != other.custom_settings_iterator)
            return false;
    }
    return ((field_ref.index == other.field_ref.index) && (field_ref.settings == other.field_ref.settings));
}

template <typename TTraits>
const String & BaseSettings<TTraits>::SettingFieldRef::getName() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return (*custom_setting)->first;
    }
    return accessor->getName(index);
}

template <typename TTraits>
std::string_view BaseSettings<TTraits>::SettingFieldRef::getPath() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return "";
    }
    return accessor->getPath(index);
}

template <typename TTraits>
Field BaseSettings<TTraits>::SettingFieldRef::getValue() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return static_cast<Field>((*custom_setting)->second);
    }
    return accessor->getValue(*settings, index);
}

template <typename TTraits>
void BaseSettings<TTraits>::SettingFieldRef::setValue(const Field & value)
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            (*custom_setting)->second = value;
    }
    else
        accessor->setValue(*settings, index, value);
}

template <typename TTraits>
String BaseSettings<TTraits>::SettingFieldRef::getValueString(bool show_secrets) const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return (*custom_setting)->second.toString(show_secrets);
    }
    return accessor->getValueString(*settings, index);
}

template <typename TTraits>
String BaseSettings<TTraits>::SettingFieldRef::getDefaultValueString(bool show_secrets) const
{
    if constexpr (Traits::allow_custom_settings)
    {
        /// A custom setting has no default of its own, so this is its value, and its value can be an
        /// AST that embeds a credential.
        if (custom_setting)
            return (*custom_setting)->second.toString(show_secrets);
    }
    return accessor->getDefaultValueString(index);
}

template <typename TTraits>
bool BaseSettings<TTraits>::SettingFieldRef::isValueChanged() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return true;
    }
    return accessor->isValueChanged(*settings, index);
}

template <typename TTraits>
std::string_view BaseSettings<TTraits>::SettingFieldRef::getTypeName() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return "Custom";
    }
    return accessor->getTypeName(index);
}

template <typename TTraits>
std::string_view BaseSettings<TTraits>::SettingFieldRef::getDescription() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return "Custom";
    }
    return accessor->getDescription(index);
}

template <typename TTraits>
bool BaseSettings<TTraits>::SettingFieldRef::isCustom() const
{
    if constexpr (Traits::allow_custom_settings)
        return custom_setting != nullptr;
    else
        return false;
}

template <typename TTraits>
SettingsTierType BaseSettings<TTraits>::SettingFieldRef::getTier() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return SettingsTierType::PRODUCTION;
    }
    return accessor->getTier(index);
}

template <typename TTraits>
bool BaseSettings<TTraits>::SettingFieldRef::isHotReload() const
{
    if constexpr (Traits::allow_custom_settings)
    {
        if (custom_setting)
            return false;
    }
    return accessor->isHotReload(index);
}

// ============================================================================
// MACRO SYSTEM FOR DEFINING SETTINGS TRAITS
// ============================================================================

/** MACRO OVERVIEW:
  *
  * The macros below generate the "Traits" struct that describes a collection of settings.
  * The Traits struct contains:
  * - Data: A struct with actual SettingField members for each setting
  * - Accessor: A singleton class providing runtime reflection/metadata
  *
  * MACRO HIERARCHY:
  * - DECLARE_SETTINGS_TRAITS*: Public entry points, forward to DECLARE_SETTINGS_TRAITS_COMMON
  * - DECLARE_SETTINGS_TRAITS_COMMON: Generates the Traits struct declaration
  * - IMPLEMENT_SETTINGS_TRAITS*: Public entry points, forward to IMPLEMENT_SETTINGS_TRAITS_COMMON
  * - IMPLEMENT_SETTINGS_TRAITS_COMMON: Implements the Accessor singleton
  * - Helper macros: DECLARE_SETTINGS_TRAITS_, IMPLEMENT_SETTINGS_TRAITS_, etc.
  *
  * The complexity here is necessary to support:
  * - Compile-time type safety
  * - Runtime reflection (name -> value lookups)
  * - Efficient direct member access (no hash lookups for known settings)
  * - Custom user-defined settings (optional)
  * - Setting aliases
  */

using AliasMap = UnorderedMapWithMemoryTracking<std::string_view, std::string_view>;

// ---------------------------------------------------------------------------
// Helper macros for constexpr typed-array layout generation.
// Used by DECLARE_SETTINGS_TRAITS_COMMON and IMPLEMENT_SETTINGS_TRAITS_COMMON.
//
// These use unprefixed names (SettingTypeTag, SettingID, settings_layout, etc.)
// at namespace scope. This is safe because each .cpp file has at most one
// DECLARE_SETTINGS_TRAITS call, so there are no collisions within a TU.
// ---------------------------------------------------------------------------

#define SETTING_DECLARE_TYPE_TAG_(CLASS_NAME, TYPE) TYPE,
#define SETTING_DECLARE_ID_(TYPE, NAME, ...) NAME,
#define SETTING_TAG_ARRAY_ENTRY_(TYPE, NAME, ...) SettingTypeTag::TYPE,
#define SETTING_DECLARE_DATA_ARRAY_(CLASS_NAME, TYPE) \
    SettingField##TYPE TYPE##_[CLASS_NAME##Detail::settings_layout.type_counts[static_cast<size_t>(CLASS_NAME##Detail::SettingTypeTag::TYPE)]];

/// These reference Traits_ / Owner_ which are `using` aliases injected by
/// IMPLEMENT_SETTINGS_TRAITS_COMMON / IMPLEMENT_SETTINGS_EXTERN_ into the enclosing scope
/// before LIST_OF_SETTINGS expansion. This indirection is needed because LIST_OF_SETTINGS
/// callbacks are global #defines and can't reference the traits name directly (it's a
/// parameter of the outer macro, not visible to inner #defines).
#define SETTING_INIT_DEFAULT_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    TYPE##_[Traits_::settings_layout_.local_index[static_cast<size_t>(Traits_::SettingID_::NAME)]] = SettingField##TYPE(DEFAULT);
/* Offset is relative to `Traits_::Data` (not the Impl); `BaseSettings::operator[]` does the */
/* derived-to-base cast on a real `this` before adding it, so we never need a forged-pointer */
/* probe to compute the Impl->Data base distance. */
#define SETTING_EXTERN_ENTRY_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    extern const SettingIndex<Owner_, SettingField##TYPE> NAME{  \
        offsetof(Traits_::Data, TYPE##_) \
        + Traits_::settings_layout_.local_index[static_cast<size_t>(Traits_::SettingID_::NAME)] * sizeof(SettingField##TYPE) \
        }; /* NOLINT(misc-use-internal-linkage) */

/// Generate traits for a basic settings collection (no custom settings, no paths)
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SUPPORTED_TYPES_MACRO) \
    DECLARE_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SETTING_SKIP_TRAIT, 0, SUPPORTED_TYPES_MACRO)

/// Generate traits with support for custom (user-defined) settings
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS_ALLOW_CUSTOM_SETTINGS(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SUPPORTED_TYPES_MACRO) \
    DECLARE_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SETTING_SKIP_TRAIT, 1, SUPPORTED_TYPES_MACRO)

/// Generate traits with support for settings that have config file paths
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS_WITH_PATH(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, SUPPORTED_TYPES_MACRO) \
    DECLARE_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, 0, SUPPORTED_TYPES_MACRO)

/// Generate traits with both custom settings and path support
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS_WITH_PATH_ALLOW_CUSTOM_SETTINGS(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, SUPPORTED_TYPES_MACRO) \
    DECLARE_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, 1, SUPPORTED_TYPES_MACRO)


// ----------------------------------------------------------------------------
// DECLARE_SETTINGS_TRAITS_COMMON - The actual implementation
// ----------------------------------------------------------------------------

/** This macro generates a complete Traits struct with:
  *
  * 1. Constexpr layout computation: groups settings by type into contiguous arrays
  *    for minimal padding and efficient bulk copy.
  *
  * 2. Data struct: Contains typed arrays (e.g., Bool_[], UInt64_[]) sized by the
  *    constexpr layout, with a constructor that initializes default values.
  *
  * 3. Accessor class: Provides runtime reflection capabilities
  *    - Maps setting names to indices
  *    - Provides generic get/set via Field interface
  *    - Stores metadata (description, type, default value, flags)
  *    - Singleton pattern for efficiency
  *
  * PARAMETERS:
  * - SETTINGS_TRAITS_NAME: Name of the generated traits struct
  * - LIST_OF_SETTINGS_WITHOUT_PATH_MACRO: Macro that expands to DECLARE() calls
  * - LIST_OF_SETTINGS_WITH_PATH_MACRO: Macro for settings with config paths
  * - ALLOW_CUSTOM_SETTINGS: 0 or 1, enables user-defined settings
  * - SUPPORTED_TYPES_MACRO: X-macro listing all SettingField types used, e.g. M(Bool) M(UInt64)
  */
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS_COMMON( \
    SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_WITHOUT_PATH_MACRO, LIST_OF_SETTINGS_WITH_PATH_MACRO, \
    ALLOW_CUSTOM_SETTINGS, SUPPORTED_TYPES_MACRO) \
    /* Constexpr typed-array layout: groups settings by SettingField type into contiguous */ \
    /* arrays (e.g. Bool_[], UInt64_[]) so that all fields of the same type are adjacent. */ \
    /* This avoids padding between differently-sized types and enables bulk memcpy for */ \
    /* trivially-copyable types in the copy constructor. The layout (array sizes and */ \
    /* per-setting indices) is computed at compile time from the settings list, replacing */ \
    /* what would otherwise require an external code-generation step. */ \
    /* Helpers live in a per-traits namespace so each settings .cpp gets its own qualified */ \
    /* names (e.g. `SettingsTraits_detail::SettingTypeTag` vs `MergeTreeSettingsTraits_detail::`). */ \
    /* Putting them at namespace scope under fixed names would be an ODR violation: every .cpp */ \
    /* redefines them with different contents under the same `DB::SettingTypeTag`. Nesting */ \
    /* inside Traits directly hits constexpr-evaluation issues because in-class member function */ \
    /* bodies and default-member-initializers of nested types are deferred. */ \
    namespace SETTINGS_TRAITS_NAME##Detail \
    { \
        enum class SettingTypeTag : uint8_t \
        { \
            SUPPORTED_TYPES_MACRO(SETTINGS_TRAITS_NAME, SETTING_DECLARE_TYPE_TAG_) \
            NUM_TYPES \
        }; \
        enum class SettingID : size_t \
        { \
            LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(SETTING_DECLARE_ID_, SETTING_DECLARE_ID_) \
            LIST_OF_SETTINGS_WITH_PATH_MACRO(SETTING_DECLARE_ID_, SETTING_DECLARE_ID_) \
            NUM_SETTINGS \
        }; \
        struct SettingsLayout \
        { \
            size_t type_counts[static_cast<size_t>(SettingTypeTag::NUM_TYPES)] = {}; \
            size_t local_index[static_cast<size_t>(SettingID::NUM_SETTINGS)] = {}; \
        }; \
        constexpr SettingTypeTag setting_type_tags[] = { \
            LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(SETTING_TAG_ARRAY_ENTRY_, SETTING_TAG_ARRAY_ENTRY_) \
            LIST_OF_SETTINGS_WITH_PATH_MACRO(SETTING_TAG_ARRAY_ENTRY_, SETTING_TAG_ARRAY_ENTRY_) \
        }; \
        constexpr SettingsLayout computeSettingsLayout() \
        { \
            SettingsLayout layout; \
            for (size_t i = 0; i < static_cast<size_t>(SettingID::NUM_SETTINGS); ++i) \
            { \
                size_t & type_count = layout.type_counts[static_cast<size_t>(setting_type_tags[i])]; \
                layout.local_index[i] = type_count; \
                ++type_count; \
            } \
            return layout; \
        } \
        constexpr SettingsLayout settings_layout = computeSettingsLayout(); \
    } \
    \
    struct SETTINGS_TRAITS_NAME \
    { \
        using SettingTypeTag_ = SETTINGS_TRAITS_NAME##Detail::SettingTypeTag; \
        using SettingID_ = SETTINGS_TRAITS_NAME##Detail::SettingID; \
        static constexpr auto & settings_layout_ = SETTINGS_TRAITS_NAME##Detail::settings_layout; \
        \
        /* Data struct: typed arrays sized by the constexpr layout */ \
        struct Data \
        { \
            SUPPORTED_TYPES_MACRO(SETTINGS_TRAITS_NAME, SETTING_DECLARE_DATA_ARRAY_) \
            /* Default ctor: typed copy from `Accessor::instance().default_data`. The per-setting */ \
            /* init lives in the private tag ctor below and runs only when the singleton's */ \
            /* `default_data` member is initialized for the first time. */ \
            Data(); \
            Data(const Data &) = default; \
            Data(Data &&) = default; \
            Data & operator=(const Data &) = default; \
            Data & operator=(Data &&) = default; \
            \
            /* Tag for the per-setting init constructor. Used only by `Accessor::default_data` */ \
            /* during singleton construction; every other `Data()` call is a typed copy from */ \
            /* that singleton. The tag has an explicit default ctor so callers can't synthesize */ \
            /* it accidentally with `{}`. */ \
            struct DefaultInitTag { explicit DefaultInitTag() = default; }; \
            explicit Data(DefaultInitTag); \
        }; \
        \
        DECLARE_SETTINGS_TRAITS_BODY_(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_WITHOUT_PATH_MACRO, LIST_OF_SETTINGS_WITH_PATH_MACRO, ALLOW_CUSTOM_SETTINGS) \
    };

/// Shared body for settings traits — everything after the Data definition.
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_TRAITS_BODY_( \
    SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_WITHOUT_PATH_MACRO, LIST_OF_SETTINGS_WITH_PATH_MACRO, ALLOW_CUSTOM_SETTINGS) \
        /** Accessor: Provides runtime reflection and metadata access */ \
        class Accessor \
        { \
        public: \
            /** Get the singleton instance (initialized once at first access) */ \
            static const Accessor & instance(); \
            \
            /** Get total number of settings */ \
            size_t size() const { return field_infos.size(); } \
            \
            /** Find setting index by name. Returns -1 if not found. */ \
            size_t find(std::string_view name) const; \
            \
            /** Find setting index by its byte offset within Data (as stored in SettingIndex). Returns -1 if not found. */ \
            size_t findByOffset(size_t data_offset) const; \
            \
            /* Metadata accessors (by index) */ \
            const String & getName(size_t index) const { return field_infos[index].name; } \
            std::string_view getPath(size_t index) const { return field_infos[index].path; } \
            std::string_view getTypeName(size_t index) const { return field_infos[index].type; } \
            std::string_view getDescription(size_t index) const { return field_infos[index].description; } \
            bool isImportant(size_t index) const { return field_infos[index].flags & BaseSettingsHelpers::Flags::IMPORTANT; } \
            bool isHotReload(size_t index) const { return field_infos[index].flags & BaseSettingsHelpers::Flags::HOT_RELOAD; } \
            bool isFeatureGate(size_t index) const { return field_infos[index].flags & BaseSettingsHelpers::Flags::FEATURE_GATE; } \
            bool affectsClient(size_t index) const { return field_infos[index].flags & BaseSettingsHelpers::Flags::AFFECTS_CLIENT; } \
            bool isDatabaseAndTableSetting(size_t index) const \
            { \
                return field_infos[index].flags & BaseSettingsHelpers::Flags::DATABASE_AND_TABLE_SETTING; \
            } \
            SettingsTierType getTier(size_t index) const { return BaseSettingsHelpers::getTier(field_infos[index].flags); } \
            \
            /* Value conversion utilities — use type-level ops (no Data instance needed) */ \
            Field castValueUtil(size_t index, const Field & value) const \
            { \
                return field_infos[index].ops->cast_value(value); \
            } \
            String valueToStringUtil(size_t index, const Field & value) const \
            { \
                return field_infos[index].ops->value_to_string(value); \
            } \
            Field stringToValueUtil(size_t index, const String & str) const \
            { \
                return field_infos[index].ops->string_to_value(str); \
            } \
            \
            /* Direct data access (by index) */ \
            static void * settingPtr(Data & data, size_t offset) \
            { \
                return reinterpret_cast<char *>(&data) + offset; \
            } \
            static const void * settingPtr(const Data & data, size_t offset) \
            { \
                return reinterpret_cast<const char *>(&data) + offset; \
            } \
            void setValue(Data & data, size_t index, const Field & value) const \
            { \
                const auto & fi = field_infos[index]; \
                fi.ops->assign_from_field(settingPtr(data, fi.data_offset), value); \
            } \
            Field getValue(const Data & data, size_t index) const \
            { \
                const auto & fi = field_infos[index]; \
                return fi.ops->to_field(settingPtr(data, fi.data_offset)); \
            } \
            void setValueString(Data & data, size_t index, const String & str) const \
            { \
                const auto & fi = field_infos[index]; \
                fi.ops->parse_from_string(settingPtr(data, fi.data_offset), str); \
            } \
            String getValueString(const Data & data, size_t index) const \
            { \
                const auto & fi = field_infos[index]; \
                return fi.ops->to_string(settingPtr(data, fi.data_offset)); \
            } \
            bool isValueChanged(const Data & data, size_t index) const \
            { \
                return *static_cast<const bool *>(settingPtr(data, field_infos[index].changed_offset)); \
            } \
            void setValueChanged(Data & data, size_t index, bool changed) const \
            { \
                *static_cast<bool *>(settingPtr(data, field_infos[index].changed_offset)) = changed; \
            } \
            void resetValueToDefault(Data & data, size_t index) const \
            { \
                /* Typed copy from the canonical default-constructed Data, dispatched per type via */ \
                /* SettingFieldOps::typed_copy. Avoids a Field round-trip for types whose */ \
                /* `operator Field` is non-invertible (e.g. `SettingFieldMaxThreads`, issue #103120). */ \
                const auto & fi = field_infos[index]; \
                fi.ops->typed_copy(settingPtr(data, fi.data_offset), settingPtr(default_data, fi.data_offset)); \
            } \
            \
            /* Binary serialization (by index) */ \
            void writeBinary(const Data & data, size_t index, WriteBuffer & out) const \
            { \
                const auto & fi = field_infos[index]; \
                if (!fi.ops->write_binary) \
                    BaseSettingsHelpers::throwNoBinarySerialization(fi.name, fi.type); \
                fi.ops->write_binary(settingPtr(data, fi.data_offset), out); \
            } \
            void readBinary(Data & data, size_t index, ReadBuffer & in) const \
            { \
                const auto & fi = field_infos[index]; \
                if (!fi.ops->read_binary) \
                    BaseSettingsHelpers::throwNoBinarySerialization(fi.name, fi.type); \
                fi.ops->read_binary(settingPtr(data, fi.data_offset), in); \
            } \
            \
            /* Default value as string, read from the canonical default-constructed Data. */ \
            String getDefaultValueString(size_t index) const \
            { \
                const auto & fi = field_infos[index]; \
                return fi.ops->to_string(settingPtr(default_data, fi.data_offset)); \
            } \
            \
            /* Canonical default-constructed Data instance. The public `Data()` constructor */ \
            /* copies from this so each fresh Settings construction is a typed copy rather than */ \
            /* a full per-setting init. */ \
            const Data & getDefaultData() const { return default_data; } \
            \
        private: \
            Accessor(); \
            \
            /** Metadata for one setting */ \
            struct FieldInfo \
            { \
                String name; \
                const std::string_view path; \
                const std::string_view type; \
                const std::string_view description; \
                const UInt64 flags; \
                const SettingFieldOps * ops;                    /* Type-erased ops, shared per type */ \
                size_t data_offset;                             /* Byte offset within Data struct */ \
                size_t changed_offset;                          /* Byte offset of the `changed` flag within Data */ \
            }; \
            \
            VectorWithMemoryTracking<FieldInfo> field_infos;                        /* Metadata for all settings */ \
            UnorderedMapWithMemoryTracking<std::string_view, size_t> name_to_index_map; /* Fast name -> index lookup */ \
            UnorderedMapWithMemoryTracking<size_t, size_t> offset_to_index_map; /* Fast data offset -> index lookup */ \
            /* Canonical default-constructed instance. Used to reset individual settings to their */ \
            /* declared defaults via a typed copy (see resetValueToDefault) and to read the default */ \
            /* string representation (see getDefaultValueString). Initialized once via the tag */ \
            /* ctor; the public `Data()` then becomes a typed copy from this member. */ \
            Data default_data{typename Data::DefaultInitTag{}}; \
        }; \
        \
        /** Whether this traits allows custom settings */ \
        static constexpr bool allow_custom_settings = ALLOW_CUSTOM_SETTINGS; \
        \
        /** Map of aliases to actual setting names. Built on first use rather than by a static initializer */ \
        /** in every translation unit that defines a settings traits. */ \
        static const AliasMap & aliasesToSettings() \
        { \
            static const AliasMap aliases_to_settings \
                = {LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(SETTING_SKIP_TRAIT, DECLARE_SETTINGS_WITH_ALIAS_TRAITS_) \
                       LIST_OF_SETTINGS_WITH_PATH_MACRO(SETTING_SKIP_TRAIT, DECLARE_SETTINGS_WITH_ALIAS_TRAITS_)}; \
            return aliases_to_settings; \
        } \
        \
        /** Reverse map: setting name -> list of aliases */ \
        using SettingsToAliasesMap = UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<std::string_view>>; \
        static inline const SettingsToAliasesMap & settingsToAliases() \
        { \
            static SettingsToAliasesMap setting_to_aliases_mapping = [] \
            { \
                UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<std::string_view>> map; \
                for (const auto & [alias, destination] : aliasesToSettings()) \
                    map[destination].push_back(alias); \
                return map; \
            }(); \
            return setting_to_aliases_mapping; \
        } \
        \
        /** Resolve alias to actual setting name */ \
        static std::string_view resolveName(std::string_view name) \
        { \
            if (auto it = aliasesToSettings().find(name); it != aliasesToSettings().end()) \
                return it->second; \
            return name; \
        }


/// Constant description of one setting. IMPLEMENT_SETTINGS_TRAITS_COMMON emits one entry per setting
/// into a static table that the Accessor copies into its FieldInfo vector, so the per-setting part of
/// the generated code is data, not a sequence of inlined `emplace_back` calls in one huge function.
/// The strings of the entries (name, path, type, description) are kept apart, in one char array: pointers in
/// constant data are patched at every start of the position-independent binary.
struct SettingFieldInfoInit
{
    UInt32 string_sizes[4];
    UInt64 flags;
    const SettingFieldOps & (*ops)();
    size_t data_offset;
};


/// Skip this setting in the macro expansion (used for selective application)
/// NOLINTNEXTLINE
#define SETTING_SKIP_TRAIT(...)

/// Settings serialized with `BaseSettings::writeChangedBinary` must have only types with binary serialization.
/// Expand the list of such settings with this macro for both arguments: LIST_OF_SETTINGS(ASSERT_..., ASSERT_...).
/// NOLINTNEXTLINE
#define ASSERT_SETTING_SUPPORTS_BINARY_SERIALIZATION(TYPE, NAME, ...) \
    static_assert( \
        SettingFieldWithBinarySerialization<SettingField##TYPE>, \
        "Setting `" #NAME "` is serialized with `writeChangedBinary`, so its type must implement `writeBinary` and `readBinary`");


/// Generates one or two alias mapping entries. The arguments after ALIAS are the change history of the setting.
/// NOLINTNEXTLINE
#define DECLARE_SETTINGS_WITH_ALIAS_TRAITS_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ALIAS, ...) \
    SETTING_ALIAS_ENTRIES_(NAME, ALIAS)

/// `ALIAS` is expanded before this is called, so `SETTING_ALIASES(a, b)` arrives as two arguments.
/// NOLINTNEXTLINE
#define SETTING_ALIAS_ENTRIES_(NAME, ...) SETTING_ALIAS_ENTRIES_IMPL_(NAME, __VA_ARGS__)
/// NOLINTNEXTLINE
#define SETTING_ALIAS_ENTRIES_IMPL_(NAME, ALIAS, ...) \
    { #ALIAS, #NAME }, \
    __VA_OPT__({ #__VA_ARGS__, #NAME },)

/// The ALIAS argument of `DECLARE_WITH_ALIAS` for a setting with two aliases.
/// NOLINTNEXTLINE
#define SETTING_ALIASES(...) __VA_ARGS__

/// Implement the full settings infrastructure for a settings class.
/// Generates: Impl struct, Data constructor, Accessor singleton, and
/// namespace SETTING_NAMESPACE { NAME ... } extern variables.
///
/// Usage: IMPLEMENT_SETTINGS_TRAITS(MemorySettingsTraits, MEMORY_SETTINGS, MemorySettings, MemorySetting)
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, CLASS_NAME, SETTING_NAMESPACE) \
    struct CLASS_NAME##Impl : public BaseSettings<SETTINGS_TRAITS_NAME> {}; \
    IMPLEMENT_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SETTING_SKIP_TRAIT) \
    IMPLEMENT_SETTINGS_EXTERN_(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, CLASS_NAME, SETTING_NAMESPACE)

/// For Impl types that have extra methods (sanityCheck, loadFromConfig, etc.)
/// and must be defined manually before this macro.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_CUSTOM_IMPL(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, CLASS_NAME, SETTING_NAMESPACE) \
    IMPLEMENT_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, SETTING_SKIP_TRAIT) \
    IMPLEMENT_SETTINGS_EXTERN_(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, CLASS_NAME, SETTING_NAMESPACE)

/// For settings with config file paths (ServerSettings) that need a custom Impl.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_CUSTOM_IMPL(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, CLASS_NAME, SETTING_NAMESPACE) \
    IMPLEMENT_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH) \
    IMPLEMENT_SETTINGS_EXTERN_WITH_PATH_(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, CLASS_NAME, SETTING_NAMESPACE)

/// Generates the extern SettingIndex variables inside namespace SETTING_NAMESPACE.
/// Owner_ and Traits_ are `using` aliases so that SETTING_EXTERN_ENTRY_ (a global #define)
/// can reference the per-traits types without knowing the traits name directly.
/// SettingIndex offsets are relative to `Traits::Data` so `BaseSettings::operator[]` can do
/// the derived-to-base conversion on a real `this` and avoid any forged-pointer arithmetic.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_EXTERN_(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_MACRO, CLASS_NAME, SETTING_NAMESPACE) \
    _Pragma("clang diagnostic push") \
    _Pragma("clang diagnostic ignored \"-Winvalid-offsetof\"") \
    struct CLASS_NAME; /* forward declaration for SettingIndex owner tag */ \
    /* Bind the traits to its owning class so `BaseSettings<Traits>::operator[]` rejects */ \
    /* SettingIndex values from a different settings class at compile time. */ \
    template <> struct SettingsOwner<SETTINGS_TRAITS_NAME> { using type = CLASS_NAME; }; \
    namespace SETTING_NAMESPACE \
    { \
        using Owner_ = CLASS_NAME; \
        using Traits_ = SETTINGS_TRAITS_NAME; \
        LIST_OF_SETTINGS_MACRO(SETTING_EXTERN_ENTRY_, SETTING_EXTERN_ENTRY_) \
    } \
    _Pragma("clang diagnostic pop")

/// Same as IMPLEMENT_SETTINGS_EXTERN_ but iterates both path and non-path lists.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_EXTERN_WITH_PATH_(SETTINGS_TRAITS_NAME, LIST_NO_PATH, LIST_WITH_PATH, CLASS_NAME, SETTING_NAMESPACE) \
    _Pragma("clang diagnostic push") \
    _Pragma("clang diagnostic ignored \"-Winvalid-offsetof\"") \
    struct CLASS_NAME; /* forward declaration for SettingIndex owner tag */ \
    /* Bind the traits to its owning class so `BaseSettings<Traits>::operator[]` rejects */ \
    /* SettingIndex values from a different settings class at compile time. */ \
    template <> struct SettingsOwner<SETTINGS_TRAITS_NAME> { using type = CLASS_NAME; }; \
    namespace SETTING_NAMESPACE \
    { \
        using Owner_ = CLASS_NAME; \
        using Traits_ = SETTINGS_TRAITS_NAME; \
        LIST_NO_PATH(SETTING_EXTERN_ENTRY_, SETTING_EXTERN_ENTRY_) \
        LIST_WITH_PATH(SETTING_EXTERN_ENTRY_, SETTING_EXTERN_ENTRY_) \
    } \
    _Pragma("clang diagnostic pop")


/** This macro implements:
  * 1. Data::Data() constructor — initializes all settings to their defaults
  * 2. Accessor::instance() — Singleton accessor, initialized lazily on first access
  * 3. Accessor::Accessor() — Private constructor
  * 4. Accessor::find() — Name lookup function
  * 5. Explicit template instantiation of BaseSettings<SETTINGS_TRAITS_NAME>
  */
    /// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_COMMON(SETTINGS_TRAITS_NAME, LIST_OF_SETTINGS_WITHOUT_PATH_MACRO, LIST_OF_SETTINGS_WITH_PATH_MACRO) \
    /* Per-setting init: invoked once via the singleton's `default_data` member. */ \
    /* The Traits_ alias lets helper macros reference the enclosing traits. */ \
    SETTINGS_TRAITS_NAME::Data::Data(DefaultInitTag) \
    { \
        using Traits_ = SETTINGS_TRAITS_NAME; \
        LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(SETTING_INIT_DEFAULT_, SETTING_INIT_DEFAULT_) \
        LIST_OF_SETTINGS_WITH_PATH_MACRO(SETTING_INIT_DEFAULT_, SETTING_INIT_DEFAULT_) \
    } \
    \
    /* Public default ctor: typed copy from the singleton's canonical default Data. */ \
    SETTINGS_TRAITS_NAME::Data::Data() : Data(SETTINGS_TRAITS_NAME::Accessor::instance().getDefaultData()) {} \
    \
    const SETTINGS_TRAITS_NAME::Accessor & SETTINGS_TRAITS_NAME::Accessor::instance() \
    { \
        using Traits_ = SETTINGS_TRAITS_NAME; \
        using Data = Traits_::Data; \
        /* Singleton pattern: initialize once, return same instance */ \
        static const Accessor the_instance = [] \
        { \
            /* Lives as long as the process, not the query that first needs it */ \
            ServerOwnedMemoryScope not_charged_to_the_query; \
            [[maybe_unused]] constexpr int IMPORTANT = 0x01; \
            [[maybe_unused]] constexpr int AFFECTS_CLIENT = 0x20; \
            [[maybe_unused]] constexpr int DATABASE_AND_TABLE_SETTING = 0x40; \
            [[maybe_unused]] constexpr int HOT_RELOAD = 0x80; \
            [[maybe_unused]] constexpr int FEATURE_GATE = 0x100; \
            /* offsetof on non-standard-layout types is well-defined in Clang */ \
            _Pragma("clang diagnostic push") \
            _Pragma("clang diagnostic ignored \"-Winvalid-offsetof\"") \
            _Pragma("clang diagnostic ignored \"-Woverlength-strings\"") \
            /* One constant entry per setting, emitted as data */ \
            static constexpr std::initializer_list<SettingFieldInfoInit> field_info_inits = { \
                LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(IMPLEMENT_SETTINGS_TRAITS_, IMPLEMENT_SETTINGS_TRAITS_) \
                LIST_OF_SETTINGS_WITH_PATH_MACRO(IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_, IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_) \
            }; \
            /* Four zero-terminated strings per entry of field_info_inits, in the same order */ \
            static constexpr char field_info_strings[] = \
                LIST_OF_SETTINGS_WITHOUT_PATH_MACRO(IMPLEMENT_SETTINGS_TRAITS_STRINGS_, IMPLEMENT_SETTINGS_TRAITS_STRINGS_) \
                LIST_OF_SETTINGS_WITH_PATH_MACRO(IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_STRINGS_, IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_STRINGS_) \
                ""; \
            _Pragma("clang diagnostic pop") \
            Accessor res; \
            /* Populate field_infos with one entry per setting */ \
            res.field_infos.reserve(field_info_inits.size()); \
            const char * strings = field_info_strings; \
            for (const auto & init : field_info_inits) \
            { \
                const SettingFieldOps & ops = init.ops(); \
                std::string_view fields[4]; \
                for (size_t i = 0; i < 4; ++i) \
                { \
                    fields[i] = std::string_view(strings, init.string_sizes[i]); \
                    strings += init.string_sizes[i] + 1; \
                } \
                const auto & [name, path, type, description] = fields; \
                res.field_infos.push_back(FieldInfo{ \
                    String(name), path, type, description, init.flags, &ops, init.data_offset, \
                    init.data_offset + ops.changed_offset}); \
            } \
            chassert(strings == field_info_strings + sizeof(field_info_strings) - 1); \
            /* Build name -> index and data offset -> index maps for fast lookups */ \
            for (size_t i = 0, size = res.field_infos.size(); i < size; ++i) \
            { \
                const auto & info = res.field_infos[i]; \
                res.name_to_index_map.emplace(info.name, i); \
                res.offset_to_index_map.emplace(info.data_offset, i); \
            } \
            return res; \
        }(); \
        return the_instance; \
    } \
    \
    SETTINGS_TRAITS_NAME::Accessor::Accessor() {} \
    \
    size_t SETTINGS_TRAITS_NAME::Accessor::find(std::string_view name) const \
    { \
        auto it = name_to_index_map.find(name); \
        if (it != name_to_index_map.end()) \
            return it->second; \
        return static_cast<size_t>(-1); \
    } \
    \
    size_t SETTINGS_TRAITS_NAME::Accessor::findByOffset(size_t data_offset) const \
    { \
        auto it = offset_to_index_map.find(data_offset); \
        if (it != offset_to_index_map.end()) \
            return it->second; \
        return static_cast<size_t>(-1); \
    } \


/// Generate a FieldInfo entry for a setting without a config path.
/// Uses typed-array offsets from the constexpr layout.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    SettingFieldInfoInit{ \
        {sizeof(#NAME) - 1, 0, sizeof(#TYPE) - 1, sizeof(DESCRIPTION) - 1}, \
        static_cast<UInt64>(FLAGS), \
        &settingFieldOps<SettingField##TYPE>, \
        offsetof(Data, TYPE##_) + Traits_::settings_layout_.local_index[static_cast<size_t>(Traits_::SettingID_::NAME)] * sizeof(SettingField##TYPE), \
    },

/// Generate a FieldInfo entry for a setting with a config file path
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, PATH, ...) \
    SettingFieldInfoInit{ \
        {sizeof(#NAME) - 1, sizeof(PATH) - 1, sizeof(#TYPE) - 1, sizeof(DESCRIPTION) - 1}, \
        static_cast<UInt64>(FLAGS), \
        &settingFieldOps<SettingField##TYPE>, \
        offsetof(Data, TYPE##_) + Traits_::settings_layout_.local_index[static_cast<size_t>(Traits_::SettingID_::NAME)] * sizeof(SettingField##TYPE), \
    },

/// The strings of the entries above, for `field_info_strings`.
/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_STRINGS_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) #NAME "\0" "\0" #TYPE "\0" DESCRIPTION "\0"

/// NOLINTNEXTLINE
#define IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_STRINGS_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, PATH, ...) #NAME "\0" PATH "\0" #TYPE "\0" DESCRIPTION "\0"
}
