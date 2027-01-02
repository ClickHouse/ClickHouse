#pragma once

#include <Common/Exception.h>
#include <Common/NamePrompter.h>
#include <base/types.h>
#include <Poco/String.h>

#include <optional>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int AMBIGUOUS_IDENTIFIER;
}

/** If stored objects may have several names (aliases)
  * this interface may be helpful
  * template parameter is available as Value
  */
template <typename ValueType>
class IFactoryWithAliases : public IHints<2>
{
protected:
    using Value = ValueType;

    std::unordered_map<String, String> case_insensitive_name_mapping{};

public:
    /// Resolve an alias to the name its target was registered under, or return `name`
    /// unchanged when it is not an alias. Both alias maps are consulted, so a
    /// case-insensitive alias resolves through any spelling of it.
    [[nodiscard]] String getAliasToOrName(const String & name) const
    {
        if (aliases.contains(name))
            return aliases.at(name);
        if (String name_lowercase = Poco::toLower(name); case_insensitive_aliases.contains(name_lowercase))
            return case_insensitive_aliases.at(name_lowercase);
        return name;
    }

    /// For compatibility with SQL, it's possible to specify that certain function name is case insensitive.
    enum Case
    {
        Sensitive,
        Insensitive,
        /// Only for aliases: like Insensitive, but FunctionNameNormalizer keeps the alias in stored definitions.
        InsensitiveKeepName
    };

    /** Register additional name for value
      * real_name have to be already registered.
      */
    void registerAlias(const String & alias_name, const String & real_name, Case case_sensitiveness = Sensitive)
    {
        const auto & creator_map = getMap();
        const auto & case_insensitive_creator_map = getCaseInsensitiveMap();

        String real_name_lowercase = Poco::toLower(real_name);
        if (!creator_map.contains(real_name) && !case_insensitive_creator_map.contains(real_name_lowercase))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "{}: can't create alias '{}', the real name '{}' is not registered",
                getFactoryName(),
                alias_name,
                real_name);

        registerAliasUnchecked(alias_name, real_name, case_sensitiveness);
    }

    /// We need sure the real_name exactly exists when call the function directly.
    void registerAliasUnchecked(const String & alias_name, const String & real_name, Case case_sensitiveness = Sensitive)
    {
        String alias_name_lowercase = Poco::toLower(alias_name);
        const String factory_name = getFactoryName();

        if (case_sensitiveness != Sensitive)
        {
            if (!case_insensitive_aliases.emplace(alias_name_lowercase, real_name).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "{}: case insensitive alias name '{}' is not unique", factory_name, alias_name);
            if (case_sensitiveness == Insensitive)
                case_insensitive_name_mapping[alias_name_lowercase] = real_name;
        }

        if (!aliases.emplace(alias_name, real_name).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "{}: alias name '{}' is not unique", factory_name, alias_name);

        registerNameIgnoringCase(alias_name);
    }

    /// The registered spelling of a name or alias written in any case, or `nullopt` when nothing matches.
    /// Throws `AMBIGUOUS_IDENTIFIER` when the matching spellings belong to different objects (by `getAliasToOrName`).
    [[nodiscard]] std::optional<String> tryGetNameIgnoringCase(const String & name) const
    {
        auto it = lowercase_name_to_names.find(Poco::toLower(name));
        if (it == lowercase_name_to_names.end())
            return {};

        const std::vector<String> & names = it->second;
        const String target = getAliasToOrName(names.front());
        const String * registered_name = nullptr;
        for (const String & spelling : names)
        {
            if (getAliasToOrName(spelling) != target)
                throw Exception(ErrorCodes::AMBIGUOUS_IDENTIFIER,
                    "{}: the name '{}' ignoring case is ambiguous", getFactoryName(), name);
            if (!registered_name && getMap().contains(spelling))
                registered_name = &spelling;
        }

        return registered_name ? *registered_name : names.front();
    }


    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override
    {
        VectorWithMemoryTracking<String> result;
        auto getter = [](const auto & pair) { return pair.first; };
        std::transform(getMap().begin(), getMap().end(), std::back_inserter(result), getter);
        std::transform(aliases.begin(), aliases.end(), std::back_inserter(result), getter);
        return result;
    }

    [[nodiscard]] bool isCaseInsensitive(const String & name) const
    {
        String name_lowercase = Poco::toLower(name);
        return getCaseInsensitiveMap().contains(name_lowercase) || case_insensitive_aliases.contains(name_lowercase);
    }

    [[nodiscard]] const String & aliasTo(const String & name) const
    {
        if (auto it = aliases.find(name); it != aliases.end())
            return it->second;
        if (auto jt = case_insensitive_aliases.find(Poco::toLower(name)); jt != case_insensitive_aliases.end())
            return jt->second;

        throw Exception(ErrorCodes::LOGICAL_ERROR, "{}: name '{}' is not alias", getFactoryName(), name);
    }

    [[nodiscard]] bool isAlias(const String & name) const { return aliases.contains(name) || case_insensitive_aliases.contains(name); }

    [[nodiscard]] bool hasNameOrAlias(const String & name) const
    {
        return getMap().contains(name) || isAlias(name) || isCaseInsensitive(name);
    }

    /// Return the canonical name (the name used in registration) if it's different from `name`.
    [[nodiscard]] const String & getCanonicalNameIfAny(const String & name) const
    {
        auto it = case_insensitive_name_mapping.find(Poco::toLower(name));
        if (it != case_insensitive_name_mapping.end())
            return it->second;
        return name;  /// NOLINT(bugprone-return-const-ref-from-parameter)
    }

    ~IFactoryWithAliases() override = default;

protected:
    /// Record a registered name or alias so it can be looked up ignoring case. `FunctionFactory`,
    /// `AggregateFunctionFactory` and `WindowFunctionFactory` read it; `DataTypeFactory` and
    /// `TableFunctionFactory` fill it only with their aliases and never read it.
    void registerNameIgnoringCase(const String & name)
    {
        lowercase_name_to_names[Poco::toLower(name)].push_back(name);
    }

private:
    using InnerMap = std::unordered_map<String, Value>; // name -> creator
    using AliasMap = std::unordered_map<String, String>; // alias -> original name

    [[nodiscard]] virtual const InnerMap & getMap() const = 0;
    [[nodiscard]] virtual const InnerMap & getCaseInsensitiveMap() const = 0;
    [[nodiscard]] virtual String getFactoryName() const = 0;

    /// Alias map to data_types from previous two maps
    AliasMap aliases{};

    /// Case insensitive aliases
    AliasMap case_insensitive_aliases{};

    /// Lower-cased name -> the registered spellings (names and aliases) that lower-case to it.
    std::unordered_map<String, std::vector<String>> lowercase_name_to_names{};
};

}
