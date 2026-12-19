#include <Interpreters/SecretArgumentsRegistry.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Backups/BackupFactory.h>
#include <Common/HiddenSecret.h>
#include <Databases/DatabaseFactory.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Storages/StorageFactory.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Poco/String.h>

namespace DB
{

namespace
{

bool differsOnlyInCaseFromFunctionWithSecrets(const String & name)
{
    if (!TableFunctionFactory::instance().hasArgumentSecretsIgnoringCase(name)
        && !FunctionFactory::instance().hasArgumentSecretsIgnoringCase(name))
        return false;
    return !FunctionFactory::instance().has(name) && !AggregateFunctionFactory::instance().isAggregateFunctionName(name);
}

}

const SecretArgumentsRegistry & SecretArgumentsRegistry::instance()
{
    static const SecretArgumentsRegistry registry;
    return registry;
}

SecretArgumentsResult SecretArgumentsRegistry::find(ASTFunction::Kind kind, const AbstractFunction & function) const
{
    if (!function.hasArguments())
        return {};

    const String name = function.name();
    const SecretArgumentsSpec * spec = nullptr;
    /// Function arguments are expressions, where `=` is a comparison, and a backup locator reads its own
    /// arguments (positionals after named overrides included).
    bool generic_rules = true;
    switch (kind)
    {
        case ASTFunction::Kind::ORDINARY_FUNCTION:
            spec = TableFunctionFactory::instance().tryGetSecretArgumentsSpec(name);
            if (!spec)
            {
                spec = FunctionFactory::instance().tryGetSecretArgumentsSpec(name);
                generic_rules = false;
            }
            /// Every table function has a spec, so an unknown function has no secrets, unless it is one with secrets in the wrong case.
            if (!spec && !differsOnlyInCaseFromFunctionWithSecrets(name))
                return {};
            break;
        case ASTFunction::Kind::TABLE_FUNCTION:
            spec = TableFunctionFactory::instance().tryGetSecretArgumentsSpec(name);
            /// `unnest(...)` in `FROM` is desugared to `arrayJoin`, which takes no secrets.
            if (!spec && Poco::toLower(name) == "unnest")
                return {};
            break;
        case ASTFunction::Kind::TABLE_ENGINE:
            spec = StorageFactory::instance().tryGetSecretArgumentsSpec(name);
            break;
        case ASTFunction::Kind::DATABASE_ENGINE:
            spec = DatabaseFactory::instance().tryGetSecretArgumentsSpec(name);
            break;
        case ASTFunction::Kind::BACKUP_NAME:
            spec = BackupFactory::instance().tryGetSecretArgumentsSpec(name);
            generic_rules = false;
            break;
        case ASTFunction::Kind::WINDOW_FUNCTION:
        case ASTFunction::Kind::LAMBDA_FUNCTION:
        case ASTFunction::Kind::CODEC:
        case ASTFunction::Kind::STATISTICS:
            return {};
    }

    FunctionSecretArgumentsFinder finder(function);
    /// Not a registered engine or table function (a typo, one not compiled in, a parameterized view, whose `name = value`
    /// parameters keep their names), or a function name in the wrong case. The statement is logged before validation
    /// rejects it, so fail closed.
    if (!spec)
        finder.maskEveryArgument(/*keep_identifier_keys=*/ kind == ASTFunction::Kind::TABLE_FUNCTION);
    else
        finder.apply(*spec, generic_rules);
    /// No table function, engine, backup locator or function with secrets reads a parameter list `f(...)(...)`, so its
    /// values cannot be classified.
    finder.result.hide_parameters = true;
    return finder.result;
}

std::optional<String> SecretArgumentsRegistry::renderSecretSetting(const String & name, const Field & value) const
{
    /// Every engine is consulted whatever the engine of the statement (`ALTER TABLE t MODIFY SETTING` has none);
    /// the secret setting names are engine-prefixed, so they do not collide.
    for (const auto & [_, creator] : StorageFactory::instance().getAllStorages())
        if (auto it = creator.secret_arguments.secret_settings.find(name); it != creator.secret_arguments.secret_settings.end())
            return it->second(value);
    for (const auto & [_, creator] : DatabaseFactory::instance().getDatabaseEngines())
        if (auto it = creator.secret_arguments.secret_settings.find(name); it != creator.secret_arguments.secret_settings.end())
            return it->second(value);
    /// A table function takes a `SETTINGS` clause among its arguments (`iceberg(..., SETTINGS auth_header = '...')`).
    for (const auto & [_, data] : TableFunctionFactory::instance().getAllTableFunctions())
        if (auto it = data.secret_arguments.secret_settings.find(name); it != data.secret_arguments.secret_settings.end())
            return it->second(value);
    return {};
}

bool SecretArgumentsRegistry::maskDictionarySourceValue(const String & key, String & value) const
{
    /// A pair does not know the source it belongs to, so the keys of every source apply.
    for (const auto & [_, spec] : DictionarySourceFactory::instance().getSecretArgumentsSpecs())
    {
        if (std::ranges::contains(spec.secret_keys, key) || (spec.is_secret_source_key && spec.is_secret_source_key(key)))
        {
            value = HIDDEN_SECRET_LITERAL;
            return true;
        }
        if (auto it = spec.partial.find(key); it != spec.partial.end())
        {
            /// A value that is no string literal (an identifier, or an expression such as `concat(...)`) can carry
            /// the secret in pieces the masker cannot read: hide it whole.
            if (value.size() < 2 || value.front() != '\'' || value.back() != '\'')
            {
                value = HIDDEN_SECRET_LITERAL;
                return true;
            }
            if (it->second(value))
                return true;
        }
    }
    return false;
}

}
