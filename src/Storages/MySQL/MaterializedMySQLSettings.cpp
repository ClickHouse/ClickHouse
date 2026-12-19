#include <Storages/MySQL/MaterializedMySQLSettings.h>

#if USE_MYSQL

#include <Common/SetWithMemoryTracking.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_SETTING;
}

#define LIST_OF_MATERIALIZED_MYSQL_SETTINGS(DECLARE, ALIAS) \
    DECLARE(String, materialized_mysql_tables_list, "", \
        "A comma-separated list of the tables of the MySQL database which are replicated. " \
        "If it is empty, all the tables are replicated, including the ones which are created later.", 0) \
    DECLARE(String, materialized_mysql_exclude_tables_list, "", \
        "A comma-separated list of the tables of the MySQL database which are not replicated.", 0) \
    DECLARE(UInt64, materialized_mysql_max_rows_in_buffer, 1048576, \
        "The number of the rows from the binary log which are collected in memory for all the tables of the database " \
        "before they are written to the tables. A transaction which is larger than this is written to the tables in parts, " \
        "before it is read to its end, so its prefix can be seen in the tables before the rest of it; an XA transaction is " \
        "always written as a whole.", 0) \
    DECLARE(UInt64, materialized_mysql_max_bytes_in_buffer, 268435456, \
        "The size of the rows from the binary log which are collected in memory for all the tables of the database " \
        "before they are written to the tables. A transaction which is larger than this is written to the tables in parts, " \
        "before it is read to its end, so its prefix can be seen in the tables before the rest of it; an XA transaction is " \
        "always written as a whole.", 0) \
    DECLARE(UInt64, materialized_mysql_flush_interval_ms, 1000, \
        "The time for which the rows from the binary log are collected in memory before they are written to the tables.", 0) \
    DECLARE(UInt64, materialized_mysql_server_id, 0, \
        "The identifier of a server (`server_id`) under which ClickHouse connects to MySQL as a replica. It has to differ " \
        "from the identifiers of MySQL and of all its other replicas. Zero means that it is derived from the UUID of the database " \
        "and of the ClickHouse server, so it differs on the servers of a cluster.", 0) \
    DECLARE(UInt64, materialized_mysql_connect_timeout, 10, \
        "The timeout of a connection to MySQL, in seconds.", 0) \
    DECLARE(UInt64, materialized_mysql_read_write_timeout, 300, \
        "The timeout of the reads and of the writes of the connections to MySQL which run queries, in seconds.", 0) \
    DECLARE(UInt64, materialized_mysql_backoff_min_ms, 200, \
        "The pause before the first attempt to connect to MySQL again after an error. It is doubled after every failed attempt.", 0) \
    DECLARE(UInt64, materialized_mysql_backoff_max_ms, 10000, \
        "The maximum pause between the attempts to connect to MySQL again after an error.", 0) \
    DECLARE(Bool, materialized_mysql_enable_compression, false, \
        "Use the compression of the MySQL protocol in the connections to MySQL.", 0) \

DECLARE_SETTINGS_TRAITS(MaterializedMySQLSettingsTraits, LIST_OF_MATERIALIZED_MYSQL_SETTINGS, MATERIALIZED_MYSQL_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(MaterializedMySQLSettingsTraits, LIST_OF_MATERIALIZED_MYSQL_SETTINGS, MaterializedMySQLSettings, MaterializedMySQLSetting)

MaterializedMySQLSettings::MaterializedMySQLSettings() : impl(std::make_unique<MaterializedMySQLSettingsImpl>())
{
}

MaterializedMySQLSettings::MaterializedMySQLSettings(const MaterializedMySQLSettings & settings)
    : impl(std::make_unique<MaterializedMySQLSettingsImpl>(*settings.impl))
{
}

MaterializedMySQLSettings::MaterializedMySQLSettings(MaterializedMySQLSettings && settings) noexcept = default;

MaterializedMySQLSettings::~MaterializedMySQLSettings() = default;

MATERIALIZED_MYSQL_SETTINGS_SUPPORTED_TYPES(MaterializedMySQLSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void MaterializedMySQLSettings::applyChange(const SettingChange & change)
{
    impl->applyChange(change);
}

bool MaterializedMySQLSettings::has(std::string_view name) const
{
    return impl->has(name);
}

void MaterializedMySQLSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (storage_def.settings)
    {
        try
        {
            impl->applyChanges(storage_def.settings->changes);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for database engine " + storage_def.engine->name);
            throw;
        }
    }
    else
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage_def.set(storage_def.settings, settings_ast);
    }
}

bool MaterializedMySQLSettings::hasBuiltin(std::string_view name)
{
    return MaterializedMySQLSettingsImpl::hasBuiltin(name);
}

NameSet parseMaterializedMySQLTablesList(const String & list)
{
    NameSet res;
    const char * pos = list.data();
    const char * end = pos + list.size();

    while (pos < end)
    {
        while (pos < end && (isWhitespaceASCII(*pos) || *pos == ','))
            ++pos;
        if (pos == end)
            break;

        String name;
        if (*pos == '`')
        {
            ++pos;
            bool closed = false;
            while (pos < end)
            {
                if (*pos == '`')
                {
                    if (pos + 1 < end && pos[1] == '`')
                    {
                        name += '`';
                        pos += 2;
                        continue;
                    }
                    ++pos;
                    closed = true;
                    break;
                }
                name += *pos;
                ++pos;
            }
            if (!closed)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unterminated quoted name in the list of tables: {}", list);
        }
        else
        {
            const char * begin = pos;
            while (pos < end && *pos != ',')
                ++pos;
            name.assign(begin, pos - begin);
            while (!name.empty() && isWhitespaceASCII(name.back()))
                name.pop_back();
        }

        if (name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty name in the list of tables: {}", list);
        res.insert(std::move(name));
    }

    return res;
}

String formatMaterializedMySQLTablesList(const NameSet & tables)
{
    /// In a stable order, so that the definition of the database does not depend on the order of a hash table.
    SetWithMemoryTracking<String> sorted(tables.begin(), tables.end());

    String res;
    for (const auto & name : sorted)
    {
        if (!res.empty())
            res += ',';
        res += backQuoteMySQL(name);
    }
    return res;
}

}

#endif
