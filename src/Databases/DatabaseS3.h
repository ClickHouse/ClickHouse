#pragma once

#include "config.h"

#if USE_AWS_S3

#include <mutex>
#include <Common/SecretString.h>
#include <Databases/IDatabase.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>

namespace DB
{

class Context;

/**
  * DatabaseS3 provides access to data stored in S3.
  * Uses TableFunctionS3 to implicitly load file when a user requests the table,
  * and provides read-only access to the data in the file.
  * Tables are cached inside the database for quick access.
  */
class DatabaseS3 : public IDatabase, protected WithContext
{
public:
    struct Configuration
    {
        std::string url_prefix;

        bool no_sign_request = false;

        /// Opt in (via a named collection) to the server's ambient credentials. Subject to the user-query
        /// credential restriction, like the underlying `s3` table function it is flattened into.
        bool use_environment_credentials = false;

        std::optional<std::string> access_key_id;
        std::optional<SecretString> secret_access_key;
    };

    DatabaseS3(const String & name, const Configuration& config, ContextPtr context);

    String getEngineName() const override { return "S3"; }

    bool isTableExist(const String & name, ContextPtr context) const override;

    StoragePtr getTable(const String & name, ContextPtr context) const override;

    StoragePtr tryGetTable(const String & name, ContextPtr context) const override;

    // Contains only temporary tables
    bool shouldBeEmptyOnDetach() const override { return false; }

    bool empty() const override;

    bool isReadOnly() const override { return true; }

    void shutdown() override;

    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction &, const ContextPtr &) const override;
    DatabaseTablesIteratorPtr getTablesIterator(ContextPtr, const FilterByNameFunction &, bool) const override;

    static Configuration parseArguments(ASTs engine_args, ContextPtr context);

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);
    StoragePtr getTableImpl(const String & name, ContextPtr context) const;

    bool checkUrl(const std::string & url, ContextPtr context_, bool throw_on_error) const;

    std::string getFullUrl(const std::string & name) const;

    /// Whether a table name stays under the URL prefix. A database without a prefix, or in `clickhouse-local`, is not confined.
    bool isInsidePrefix(const std::string & name, ContextPtr context) const;

private:
    const Configuration config;

    LoggerPtr log;
};

}

#endif
