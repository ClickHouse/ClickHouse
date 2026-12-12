#include "config.h"

#include <Databases/DatabaseFactory.h>
#include <Databases/registerDatabases.h>


namespace DB
{

void registerDatabaseAtomic(DatabaseFactory & factory);
void registerDatabaseOrdinary(DatabaseFactory & factory);
void registerDatabaseDictionary(DatabaseFactory & factory);
void registerDatabaseMemory(DatabaseFactory & factory);
void registerDatabaseFilesystem(DatabaseFactory & factory);
void registerDatabaseURL(DatabaseFactory & factory);
void registerDatabaseReplicated(DatabaseFactory & factory);
#if CLICKHOUSE_CLOUD
void registerDatabaseShared(DatabaseFactory & factory);
#endif

#if USE_MYSQL
void registerDatabaseMySQL(DatabaseFactory & factory);
void registerDatabaseMaterializedMySQL(DatabaseFactory & factory);
#endif

#if USE_LIBPQXX
void registerDatabasePostgreSQL(DatabaseFactory & factory);

void registerDatabaseMaterializedPostgreSQL(DatabaseFactory & factory);
#endif

#if USE_SQLITE
void registerDatabaseSQLite(DatabaseFactory & factory);
#endif

#if USE_AWS_S3
void registerDatabaseS3(DatabaseFactory & factory);
#endif

#if USE_HDFS
void registerDatabaseHDFS(DatabaseFactory & factory);
#endif

#if USE_AVRO && USE_PARQUET
void registerDatabaseDataLake(DatabaseFactory & factory);
#endif

void registerDatabaseBackup(DatabaseFactory & factory);

void registerDatabaseRemote(DatabaseFactory & factory);
void registerDatabaseOverlay(DatabaseFactory & factory);
void registerDatabaseCluster(DatabaseFactory & factory);

void registerDatabases()
{
    auto & factory = DatabaseFactory::instance();
    registerDatabaseAtomic(factory);
    registerDatabaseOrdinary(factory);
    registerDatabaseDictionary(factory);
    registerDatabaseMemory(factory);
    registerDatabaseFilesystem(factory);
    registerDatabaseURL(factory);
    registerDatabaseReplicated(factory);
    registerDatabaseRemote(factory);
    registerDatabaseOverlay(factory);
    registerDatabaseCluster(factory);
#if CLICKHOUSE_CLOUD
    registerDatabaseShared(factory);
#endif

#if USE_MYSQL
    registerDatabaseMySQL(factory);
    registerDatabaseMaterializedMySQL(factory);
#endif

#if USE_LIBPQXX
    registerDatabasePostgreSQL(factory);
    registerDatabaseMaterializedPostgreSQL(factory);
#endif

#if USE_SQLITE
    registerDatabaseSQLite(factory);
#endif

#if USE_AWS_S3
    registerDatabaseS3(factory);
#endif

#if USE_HDFS
    registerDatabaseHDFS(factory);
#endif

#if USE_AVRO && USE_PARQUET
    registerDatabaseDataLake(factory);
#endif

    registerDatabaseBackup(factory);
}
}
