#include <Storages/StorageFactory.h>
#include <Storages/registerStorages.h>

#include "config.h"

namespace DB
{

void registerStorageLog(StorageFactory & factory);
void registerStorageStripeLog(StorageFactory & factory);
void registerStorageMergeTree(StorageFactory & factory);
void registerStorageNull(StorageFactory & factory);
void registerStorageMerge(StorageFactory & factory);
void registerStorageBuffer(StorageFactory & factory);
void registerStorageDistributed(StorageFactory & factory);
void registerStorageRemote(StorageFactory & factory);
void registerStorageMemory(StorageFactory & factory);
void registerStorageQueryRunner(StorageFactory & factory);
void registerStorageFile(StorageFactory & factory);
void registerStorageURL(StorageFactory & factory);
void registerStorageDictionary(StorageFactory & factory);
void registerStorageSet(StorageFactory & factory);
void registerStorageJoin(StorageFactory & factory);
void registerStorageView(StorageFactory & factory);
void registerStorageObfuscate(StorageFactory & factory);
void registerStorageMaterializedView(StorageFactory & factory);
void registerStorageGenerateRandom(StorageFactory & factory);
void registerStorageExecutable(StorageFactory & factory);
void registerStorageLoop(StorageFactory & factory);
void registerStorageFuzzQuery(StorageFactory & factory);
void registerStorageTimeSeries(StorageFactory & factory);
void registerStorageElasticsearch(StorageFactory & factory);
void registerStorageMSSQL(StorageFactory & factory);
void registerStorageAlias(StorageFactory & factory);

#if USE_ARROWFLIGHT
void registerStorageArrowFlight(StorageFactory & factory);
#endif

#if USE_RAPIDJSON || USE_SIMDJSON
void registerStorageFuzzJSON(StorageFactory & factory);
#endif

#if USE_AWS_S3
void registerStorageS3(StorageFactory & factory);
void registerStorageHudi(StorageFactory & factory);
void registerStorageS3Queue(StorageFactory & factory);
#endif

#if USE_PARQUET && USE_DELTA_KERNEL_RS
void registerStorageDeltaLake(StorageFactory & factory);
#endif

#if USE_AVRO
void registerStorageIceberg(StorageFactory & factory);
void registerStoragePaimon(StorageFactory & factory);
#endif

#if USE_AZURE_BLOB_STORAGE
void registerStorageAzureQueue(StorageFactory & factory);
#endif

#if USE_HDFS
#  if USE_HIVE
void registerStorageHive(StorageFactory & factory);
#  endif
#endif

void registerStorageODBC(StorageFactory & factory);
void registerStorageJDBC(StorageFactory & factory);

#if USE_MYSQL
void registerStorageMySQL(StorageFactory & factory);
#endif

#if USE_MONGODB
void registerStorageMongoDB(StorageFactory & factory);
#endif
#if USE_YTSAURUS
void registerStorageYTsaurus(StorageFactory & factory);
#endif

void registerStorageRedis(StorageFactory & factory);
void registerStorageBigQuery(StorageFactory & factory);


#if USE_KAFKA
void registerStorageKafka(StorageFactory & factory);
#endif

#if USE_PULSAR
void registerStoragePulsar(StorageFactory & factory);
#endif

#if USE_RABBITMQ
void registerStorageRabbitMQ(StorageFactory & factory);
#endif

#if USE_NATS
void registerStorageNATS(StorageFactory & factory);
#endif

#if USE_ROCKSDB
void registerStorageEmbeddedRocksDB(StorageFactory & factory);
#endif

#if USE_MAXMINDDB
void registerStorageMMDB(StorageFactory & factory);
#endif

#if USE_LIBPQXX
void registerStoragePostgreSQL(StorageFactory & factory);
void registerStorageMaterializedPostgreSQL(StorageFactory & factory);
#endif

#if USE_FILELOG
void registerStorageFileLog(StorageFactory & factory);
#endif

#if USE_SQLITE
void registerStorageSQLite(StorageFactory & factory);
#endif

void registerStorageKeeperMap(StorageFactory & factory);

void registerStorageObjectStorage(StorageFactory & factory);

void registerStorageOracle(StorageFactory & factory);

void registerStorages()
{
    auto & factory = StorageFactory::instance();

    registerStorageLog(factory);
    registerStorageStripeLog(factory);
    registerStorageMergeTree(factory);
    registerStorageNull(factory);
    registerStorageMerge(factory);
    registerStorageBuffer(factory);
    registerStorageDistributed(factory);
    registerStorageRemote(factory);
    registerStorageMemory(factory);
    registerStorageQueryRunner(factory);
    registerStorageFile(factory);
    registerStorageURL(factory);
    registerStorageDictionary(factory);
    registerStorageSet(factory);
    registerStorageJoin(factory);
    registerStorageView(factory);
    registerStorageObfuscate(factory);
    registerStorageMaterializedView(factory);
    registerStorageGenerateRandom(factory);
    registerStorageExecutable(factory);
    registerStorageLoop(factory);
    registerStorageFuzzQuery(factory);
    registerStorageTimeSeries(factory);
    registerStorageElasticsearch(factory);
    registerStorageMSSQL(factory);
    registerStorageAlias(factory);

#if USE_ARROWFLIGHT
    registerStorageArrowFlight(factory);
#endif

#if USE_RAPIDJSON || USE_SIMDJSON
    registerStorageFuzzJSON(factory);
#endif

#if USE_AZURE_BLOB_STORAGE
    registerStorageAzureQueue(factory);
#endif

#if USE_AVRO
    registerStorageIceberg(factory);
    registerStoragePaimon(factory);
#endif

#if USE_AWS_S3
    registerStorageHudi(factory);
    registerStorageS3Queue(factory);
#endif

#if USE_PARQUET && USE_DELTA_KERNEL_RS
    registerStorageDeltaLake(factory);
#endif

#if USE_HDFS
#  if USE_HIVE
    registerStorageHive(factory);
#  endif
#endif

    registerStorageODBC(factory);
    registerStorageJDBC(factory);

#if USE_MYSQL
    registerStorageMySQL(factory);
#endif

#if USE_MONGODB
    registerStorageMongoDB(factory);
#endif

    registerStorageYTsaurus(factory);
    registerStorageRedis(factory);
    registerStorageBigQuery(factory);

#if USE_KAFKA
    registerStorageKafka(factory);
#endif

#if USE_PULSAR
    registerStoragePulsar(factory);
#endif

#if USE_FILELOG
    registerStorageFileLog(factory);
#endif

#if USE_RABBITMQ
    registerStorageRabbitMQ(factory);
#endif

#if USE_NATS
    registerStorageNATS(factory);
#endif

#if USE_ROCKSDB
    registerStorageEmbeddedRocksDB(factory);
#endif

#if USE_MAXMINDDB
    registerStorageMMDB(factory);
#endif

#if USE_LIBPQXX
    registerStoragePostgreSQL(factory);
    registerStorageMaterializedPostgreSQL(factory);
#endif

#if USE_SQLITE
    registerStorageSQLite(factory);
#endif

    registerStorageKeeperMap(factory);

    registerStorageObjectStorage(factory);

    registerStorageOracle(factory);
}

}
