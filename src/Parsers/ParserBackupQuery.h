#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{
/** Parses queries like
  * BACKUP { TABLE [db.]table_name [AS [db.]table_name_in_backup] [PARTITION[S] partition_expr [,...]] |
  *          DICTIONARY [db.]dictionary_name [AS [db.]dictionary_name_in_backup] |
  *          DATABASE database_name [AS database_name_in_backup] [EXCEPT TABLES ...] |
  *          TEMPORARY TABLE table_name [AS table_name_in_backup] |
  *          ALL [EXCEPT {TABLES|DATABASES}...] } [,...]
  *        [ON CLUSTER 'cluster_name']
  *        TO { File('path/') |
  *             Disk('disk_name', 'path/') |
  *             S3('path/' [, 'aws_access_key_id', 'aws_secret_access_key']) |
  *             AzureBlobStorage(
  *                 'connection_string' | 'storage_account_url', 'container_name', 'blobpath'
  *             )
  *           }
  *        [SETTINGS ...]
  *
  * BACKUP FROM SNAPSHOT { S3(...) | AzureBlobStorage(...) }
  *        TO { File('path/') |
  *             Disk('disk_name', 'path/') |
  *             S3(...) |
  *             AzureBlobStorage(...)
  *           }
  *        [SETTINGS ...]
  *
  * RESTORE { TABLE [db.]table_name_in_backup [AS [db.]table_name] [PARTITION[S] partition_expr [,...]] |
  *          DICTIONARY [db.]dictionary_name_in_backup [AS [db.]dictionary_name] |
  *          DATABASE database_name_in_backup [AS database_name] [EXCEPT TABLES ...] |
  *          TEMPORARY TABLE table_name_in_backup [AS table_name] |
  *          ALL [EXCEPT {TABLES|DATABASES} ...] } [,...]
  *         [ON CLUSTER 'cluster_name']
  *         FROM { File('path/') |
  *                Disk('disk_name', 'path/') }
  *        [SETTINGS ...]
  */
class ParserBackupQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "BACKUP or RESTORE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};
}
