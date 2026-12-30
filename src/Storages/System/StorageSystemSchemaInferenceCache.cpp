#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemSchemaInferenceCache.h>
#include <Storages/StorageFile.h>
#include <Storages/StorageURL.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>
#include <Common/maskURIPassword.h>
#include <Formats/ReadSchemaUtils.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Storages/ObjectStorage/HDFS/Configuration.h>
#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <Storages/ObjectStorage/GCS/Configuration.h>
#include <Storages/ObjectStorage/SFTP/Configuration.h>

namespace DB
{

static String getSchemaString(const ColumnsDescription & columns)
{
    WriteBufferFromOwnString buf;
    const auto & names_and_types = columns.getAll();
    for (auto it = names_and_types.begin(); it != names_and_types.end(); ++it)
    {
        if (it != names_and_types.begin())
            writeCString(", ", buf);
        writeString(it->name, buf);
        writeChar(' ', buf);
        writeString(it->type->getName(), buf);
    }

    return buf.str();
}

ColumnsDescription StorageSystemSchemaInferenceCache::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"storage", make_intrusive<DataTypeString>(), "Storage name: File, URL, S3, HDFS, Azure, GCS or SFTP."},
        {"source", make_intrusive<DataTypeString>(), "File source."},
        {"format", make_intrusive<DataTypeString>(), "Format name."},
        {"additional_format_info", make_intrusive<DataTypeString>(),
            "Additional information required to identify the schema. For example, format specific settings."
        },
        {"registration_time", make_intrusive<DataTypeDateTime>(), "Timestamp when schema was added in cache."},
        {"schema", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Cached schema."},
        {"number_of_rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Number of rows in the file in given format. It's used for caching trivial count() from data files and for caching number of rows from the metadata during schema inference."},
        {"schema_inference_mode", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Scheme inference mode."},
    };
}


static void fillDataImpl(MutableColumns & res_columns, SchemaCache & schema_cache, const String & storage_name)
{
    auto s3_schema_cache_data = schema_cache.getAll();

    for (const auto & [key, schema_info] : s3_schema_cache_data)
    {
        res_columns[0]->insert(storage_name);
        String source = key.source;
        /// A URL read with POST is cached as `POST:<url>`, so the URL after that prefix is masked.
        size_t url_start = source.starts_with("POST:") ? 5 : 0;
        String url = source.substr(url_start);
        /// Only a URL can carry a credential. A `File` key is a local path, where the presigned
        /// parameter scan would rewrite a '?' in a file name and swallow everything after it.
        if (findURIAuthority(url) != String::npos)
        {
            maskURICredentials(url);
            source = source.substr(0, url_start) + url;
        }
        res_columns[1]->insert(source);
        res_columns[2]->insert(key.format);
        res_columns[3]->insert(key.additional_format_info);
        res_columns[4]->insert(schema_info.registration_time);
        if (schema_info.columns)
            res_columns[5]->insert(getSchemaString(*schema_info.columns));
        else
            res_columns[5]->insertDefault();
        if (schema_info.num_rows)
            res_columns[6]->insert(*schema_info.num_rows);
        else
            res_columns[6]->insertDefault();
        res_columns[7]->insert(key.schema_inference_mode);
    }
}

void StorageSystemSchemaInferenceCache::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    fillDataImpl(res_columns, StorageFile::getSchemaCache(context), "File");
#if USE_AWS_S3
    fillDataImpl(res_columns, StorageObjectStorage::getSchemaCache(context, StorageS3Configuration::type_name), "S3");
#endif
#if USE_HDFS
    fillDataImpl(res_columns, StorageObjectStorage::getSchemaCache(context, StorageHDFSConfiguration::type_name), "HDFS");
#endif
    fillDataImpl(res_columns, StorageURL::getSchemaCache(context), "URL");
#if USE_AZURE_BLOB_STORAGE
    fillDataImpl(res_columns, StorageObjectStorage::getSchemaCache(context, StorageAzureConfiguration::type_name), "Azure");
#endif
#if USE_AWS_S3 && USE_GOOGLE_CLOUD
    fillDataImpl(res_columns, StorageObjectStorage::getSchemaCache(context, StorageGCSConfiguration::type_name), "GCS");
#endif
#if USE_SSH
    fillDataImpl(res_columns, StorageObjectStorage::getSchemaCache(context, StorageSFTPConfiguration::type_name), "SFTP");
#endif
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSchemaInferenceCache) }
