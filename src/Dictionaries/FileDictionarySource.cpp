#include <Dictionaries/FileDictionarySource.h>
#include <Common/logger_useful.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Disks/IDisk.h>
#include <Disks/IVolume.h>
#include <QueryPipeline/BlockIO.h>
#include <IO/ReadBufferFromFile.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IInputFormat.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/registerDictionaries.h>
#include <Dictionaries/DictionarySourceHelpers.h>

#include <Core/Settings.h>


namespace DB
{
static const UInt64 max_block_size = 8192;

namespace Setting
{
    extern const SettingsBool cloud_mode;
}

namespace ErrorCodes
{
    extern const int PATH_ACCESS_DENIED;
    extern const int SUPPORT_IS_DISABLED;
}


FileDictionarySource::FileDictionarySource(
    const std::string & filepath_, const std::string & format_,
    Block & sample_block_, ContextPtr context_, bool created_from_ddl_)
    : filepath{filepath_}
    , format{format_}
    , sample_block{sample_block_}
    , context(context_)
    , created_from_ddl(created_from_ddl_)
{
    /// DDL-created `file` dictionaries are required to live under `user_files_path`.
    /// `loadAll` reads them via `ReadBufferFromFile`, which only works on the local
    /// filesystem. With `user_files_policy` on a non-local disk (for example
    /// `s3_plain`), the configured user-files roots are not reachable through local
    /// APIs, so a DDL-created dictionary cannot work. Reject up front instead of
    /// failing later with an opaque local I/O error.
    ///
    /// XML-config dictionaries (`created_from_ddl == false`) are not constrained to
    /// `user_files_path` and may point at arbitrary local files, so they are not
    /// affected by `user_files_policy` and must not be rejected here.
    if (created_from_ddl)
    {
        if (auto user_files_volume = context->getUserFilesVolume())
        {
            for (const auto & disk : user_files_volume->getDisks())
            {
                if (!isPlainLocalDisk(*disk))
                    throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                                    "Dictionary source `file` is not supported "
                                    "with non-plain-local `user_files_policy` disks (disk `{}` is not a plain local filesystem disk)",
                                    disk->getName());
            }
        }

        checkFilePath();
    }
}


void FileDictionarySource::checkFilePath() const
{
    /// `clickhouse-local` reads any path, like the `file` table function.
    if (!created_from_ddl || context->getApplicationType() == Context::ApplicationType::LOCAL)
        return;

    /// With `user_files_policy` the path is fully canonicalized, which also resolves a `..`.
    if (context->getUserFilesVolume())
    {
        if (!context->isUserFilesPath(filepath))
            throw Exception(ErrorCodes::PATH_ACCESS_DENIED, "File path {} is not inside user files path", filepath);
    }
    else
        checkDictionarySourcePathIsInsideUserFiles(filepath, context->getUserFilesPath());
}


FileDictionarySource::FileDictionarySource(const FileDictionarySource & other)
    : filepath{other.filepath}
    , format{other.format}
    , sample_block{other.sample_block}
    , context(Context::createCopy(other.context))
    , created_from_ddl(other.created_from_ddl)
    , last_modification{other.last_modification}
{
}


BlockIO FileDictionarySource::loadAll()
{
    LOG_TRACE(getLogger("FileDictionary"), "loadAll {}", toString());
    checkFilePath();
    auto in_ptr = std::make_unique<ReadBufferFromFile>(filepath);
    auto source = context->getInputFormat(format, *in_ptr, sample_block, max_block_size);
    source->addBuffer(std::move(in_ptr));
    last_modification = getLastModification();

    BlockIO io;
    io.pipeline = QueryPipeline(std::move(source));
    return io;
}


std::string FileDictionarySource::toString() const
{
    return fmt::format("File: {}, {}", filepath, format);
}


Poco::Timestamp FileDictionarySource::getLastModification() const
{
    checkFilePath();
    return FS::getModificationTimestamp(filepath);
}


void registerDictionarySourceFile(DictionarySourceFactory & factory);
void registerDictionarySourceFile(DictionarySourceFactory & factory)
{
    auto create_table_source = [=](const String & /*name*/,
                                     const DictionaryStructure & dict_struct,
                                 const Poco::Util::AbstractConfiguration & config,
                                 const std::string & config_prefix,
                                 Block & sample_block,
                                 ContextPtr global_context,
                                 const std::string & /* default_database */,
                                 bool created_from_ddl) -> DictionarySourcePtr
    {
        if (global_context->getSettingsRef()[Setting::cloud_mode])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Dictionary source of type `file` is disabled");

        if (dict_struct.has_expressions)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Dictionary source of type `file` does not support attribute expressions");

        const auto filepath = config.getString(config_prefix + ".file.path");
        const auto format = config.getString(config_prefix + ".file.format");

        const auto context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);

        return std::make_unique<FileDictionarySource>(filepath, format, sample_block, context, created_from_ddl);
    };

    factory.registerSource("file", create_table_source, SecretArgumentsSpec{}, Documentation{
        .description = R"DOCS_MD(
# Local File dictionary source

The local file source loads dictionary data from a file on the local filesystem. This is useful for small, static lookup tables that can be stored as flat files in formats such as TSV, CSV, or any other [supported format](/reference/formats/index).

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(FILE(path './user_files/os.tsv' format 'TabSeparated'))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
  <file>
    <path>/opt/dictionaries/os.tsv</path>
    <format>TabSeparated</format>
  </file>
</source>
```

</Tab>
</Tabs>

<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `path` | The absolute path to the file. |
| `format` | The file format. All the formats described in [Formats](/reference/formats/index) are supported. |

When a dictionary with source `FILE` is created via DDL command (`CREATE DICTIONARY ...`), the source file needs to be located in the `user_files` directory to prevent DB users from accessing arbitrary files on the ClickHouse node.

Since version 26.12, the user also needs the `READ ON FILE` grant to create it, as for the [`file`](/reference/functions/table-functions/file) table function.

**See Also**

- [Dictionary function](/reference/functions/table-functions/dictionary)
)DOCS_MD",
        .syntax = "SOURCE(FILE(path '/path/to/file' format 'CSV'))",
        .related = {"executable", "http"}});
}

}
