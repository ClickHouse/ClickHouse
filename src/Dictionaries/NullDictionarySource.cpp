#include <Dictionaries/NullDictionarySource.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/NullSource.h>
#include <Common/logger_useful.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/registerDictionaries.h>


namespace DB
{
NullDictionarySource::NullDictionarySource(SharedHeader sample_block_) : sample_block(std::move(sample_block_))
{
}

NullDictionarySource::NullDictionarySource(const NullDictionarySource & other) : sample_block(other.sample_block)
{
}

BlockIO NullDictionarySource::loadAll()
{
    LOG_TRACE(getLogger("NullDictionarySource"), "loadAll {}", toString());
    BlockIO io;
    io.pipeline = QueryPipeline(std::make_shared<NullSource>(std::make_shared<const Block>(sample_block->cloneEmpty())));
    return io;
}


std::string NullDictionarySource::toString() const
{
    return "Null";
}


void registerDictionarySourceNull(DictionarySourceFactory & factory);
void registerDictionarySourceNull(DictionarySourceFactory & factory)
{
    auto create_table_source
        = [=](const String & /*name*/,
              const DictionaryStructure & /* dict_struct */,
              const Poco::Util::AbstractConfiguration & /* config */,
              const std::string & /* config_prefix */,
              Block & sample_block,
              ContextPtr /* global_context */,
              const std::string & /* default_database */,
              bool /* created_from_ddl*/) -> DictionarySourcePtr { return std::make_unique<NullDictionarySource>(std::make_shared<const Block>(sample_block)); };

    factory.registerSource("null", create_table_source, SecretArgumentsSpec{}, Documentation{
        .description = R"DOCS_MD(
# Null dictionary source

A special source that can be used to create dummy (empty) dictionaries.
Dummy dictionaries can be useful for testing purposes or for setups with separate data and query nodes with distributed tables.

```sql
CREATE DICTIONARY null_dict (
    id              UInt64,
    val             UInt8,
    default_val     UInt8 DEFAULT 123,
    nullable_val    Nullable(UInt8)
)
PRIMARY KEY id
SOURCE(NULL())
LAYOUT(FLAT())
LIFETIME(0);
```
)DOCS_MD",
        .syntax = "SOURCE(NULL())",
        .related = {}});
}

}
