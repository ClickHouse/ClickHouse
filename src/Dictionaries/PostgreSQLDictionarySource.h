#pragma once

#include "config.h"
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/IDictionarySource.h>
#include <Dictionaries/InvalidateQueryResponse.h>

#if USE_LIBPQXX
#include <Dictionaries/ExternalQueryBuilder.h>
#include <Core/Block.h>
#include <Common/LocalDateTime.h>
#include <Core/PostgreSQL/PoolWithFailover.h>
#include <Processors/Sources/PostgreSQLSource.h>


namespace DB
{

/// Allows loading dictionaries from a PostgreSQL database
class PostgreSQLDictionarySource final : public IDictionarySource
{
public:
    struct Configuration
    {
        const String db;
        const String schema;
        const String table;
        const String query;
        const String where;
        const String invalidate_query;
        const String update_field;
        const UInt64 update_lag;
        /// See `shouldCheckExternalDictionaryQueries`.
        const bool check_queries_are_select;
        /// See the setting `postgresql_decode_bytea`.
        const bool decode_bytea;
    };

    PostgreSQLDictionarySource(
        const DictionaryStructure & dict_struct_,
        const Configuration & configuration_,
        postgres::PoolWithFailoverPtr pool_,
        SharedHeader sample_block_);

    /// copy-constructor is provided in order to support cloneability
    PostgreSQLDictionarySource(const PostgreSQLDictionarySource & other);
    PostgreSQLDictionarySource & operator=(const PostgreSQLDictionarySource &) = delete;

    BlockIO loadAll() override;
    BlockIO loadUpdatedAll() override;
    BlockIO loadIds(const VectorWithMemoryTracking<UInt64> & ids) override;
    BlockIO loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows) override;

    bool isModified() const override;
    bool supportsSelectiveLoad() const override;
    bool hasUpdateField() const override;

    DictionarySourcePtr clone() const override;
    std::string toString() const override;

private:
    String getUpdateFieldAndDate();
    String doInvalidateQuery(const std::string & request) const;
    /// Empty unless the source has a custom QUERY, whose columns are mapped by position.
    String getCustomQueryStructureHint() const;
    QueryPipeline loadBase(const String & query, PostgreSQLByteaOptions bytea_options = {});

    const DictionaryStructure dict_struct;
    const Configuration configuration;
    postgres::PoolWithFailoverPtr pool;
    SharedHeader sample_block;
    LoggerPtr log;
    ExternalQueryBuilder query_builder;
    const std::string load_all_query;
    std::chrono::time_point<std::chrono::system_clock> update_time;
    mutable InvalidateQueryResponse invalidate_query_response;

};

}
#endif
