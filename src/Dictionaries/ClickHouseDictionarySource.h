#pragma once

#include <memory>
#include <optional>
#include <Poco/Logger.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <QueryPipeline/BlockIO.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Common/SecretString.h>
#include <Interpreters/Context_fwd.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/ExternalQueryBuilder.h>
#include <Dictionaries/IDictionarySource.h>
#include <Dictionaries/InvalidateQueryResponse.h>


namespace DB
{
/** Allows loading dictionaries from local or remote ClickHouse instance
  *    @todo use ConnectionPoolWithFailover
  *    @todo invent a way to keep track of source modifications
  */
class ClickHouseDictionarySource final : public IDictionarySource
{
public:
    struct Configuration
    {
        const std::string host;
        const std::string user;
        const SecretString password;
        const std::string proto_send_chunked;
        const std::string proto_recv_chunked;
        const std::string quota_key;
        const std::string db;
        const std::string table;
        const std::string query;
        const std::string where;
        const std::string invalidate_query;
        const std::string update_field;
        const UInt64 update_lag;
        const UInt16 port;
        const bool is_local;
        const bool secure;
        /// Set for a source that reads from this server and names no credentials, if the dictionary has SQL security
        /// (see `getSQLSecurityOfSourceWithoutCredentials`). The queries are then not run by a user who authenticates
        /// with `user` and `password`, but by `definer` (`DEFINER`) or without a user, with full access (`NONE`).
        const std::optional<SQLSecurityType> sql_security_type = std::nullopt;
        const std::optional<std::string> definer = std::nullopt;
        /// The dictionary, or the named collection it uses, is defined in the configuration of the server.
        /// See `Connection::setCredentialsFromServerConfig`.
        const bool credentials_from_server_config = false;
    };

    ClickHouseDictionarySource(
        const DictionaryStructure & dict_struct_,
        const Configuration & configuration_,
        const Block & sample_block_,
        ContextMutablePtr context_);

    /// copy-constructor is provided in order to support cloneability
    ClickHouseDictionarySource(const ClickHouseDictionarySource & other);
    ClickHouseDictionarySource & operator=(const ClickHouseDictionarySource &) = delete;

    BlockIO loadAll() override;

    BlockIO loadUpdatedAll() override;

    BlockIO loadIds(const VectorWithMemoryTracking<UInt64> & ids) override;

    BlockIO loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows) override;

    bool isModified() const override;
    bool supportsSelectiveLoad() const override { return true; }

    bool hasUpdateField() const override;

    bool isLocal() const { return configuration.is_local; }

    DictionarySourcePtr clone() const override { return std::make_shared<ClickHouseDictionarySource>(*this); }

    std::string toString() const override;

    /// Used for detection whether the hashtable should be preallocated
    /// (since if there is WHERE then it can filter out too much)
    bool hasWhere() const { return !configuration.where.empty(); }

private:
    std::string getUpdateFieldAndDate();

    BlockIO createStreamForQuery(const String & query);

    std::string doInvalidateQuery(const std::string & request) const;

    ContextMutablePtr createQueryContext() const;

    std::chrono::time_point<std::chrono::system_clock> update_time;
    const DictionaryStructure dict_struct;
    const Configuration configuration;
    mutable InvalidateQueryResponse invalidate_query_response;
    ExternalQueryBuilderPtr query_builder;
    Block sample_block;
    /// The context of the user who authenticated for a local source with credentials. For a source with
    /// SQL security it has only the settings of the dictionary, and the user is set anew for every query.
    ContextMutablePtr context;
    ConnectionPoolWithFailoverPtr pool;
    std::string load_all_query;
    LoggerPtr log = getLogger("ClickHouseDictionarySource");

    /// RegExpTreeDictionary is the only dictionary whose structure of attributions differ from the input block.
    /// For now we need to modify sample_block in the ctor of RegExpTreeDictionary.
    friend class RegExpTreeDictionary;
};

}
