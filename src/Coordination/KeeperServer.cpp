#include <Coordination/Defines.h>
#include <Coordination/KeeperServer.h>
#include <Common/ProfiledLocks.h>
#include <Interpreters/Context.h>

#include "config.h"

#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperLogStore.h>
#include <Coordination/KeeperSnapshotManagerS3.h>
#include <Coordination/KeeperStateMachine.h>
#include <Coordination/KeeperStateManager.h>
#include <Coordination/KeeperStorage.h>
#include <Coordination/LoggerWrapper.h>
#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <Disks/DiskLocal.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <boost/algorithm/string.hpp>
#include <libnuraft/callback.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/log_val_type.hxx>
#include <libnuraft/msg_type.hxx>
#include <libnuraft/ptr.hxx>
#include <libnuraft/peer.hxx>
#include <libnuraft/raft_server.hxx>
#include <libnuraft/snapshot_sync_ctx.hxx>
#include <libnuraft/timer_task.hxx>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/Application.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/Stopwatch.h>
#include <Common/saturatedWaitDuration.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/getMultipleKeysFromConfig.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/setThreadName.h>
#include <Common/ThreadStatus.h>

#include <algorithm>

#if USE_SSL
#    include <Server/CertificateReloader.h>
#    include <openssl/ssl.h>
#    include <Poco/Net/Context.h>
#    include <Poco/Net/SSLManager.h>
#    include <Poco/Net/Utility.h>
#    include <Poco/StringTokenizer.h>
#endif

#include <chrono>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>

#pragma clang diagnostic ignored "-Wdeprecated-declarations"
#include <fmt/chrono.h>

#include <libnuraft/req_msg.hxx>

namespace ProfileEvents
{
    extern const Event KeeperServerWriteLockWaitMicroseconds;
    extern const Event KeeperRejectedCommittedLogRollback;
}

namespace CurrentMetrics
{
    extern const Metric KeeperRaftThreadsWaitingForLogsPreprocessing;
}

namespace DB
{

namespace FailPoints
{
    extern const char keeper_local_logs_preprocessing_wait[];
    extern const char keeper_never_pause_appending_entries[];
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsBool async_replication;
    extern const CoordinationSettingsBool auto_forwarding;
    extern const CoordinationSettingsUInt64 commit_profiler_real_time_period_ns;
    extern const CoordinationSettingsUInt64 configuration_change_tries_count;
    extern const CoordinationSettingsMilliseconds election_timeout_lower_bound_ms;
    extern const CoordinationSettingsMilliseconds election_timeout_upper_bound_ms;
    extern const CoordinationSettingsUInt64 fresh_log_gap;
    extern const CoordinationSettingsMilliseconds heart_beat_interval_ms;
    extern const CoordinationSettingsMilliseconds leadership_expiry_ms;
    extern const CoordinationSettingsNonZeroUInt64 max_requests_append_size;
    extern const CoordinationSettingsUInt64 max_requests_append_bytes_size;
    extern const CoordinationSettingsMilliseconds operation_timeout_ms;
    extern const CoordinationSettingsBool quorum_reads;
    extern const CoordinationSettingsUInt64 raft_limits_reconnect_limit;
    extern const CoordinationSettingsUInt64 raft_limits_response_limit;
    extern const CoordinationSettingsLogsLevel raft_logs_level;
    extern const CoordinationSettingsUInt64 reserved_log_items;
    extern const CoordinationSettingsMilliseconds shutdown_timeout;
    extern const CoordinationSettingsUInt64 snapshot_distance;
    extern const CoordinationSettingsUInt64 stale_log_gap;
    extern const CoordinationSettingsMilliseconds startup_timeout;
    extern const CoordinationSettingsBool nuraft_test_mode;
    extern const CoordinationSettingsBool nuraft_use_bg_thread_for_snapshot_io;
    extern const CoordinationSettingsBool nuraft_streaming_mode;
    extern const CoordinationSettingsUInt64 nuraft_max_log_gap_in_stream;
    extern const CoordinationSettingsUInt64 nuraft_max_bytes_in_flight_in_stream;
    extern const CoordinationSettingsUInt64 nuraft_max_uncommitted_log_entries;
    extern const CoordinationSettingsMilliseconds slow_member_backpressure_no_progress_timeout_ms;
    extern const CoordinationSettingsUInt64 slow_member_backpressure_max_uncommitted_log_entries;
    extern const CoordinationSettingsUInt64 nuraft_append_entries_backward_probe_throttle_threshold;
    extern const CoordinationSettingsMilliseconds nuraft_snapshot_sync_ctx_timeout_ms;
    extern const CoordinationSettingsUInt64 write_log_entry_version;
}

namespace ErrorCodes
{
    extern const int RAFT_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int OPENSSL_ERROR;
    extern const int CORRUPTED_DATA;
}

using namespace std::chrono_literals;

namespace
{

/// Keeper Session Touch metadata, all integer fields are little-endian:
/// `"KST" | UInt8 version | UInt64 session_count | session_count * Int64 session_id`.
/// Example: "KST" | UInt8(1) | UInt64(2) | Int64(10) | Int64(42)
constexpr std::string_view SESSION_TOUCHES_METADATA_MAGIC = "KST";
enum class SessionTouchesMetadataVersion : UInt8
{
    V1 = 1,
};
constexpr auto CURRENT_SESSION_TOUCHES_METADATA_VERSION = SessionTouchesMetadataVersion::V1;
constexpr size_t SESSION_TOUCHES_METADATA_HEADER_SIZE
    = SESSION_TOUCHES_METADATA_MAGIC.size() + sizeof(UInt8) + sizeof(UInt64);

#if USE_SSL

auto getSslContextProvider(const Poco::Util::AbstractConfiguration & config, std::string_view key)
{
    const String config_prefix = fmt::format("openSSL.{}.", key);
    const String load_default_ca_file_property = config_prefix + "loadDefaultCAFile";
    const String verification_mode_property = config_prefix + "verificationMode";
    const String root_ca_file_property = config_prefix + "caConfig";
    const String private_key_passphrase_property = config_prefix + "privateKeyPassphraseHandler.options.password";
    const String certificate_file_property = config_prefix + "certificateFile";
    const String private_key_file_property = config_prefix + "privateKeyFile";

    Poco::Net::Context::Params params;

    if (config.has(certificate_file_property))
        params.certificateFile = config.getString(certificate_file_property);

    if (config.has(private_key_file_property))
        params.privateKeyFile = config.getString(private_key_file_property);

    /// For passphrase-protected keys, we need to load certs manually via CertificateReloader::Data
    /// Clear params so Poco::Net::Context doesn't try to load them (it can't handle passphrases)
    std::shared_ptr<CertificateReloader::Data> certificate_data;
    if (config.has(private_key_passphrase_property))
    {
        certificate_data = std::make_shared<CertificateReloader::Data>(
            params.certificateFile, params.privateKeyFile, config.getString(private_key_passphrase_property));
        params.certificateFile.clear();
        params.privateKeyFile.clear();
    }

    if (config.has(root_ca_file_property))
        params.caLocation = config.getString(root_ca_file_property);

    /// Unlike `Poco::Net::SSLManager`, the default CA certificates are not trusted unless `loadDefaultCAFile` is set.
    constexpr bool load_default_cas_default = false;
    params.loadDefaultCAs = config.getBool(load_default_ca_file_property, load_default_cas_default);
    params.verificationMode = Poco::Net::Utility::convertVerificationMode(config.getString(verification_mode_property, "none"));

    const String cipher_list_property = config_prefix + "cipherList";
    if (config.has(cipher_list_property))
        params.cipherList = config.getString(cipher_list_property);

    const String cipher_suites_property = config_prefix + "cipherSuites";
    if (config.has(cipher_suites_property))
        params.cipherSuites = config.getString(cipher_suites_property);

    const String dh_params_file_property = config_prefix + "dhParamsFile";
    if (config.has(dh_params_file_property))
        params.dhParamsFile = config.getString(dh_params_file_property);

    std::string disabled_protocols_list = config.getString(config_prefix + "disableProtocols", "");
    Poco::StringTokenizer dp_tok(disabled_protocols_list, ";,", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    int disabled_protocols = 0;
    for (const auto & token : dp_tok)
    {
        if (token == "sslv2")
            disabled_protocols |= Poco::Net::Context::PROTO_SSLV2;
        else if (token == "sslv3")
            disabled_protocols |= Poco::Net::Context::PROTO_SSLV3;
        else if (token == "tlsv1")
            disabled_protocols |= Poco::Net::Context::PROTO_TLSV1;
        else if (token == "tlsv1_1")
            disabled_protocols |= Poco::Net::Context::PROTO_TLSV1_1;
        else if (token == "tlsv1_2")
            disabled_protocols |= Poco::Net::Context::PROTO_TLSV1_2;
        else if (token == "tlsv1_3")
            disabled_protocols |= Poco::Net::Context::PROTO_TLSV1_3;
    }

    auto prefer_server_cypher = config.getBool(config_prefix + "preferServerCiphers", false);
    auto cache_sessions = config.getBool(config_prefix + "cacheSessions", false);

    return [params, disabled_protocols, prefer_server_cypher, cache_sessions, is_server = key == "server", config_prefix, certificate_data]
    {
        Poco::Net::Context context(is_server ? Poco::Net::Context::Usage::SERVER_USE : Poco::Net::Context::Usage::CLIENT_USE, params);
        context.disableProtocols(disabled_protocols);

        if (prefer_server_cypher)
            context.preferServerCiphers();

        if (cache_sessions)
            context.enableSessionCache();

        auto * ssl_ctx = context.sslContext();

        /// Try to register with CertificateReloader for hot-reload support.
        /// If registration fails, fall back to static certificate loading.
        if (!CertificateReloader::instance().registerAdditionalContext(ssl_ctx, config_prefix, load_default_cas_default))
        {
            /// For passphrase-protected keys, load certificates manually
            if (certificate_data)
            {
                if (auto err = SSL_CTX_clear_chain_certs(ssl_ctx); err != 1)
                    throw Exception(ErrorCodes::OPENSSL_ERROR, "Clear certificates {}", Poco::Net::Utility::getLastError());

                const auto * root_certificate = static_cast<const X509 *>(certificate_data->certs_chain.front());
                if (auto err = SSL_CTX_use_certificate(ssl_ctx, const_cast<X509 *>(root_certificate)); err != 1)
                    throw Exception(ErrorCodes::OPENSSL_ERROR, "Use certificate {}", Poco::Net::Utility::getLastError());

                for (auto cert = certificate_data->certs_chain.begin() + 1; cert != certificate_data->certs_chain.end(); cert++)
                {
                    const auto * certificate = static_cast<const X509 *>(*cert);
                    if (auto err = SSL_CTX_add1_chain_cert(ssl_ctx, const_cast<X509 *>(certificate)); err != 1)
                        throw Exception(ErrorCodes::OPENSSL_ERROR, "Add certificate to chain {}", Poco::Net::Utility::getLastError());
                }

                if (auto err = SSL_CTX_use_PrivateKey(ssl_ctx, const_cast<EVP_PKEY *>(static_cast<const EVP_PKEY *>(certificate_data->key))); err != 1)
                    throw Exception(ErrorCodes::OPENSSL_ERROR, "Use private key {}", Poco::Net::Utility::getLastError());

                if (auto err = SSL_CTX_check_private_key(ssl_ctx); err != 1)
                    throw Exception(ErrorCodes::OPENSSL_ERROR, "Unusable key-pair {}", Poco::Net::Utility::getLastError());
            }
            /// Otherwise, Poco::Net::Context already loaded certs from params.certificateFile/privateKeyFile
            /// (if they were configured). No additional action needed.
        }

        return context.takeSslContext();
    };
}

void setSSLParams(nuraft::asio_service::options & asio_opts)
{
    asio_opts.enable_ssl_ = true;

    const Poco::Util::LayeredConfiguration & config = Poco::Util::Application::instance().config();
    asio_opts.ssl_context_provider_server_ = getSslContextProvider(config, "server");
    asio_opts.ssl_context_provider_client_ = getSslContextProvider(config, "client");

    const String client_verification_mode_property = "openSSL.client.verificationMode";
    if (config.has(client_verification_mode_property))
    {
        /// `NuRaft` overrides the client `SSL_CTX` verify mode per connection.
        /// Only an explicitly configured `none` disables peer verification;
        /// an absent key keeps the historical secure-by-default behavior.
        asio_opts.skip_verification_
            = Poco::Net::Utility::convertVerificationMode(config.getString(client_verification_mode_property))
                == Poco::Net::Context::VERIFY_NONE;
    }
}
#endif

std::string checkAndGetSuperdigest(const String & user_and_digest)
{
    if (user_and_digest.empty())
        return "";

    std::vector<std::string> scheme_and_id;
    boost::split(scheme_and_id, user_and_digest, [](char c) { return c == ':'; });
    if (scheme_and_id.size() != 2 || scheme_and_id[0] != "super")
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER, "Incorrect superdigest in keeper_server config. Must be 'super:base64string'");

    return user_and_digest;
}

UInt64 getNowMonotonicMs()
{
    return static_cast<UInt64>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

constexpr int32_t min_leader_metrics_poll_interval_ms = 100;
}

KeeperServer::KeeperServer(
    const KeeperConfigurationPtr & server_config,
    const Poco::Util::AbstractConfiguration & config,
    KeeperResponseCallback response_callback_,
    SnapshotsQueue & snapshots_queue_,
    KeeperContextPtr keeper_context_,
    KeeperSnapshotManagerS3 & snapshot_manager_s3,
    KeeperStateMachine::CommitCallback commit_callback)
    : server_id(server_config->server_id)
    , log(getLogger("KeeperServer"))
    , is_recovering(config.getBool("keeper_server.force_recovery", false))
    , keeper_context{std::move(keeper_context_)}
    , create_snapshot_on_exit(config.getBool("keeper_server.create_snapshot_on_exit", true))
    , enable_reconfiguration(config.getBool("keeper_server.enable_reconfiguration", false))
    , is_standalone_keeper(server_config->standalone_keeper)
{
    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();
    if (coordination_settings[CoordinationSetting::quorum_reads])
        LOG_WARNING(log, "Quorum reads enabled, Keeper will work slower.");

    state_machine = nuraft::cs_new<KeeperStateMachine>(
        response_callback_,
        snapshots_queue_,
        keeper_context,
        config.getBool("keeper_server.upload_snapshot_on_exit", false) ? &snapshot_manager_s3 : nullptr,
        commit_callback,
        checkAndGetSuperdigest(server_config->super_digest));

    state_manager = nuraft::cs_new<KeeperStateManager>(
        server_id,
        "keeper_server",
        "state",
        config,
        keeper_context);
}

bool KeeperServer::KeeperRaftServer::isClusterHealthy()
{
    if (timer_from_init)
    {
        size_t expiry = get_current_params().heart_beat_interval_ * raft_server::raft_limits_.response_limit_;

        if (timer_from_init->elapsedMilliseconds() < expiry)
            return false;

        timer_from_init.reset();
    }

    const size_t voting_members = get_num_voting_members();
    const auto not_responding_peers = get_not_responding_peers_count();
    const auto quorum_size = voting_members / 2 + 1;
    const auto max_not_responding_peers = voting_members - quorum_size;

    return not_responding_peers <= max_not_responding_peers;
}

void KeeperServer::KeeperRaftServer::setConfig(const nuraft::ptr<nuraft::cluster_config> & new_config)
{
    set_config(new_config);
}

void KeeperServer::KeeperRaftServer::forceReconfigure(const nuraft::ptr<nuraft::cluster_config> & new_config)
{
    reconfigure(new_config);
}

void KeeperServer::KeeperRaftServer::commit_in_bg()
{
    DB::setThreadName(ThreadName::KEEPER_COMMIT);

    /// Set up query profiler for the commit thread if configured.
    /// We create a new Context, as if this were a clickhouse query, and set setting
    /// query_profiler_real_time_period_ns so that the profiler samples this thread and results
    /// appear in system.trace_log with query_id = 'KeeperCommit' for easy filtering.
    std::optional<ThreadGroupSwitcher> thread_group_switcher;
    UInt64 profiler_period = keeper_context->getCoordinationSettings()[CoordinationSetting::commit_profiler_real_time_period_ns];
    if (profiler_period > 0)
    {
        try
        {
            auto global_context = Context::getGlobalContextInstance();
            if (global_context && global_context->hasTraceCollector())
            {
                auto query_context = Context::createCopy(global_context);
                query_context->makeQueryContext();
                query_context->setCurrentQueryId("KeeperCommit");
                query_context->setSetting("query_profiler_real_time_period_ns", Field(profiler_period));

                auto thread_group = ThreadGroup::createForQuery(query_context);
                thread_group_switcher.emplace(std::move(thread_group), ThreadName::KEEPER_COMMIT);
            }
        }
        catch (...)
        {
            tryLogCurrentException("KeeperServer", "Failed to set up commit thread profiler");
        }
    }

    // For NuRaft, if any commit fails (uncaught exception) the whole server aborts as a safety
    // This includes failed allocation which can produce an unknown state for the storage,
    // making it impossible to handle correctly.
    // We block the memory tracker for all the commit operations (including KeeperStateMachine::commit)
    // assuming that the allocations are small
    LockMemoryExceptionInThread blocker{VariableContext::Global};
    nuraft::raft_server::commit_in_bg();
}

void KeeperServer::KeeperRaftServer::append_entries_in_bg()
{
    DB::setThreadName(ThreadName::KEEPER_APPEND);
    LockMemoryExceptionInThread blocker{VariableContext::Global};
    nuraft::raft_server::append_entries_in_bg();
}

std::unique_lock<std::recursive_mutex> KeeperServer::KeeperRaftServer::lockRaft()
{
    return std::unique_lock(lock_);
}

bool KeeperServer::KeeperRaftServer::isCommitInProgress() const
{
    return sm_commit_exec_in_progress_;
}

void KeeperServer::KeeperRaftServer::setServingRequest(bool value)
{
    serving_req_ = value;
}

std::unordered_set<int32_t> KeeperServer::KeeperRaftServer::getLearnerIds()
{
    std::vector<nuraft::ptr<nuraft::srv_config>> configs;
    get_srv_config_all(configs);
    std::unordered_set<int32_t> learner_ids;
    for (const auto & cfg : configs)
        if (cfg->is_learner())
            learner_ids.insert(cfg->get_id());
    return learner_ids;
}

KeeperServer::RespondingCounts KeeperServer::KeeperRaftServer::getRespondingCounts()
{
    auto peers = get_peer_info_all();
    auto learner_ids = getLearnerIds();
    auto params = get_current_params();
    uint64_t expiry_us = static_cast<uint64_t>(params.heart_beat_interval_) * raft_server::raft_limits_.response_limit_ * 1000;
    uint64_t stale_gap = params.stale_log_gap_;
    uint64_t last_log = get_last_log_idx();

    KeeperServer::RespondingCounts counts;
    for (const auto & peer : peers)
    {
        if (peer.last_succ_resp_us_ > expiry_us)
            continue;

        ++counts.learners;

        bool synced = last_log <= peer.last_log_idx_ + stale_gap;

        if (learner_ids.contains(peer.id_))
        {
            if (synced)
                ++counts.synced_non_voting_followers;
            continue;
        }

        ++counts.followers;
        if (synced)
            ++counts.synced_followers;
    }

    return counts;
}

void KeeperServer::KeeperRaftServer::applyPeerHealthToMembers(
    std::vector<KeeperClusterMemberInfo> & members, uint64_t self_log_idx)
{
    auto params = get_current_params();
    const uint64_t expiry_us
        = static_cast<uint64_t>(params.heart_beat_interval_) * raft_server::raft_limits_.response_limit_ * 1000;
    /// Prefer coordination settings: raft params may not always reflect the configured gap.
    const uint64_t stale_gap = keeper_context
        ? static_cast<uint64_t>(keeper_context->getCoordinationSettings()[CoordinationSetting::stale_log_gap])
        : static_cast<uint64_t>(params.stale_log_gap_);

    std::unordered_map<int32_t, nuraft::raft_server::peer_info> peer_infos;
    for (const auto & peer : get_peer_info_all())
        peer_infos.emplace(peer.id_, peer);

    for (auto & info : members)
    {
        if (info.is_self)
        {
            info.is_alive = true;
            info.is_synced = true;
            continue;
        }

        if (auto it = peer_infos.find(info.server_id); it != peer_infos.end())
        {
            const auto & peer = it->second;
            info.is_alive = peer.last_succ_resp_us_ <= expiry_us;
            info.is_synced = self_log_idx <= peer.last_log_idx_ + stale_gap;
            info.peer_last_log_index = peer.last_log_idx_;
            info.last_succ_resp_ms = peer.last_succ_resp_us_ / 1000;
        }
        else
        {
            /// Configured member with no peer_info yet — treat as unreachable.
            info.is_alive = false;
            info.is_synced = false;
        }
    }
}

void KeeperServer::loadLatestConfig()
{
    auto latest_snapshot_config = state_machine->getClusterConfig();
    auto latest_log_store_config = state_manager->getLatestConfigFromLogStore();
    auto async_replication = keeper_context->getCoordinationSettings()[CoordinationSetting::async_replication];

    if (latest_snapshot_config && latest_log_store_config)
    {
        if (latest_snapshot_config->get_log_idx() > latest_log_store_config->get_log_idx())
        {
            LOG_INFO(log, "Will use config from snapshot with log index {}", latest_snapshot_config->get_log_idx());
            latest_snapshot_config->set_async_replication(async_replication);
            state_manager->save_config(*latest_snapshot_config);
        }
        else
        {
            LOG_INFO(log, "Will use config from log store with log index {}", latest_log_store_config->get_log_idx());
            latest_log_store_config->set_async_replication(async_replication);
            state_manager->save_config(*latest_log_store_config);
        }
    }
    else if (latest_snapshot_config)
    {
        LOG_INFO(log, "No config in log store, will use config from snapshot with log index {}", latest_snapshot_config->get_log_idx());
        latest_snapshot_config->set_async_replication(async_replication);
        state_manager->save_config(*latest_snapshot_config);
    }
    else if (latest_log_store_config)
    {
        LOG_INFO(log, "No config in snapshot, will use config from log store with log index {}", latest_log_store_config->get_log_idx());
        latest_log_store_config->set_async_replication(async_replication);
        state_manager->save_config(*latest_log_store_config);
    }
    else
    {
        LOG_INFO(log, "No config in log store and snapshot, probably it's initial run. Will use config from .xml on disk");
    }
}

void KeeperServer::enterRecoveryMode(nuraft::raft_params & params)
{
    LOG_WARNING(
        log,
        "This instance is in recovery mode. Until the quorum is restored, no requests should be sent to any "
        "of the cluster instances. This instance will start accepting requests only when the recovery is finished.");

    auto latest_config = state_manager->load_config();

    nuraft::ptr<nuraft::cluster_config> new_config = std::make_shared<nuraft::cluster_config>(0, latest_config ? latest_config->get_log_idx() : 0);
    new_config->set_log_idx(state_manager->load_log_store()->next_slot());

    new_config->get_servers() = last_local_config->get_servers();

    state_manager->save_config(*new_config);
    params.with_custom_commit_quorum_size(1);
    params.with_custom_election_quorum_size(1);
}

void KeeperServer::forceRecovery()
{
    // notify threads containing the lock that we want to enter recovery mode
    is_recovering = true;
    ProfiledExclusiveLock lock(server_write_mutex, ProfileEvents::KeeperServerWriteLockWaitMicroseconds);
    auto params = raft_instance->get_current_params();
    enterRecoveryMode(params);
    raft_instance->setConfig(state_manager->load_config());
    raft_instance->update_params(params);
}

nuraft::raft_params buildRaftParams(const CoordinationSettings & coordination_settings, LoggerPtr log)
{
    nuraft::raft_params params;
    params.parallel_log_appending_ = true;
    params.heart_beat_interval_
        = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::heart_beat_interval_ms].totalMilliseconds(), "heart_beat_interval_ms", log);
    params.election_timeout_lower_bound_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::election_timeout_lower_bound_ms].totalMilliseconds(), "election_timeout_lower_bound_ms", log);
    params.election_timeout_upper_bound_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::election_timeout_upper_bound_ms].totalMilliseconds(), "election_timeout_upper_bound_ms", log);

    if (params.election_timeout_lower_bound_ || params.election_timeout_upper_bound_)
    {
        if (params.election_timeout_lower_bound_ >= params.election_timeout_upper_bound_)
        {
            LOG_FATAL(
                log,
                "election_timeout_lower_bound_ms is greater than election_timeout_upper_bound_ms, this would disable leader election "
                "completely.");
            std::terminate();
        }
    }

    params.leadership_expiry_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::leadership_expiry_ms].totalMilliseconds(), "leadership_expiry_ms", log);

    if (params.leadership_expiry_ > 0 && params.leadership_expiry_ <= params.election_timeout_lower_bound_)
    {
        LOG_INFO(
            log,
            "leadership_expiry_ is smaller than or equal to election_timeout_lower_bound_ms, which can avoid multiple leaders. "
            "Notice that too small leadership_expiry_ may make Raft group sensitive to network status. "
            );
    }

    params.reserved_log_items_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::reserved_log_items], "reserved_log_items", log);
    params.snapshot_distance_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::snapshot_distance], "snapshot_distance", log);

    if (params.snapshot_distance_ < 10000)
        LOG_WARNING(log, "Very small snapshot_distance {} specified in coordination settings. "
                    "It doesn't make sense to specify such small value, because it can lead to degraded performance and another issues.", params.snapshot_distance_);

    params.stale_log_gap_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::stale_log_gap], "stale_log_gap", log);
    params.fresh_log_gap_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::fresh_log_gap], "fresh_log_gap", log);
    params.client_req_timeout_
        = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::operation_timeout_ms].totalMilliseconds(), "operation_timeout_ms", log);
    params.auto_forwarding_ = coordination_settings[CoordinationSetting::auto_forwarding];
    params.auto_forwarding_req_timeout_
        = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::operation_timeout_ms].totalMilliseconds() * 2, "operation_timeout_ms", log);
    params.max_append_size_
        = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::max_requests_append_size], "max_requests_append_size", log);
    params.max_append_size_bytes_ = coordination_settings[CoordinationSetting::max_requests_append_bytes_size];

    params.use_bg_thread_for_snapshot_io_ = coordination_settings[CoordinationSetting::nuraft_use_bg_thread_for_snapshot_io];
    params.max_log_gap_in_stream_
        = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::nuraft_max_log_gap_in_stream], "nuraft_max_log_gap_in_stream", log);
    params.max_bytes_in_flight_in_stream_
        = static_cast<int64_t>(coordination_settings[CoordinationSetting::nuraft_max_bytes_in_flight_in_stream]);
    params.max_uncommitted_log_entries_ = coordination_settings[CoordinationSetting::nuraft_max_uncommitted_log_entries];
    params.slow_member_backpressure_no_progress_timeout_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::slow_member_backpressure_no_progress_timeout_ms].totalMilliseconds(),
        "slow_member_backpressure_no_progress_timeout_ms",
        log);
    params.slow_member_backpressure_max_uncommitted_
        = coordination_settings[CoordinationSetting::slow_member_backpressure_max_uncommitted_log_entries];

    if (params.max_uncommitted_log_entries_ == 0 && params.slow_member_backpressure_max_uncommitted_ == 0)
        LOG_WARNING(
            log,
            "Both nuraft_max_uncommitted_log_entries and slow_member_backpressure_max_uncommitted_log_entries are 0, so "
            "nothing bounds the log while the slow member backpressure is switched on with `bpon`: the leader keeps "
            "appending while the commit index is held at the slowest voting replica. Set at least one of them before using it.");
    params.append_entries_backward_probe_throttle_threshold_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::nuraft_append_entries_backward_probe_throttle_threshold],
        "nuraft_append_entries_backward_probe_throttle_threshold",
        log);
    /// 0 leaves NuRaft deriving the budget from `raft_limits_response_limit` * `heart_beat_interval_ms`, which is a
    /// per-round-trip responsiveness budget rather than an allowance for the time a follower needs to apply a snapshot.
    params.snapshot_sync_ctx_timeout_ = getValueOrMaxInt32AndLogWarning(
        coordination_settings[CoordinationSetting::nuraft_snapshot_sync_ctx_timeout_ms].totalMilliseconds(),
        "nuraft_snapshot_sync_ctx_timeout_ms",
        log);

    params.return_method_ = nuraft::raft_params::async_handler;

    return params;
}

void KeeperServer::launchRaftServer(const Poco::Util::AbstractConfiguration & config, bool enable_ipv6)
{
    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();

    nuraft::raft_params params = buildRaftParams(coordination_settings, log);

    nuraft::asio_service::options asio_opts{};

    /// If asio worker threads fail in any way, NuRaft will stop to make any progress
    /// For that reason we need to suppress out of memory exceptions in such threads
    /// TODO: use `get_active_workers` to detect when we have no active workers to abort
    asio_opts.worker_start_ = [](uint32_t /*worker_id*/)
    {
        LockMemoryExceptionInThread::addUniqueLock(VariableContext::Global);
    };

    asio_opts.worker_stop_ = [](uint32_t /*worker_id*/)
    {
        LockMemoryExceptionInThread::removeUniqueLock();
    };

    /// At least 16 threads for network communication in asio.
    /// asio is async framework, so even with 1 thread it should be ok, but
    /// still as safeguard it's better to have some redundant capacity here
    asio_opts.thread_pool_size_ = std::max(16U, getNumberOfCPUCoresToUse());
    asio_opts.streaming_mode_ = coordination_settings[CoordinationSetting::nuraft_streaming_mode];
    /// A follower can serve local reads while catching up through `AppendEntries` or a snapshot transfer.
    /// Equal request and response terms are enough to prove that the request came from the current leader.
    asio_opts.write_resp_meta_ = [this](const nuraft::asio_service_meta_cb_params & callback_params)
    {
        if (
            (callback_params.msg_type_ != nuraft::msg_type::append_entries_request
             && callback_params.msg_type_ != nuraft::msg_type::install_snapshot_request)
            || !callback_params.resp_
            || callback_params.resp_->get_term() != callback_params.term_)
            return std::string{};

        return takeSessionTouches();
    };
    asio_opts.read_resp_meta_ = [this](const nuraft::asio_service_meta_cb_params & callback_params, const std::string & metadata)
    {
        if (
            (callback_params.msg_type_ == nuraft::msg_type::append_entries_request
             || callback_params.msg_type_ == nuraft::msg_type::install_snapshot_request)
            && callback_params.resp_
            && callback_params.resp_->get_term() == callback_params.term_)
            applySessionTouches(metadata);

        return true;
    };
    asio_opts.invoke_resp_cb_on_empty_meta_ = false;

    if (state_manager->isSecure())
    {
#if USE_SSL
        setSSLParams(asio_opts);
        if (asio_opts.skip_verification_)
            LOG_WARNING(
                log,
                "Keeper Raft peer certificate verification is disabled because `openSSL.client.verificationMode` is set to `none`");
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSL support for NuRaft is disabled because ClickHouse was built without SSL support.");
#endif
    }
    if (is_recovering)
        enterRecoveryMode(params);

    nuraft::raft_server::init_options init_options;

    init_options.skip_initial_election_timeout_ = state_manager->shouldStartAsFollower();
    init_options.start_server_in_constructor_ = false;
    init_options.raft_callback_ = [this](nuraft::cb_func::Type type, nuraft::cb_func::Param * param) { return callbackFunc(type, param); };
    init_options.test_mode_flag_ = coordination_settings[CoordinationSetting::nuraft_test_mode];

    nuraft::ptr<nuraft::logger> logger = nuraft::cs_new<LoggerWrapper>("RaftInstance", coordination_settings[CoordinationSetting::raft_logs_level]);
    asio_service = nuraft::cs_new<nuraft::asio_service>(asio_opts, logger);

    // we use the same config as for the CH replicas because it is for internal communication between Keeper instances
    std::vector<std::string> listen_hosts = DB::getMultipleValuesFromConfig(config, "", "interserver_listen_host");

    if (listen_hosts.empty())
    {
        auto asio_listener = asio_service->create_rpc_listener(static_cast<ushort>(state_manager->getPort()), logger, enable_ipv6);
        if (!asio_listener)
        {
            LOG_WARNING(log, "Failed to create listener with IPv6 enabled, falling back to IPv4 only.");
            asio_listener = asio_service->create_rpc_listener(static_cast<ushort>(state_manager->getPort()), logger, /*_enable_ipv6=*/false);
            if (!asio_listener)
                throw Exception(ErrorCodes::RAFT_ERROR, "Cannot create interserver listener on port {} after trying both IPv6 and IPv4.", state_manager->getPort());
        }
        asio_listeners.emplace_back(std::move(asio_listener));
    }
    else
    {
        for (const auto & listen_host : listen_hosts)
        {
            auto asio_listener = asio_service->create_rpc_listener(listen_host, static_cast<ushort>(state_manager->getPort()), logger);
            if (asio_listener)
                asio_listeners.emplace_back(std::move(asio_listener));
        }

        if (asio_listeners.empty())
            throw Exception(ErrorCodes::RAFT_ERROR, "Cannot listen on any configured Raft host");
    }

    nuraft::ptr<nuraft::delayed_task_scheduler> scheduler = asio_service;
    nuraft::ptr<nuraft::rpc_client_factory> rpc_cli_factory = asio_service;

    nuraft::ptr<nuraft::state_mgr> cast_state_manager = state_manager;
    nuraft::ptr<nuraft::state_machine> cast_state_machine = state_machine;

    /// raft_server creates unique_ptr from it
    nuraft::context * ctx
        = new nuraft::context(cast_state_manager, cast_state_machine, asio_listeners, logger, rpc_cli_factory, scheduler, params);

    raft_instance = nuraft::cs_new<KeeperRaftServer>(ctx, init_options);

    if (!raft_instance)
        throw Exception(ErrorCodes::RAFT_ERROR, "Cannot allocate RAFT instance");

    raft_instance->keeper_context = keeper_context;

    state_machine->setAppendEntriesPauseCondition([this]
    {
        bool never_pause = false;
        fiu_do_on(FailPoints::keeper_never_pause_appending_entries, { never_pause = true; });

        /// Pause only while the commit thread still has tail to finish without the leader. Once all of it
        /// is committed, only a request carrying entries ends the replay, and pausing would suppress it.
        return !never_pause
            && !keeper_context->localLogsPreprocessed()
            && state_machine->last_commit_index() < last_log_idx_on_disk
            && raft_instance->get_target_committed_log_idx() >= last_log_idx_on_disk;
    });

    state_manager->getLogStore()->setRaftServer(raft_instance);
    /// The local logs are not preprocessed until the commit index reaches the last local log index, which a discard lowers.
    /// A follower also lowers it on the next append request. A node that becomes leader before one arrives commits only its
    /// own config entry at `last_log_index + 1`, which does not reach the old index, so without this it rejects writes.
    state_manager->getLogStore()->setDiscardAllCallback([this](uint64_t last_log_index)
    {
        if (last_log_index < last_log_idx_on_disk)
            last_log_idx_on_disk = last_log_index;
    });

    nuraft::raft_server::limits raft_limits;
    raft_limits.reconnect_limit_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::raft_limits_reconnect_limit], "raft_limits_reconnect_limit", log);
    raft_limits.response_limit_ = getValueOrMaxInt32AndLogWarning(coordination_settings[CoordinationSetting::raft_limits_response_limit], "response_limit", log);
    raft_limits.busy_connection_limit_ = 0;
    KeeperRaftServer::set_raft_limits(raft_limits);

    raft_instance->start_server(init_options.skip_initial_election_timeout_);
    startLeaderMetricsPolling(params.heart_beat_interval_);

    nuraft::ptr<nuraft::raft_server> cast_raft_server = raft_instance;

    for (const auto & asio_listener : asio_listeners)
    {
        asio_listener->listen(cast_raft_server);
    }
}

void KeeperServer::startup(const Poco::Util::AbstractConfiguration & config, bool enable_ipv6)
{
    state_machine->init();

    keeper_context->setLastCommitIndex(state_machine->last_commit_index());

    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();

    state_manager->loadLogStore(state_machine->last_commit_index(), coordination_settings[CoordinationSetting::reserved_log_items]);

    state_machine->setLogStore(state_manager->getLogStore().get());

    auto log_store = state_manager->load_log_store();
    /// A snapshot install can stop after saving the snapshot and before discarding a log that does not continue it.
    state_machine->discardLogNotContinuingSnapshot();
    last_log_idx_on_disk = log_store->next_slot() - 1;
    LOG_TRACE(log, "Last local log idx {}", last_log_idx_on_disk.load());

    /// `init()` above may have removed orphaned nodes from the snapshot
    /// (`keeper_server.remove_orphaned_nodes_on_startup`). Only now, with the log store loaded, can we
    /// tell whether there are local log entries above the snapshot -- those get re-preprocessed and
    /// committed once the raft server starts (see the comment at the nuraft callback below), and with
    /// digest checking disabled, which orphan removal requires, an entry referencing a removed path
    /// would silently resolve differently instead of failing.
    ///
    /// A successful check also persists the repaired snapshot, so Raft can only serve the repaired
    /// tree and a restart no longer needs orphan removal enabled.
    /// This must stay between `setLogStore` above and `launchRaftServer` below: throwing here is a
    /// clean startup failure, whereas failing later inside `KeeperStateMachine::preprocessBatch` would
    /// `abort()` the process.
    if (auto conflict = state_machine->findOrphanConflictInLogTail(
            state_machine->last_commit_index() + 1, last_log_idx_on_disk.load() + 1))
    {
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Orphaned nodes were removed while loading the snapshot at index {}, but local log entry {}{}{} cannot be replayed on top "
            "of the repaired tree: {}{}. Replaying it would silently produce a state that differs from the rest of the cluster, and "
            "digest checking is disabled. Refusing to start. Recover this node from a healthy peer (stop it, remove its coordination "
            "directory and let it re-sync from the leader), or restore its snapshots and changelog from a backup. Setting "
            "'keeper_server.remove_orphaned_nodes_on_startup' back to false restores the original snapshot-load error",
            state_machine->last_commit_index(),
            conflict->log_idx,
            conflict->op_num.empty() ? "" : fmt::format(" ({})", conflict->op_num),
            conflict->request_path.empty() ? "" : fmt::format(" on '{}'", conflict->request_path),
            conflict->reason,
            conflict->subtree_root.empty() ? "" : fmt::format(" (removed subtree rooted at '{}')", conflict->subtree_root));
    }

    if (state_machine->last_commit_index() >= last_log_idx_on_disk)
    {
        LOG_INFO(log, "No log preprocessing needed (last_commit_index={} >= last_log_idx_on_disk={})", state_machine->last_commit_index(), last_log_idx_on_disk.load());
        keeper_context->setLocalLogsPreprocessed();
    }

    loadLatestConfig();

    last_local_config = state_manager->parseServersConfiguration(config, true, coordination_settings[CoordinationSetting::async_replication]).cluster_config;

    launchRaftServer(config, enable_ipv6);

    keeper_context->setServerState(KeeperContext::Phase::RUNNING);
}

void KeeperServer::shutdownRaftServer()
{
    size_t timeout = keeper_context->getCoordinationSettings()[CoordinationSetting::shutdown_timeout].totalSeconds();

    stopLeaderMetricsPolling();

    if (!raft_instance)
    {
        LOG_INFO(log, "RAFT doesn't start, shutdown not required");
        return;
    }

    raft_instance->shutdown();

    keeper_context->setServerState(KeeperContext::Phase::SHUTDOWN);

    if (create_snapshot_on_exit)
    {
        nuraft::raft_server::create_snapshot_options options;
        options.serialize_commit_ = true;
        raft_instance->create_snapshot(options);
    }

    for (const auto & asio_listener : asio_listeners)
    {
        if (asio_listener)
        {
            asio_listener->stop();
            asio_listener->shutdown();
        }
    }

    if (asio_service)
    {
        asio_service->stop();
        size_t count = 0;
        while (asio_service->get_active_workers() != 0 && count < timeout * 100)
        {
            std::this_thread::sleep_for(10ms);
            count++;
        }
    }

    if (asio_service->get_active_workers() != 0)
        LOG_WARNING(log, "Failed to shutdown RAFT server in {} seconds", timeout);

    /// Raft callbacks run on the asio workers and use the server, so it is released only after the workers are stopped.
    raft_instance.reset();
}


void KeeperServer::shutdown()
{
    shutdownRaftServer();
    nuraft::snapshot_io_mgr::shutdown_instance();
    state_manager->flushAndShutDownLogStore();
    state_machine->shutdownStorage();
}


void KeeperServer::putLocalReadRequests(const KeeperRequestsForSessions & requests)
{
    for (const auto & request_for_session : requests)
    {
        if (!request_for_session.request->isReadRequest())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot process non-read request locally");
    }

    if (raft_instance)
    {
        std::lock_guard lock(session_touches_mutex);
        if (!isLeader())
        {
            for (const auto & request_for_session : requests)
            {
                if (request_for_session.session_id >= 0)
                    pending_session_touches.insert(request_for_session.session_id);
            }
        }
    }

    state_machine->processReadRequests(requests);
}

std::string KeeperServer::takeSessionTouches()
{
    std::unordered_set<int64_t> session_touches;
    {
        std::lock_guard lock(session_touches_mutex);
        if (pending_session_touches.empty())
            return {};

        session_touches.swap(pending_session_touches);
    }

    WriteBufferFromOwnString buf;
    writeString(SESSION_TOUCHES_METADATA_MAGIC, buf);
    writeBinaryLittleEndian(static_cast<UInt8>(CURRENT_SESSION_TOUCHES_METADATA_VERSION), buf);
    writeBinaryLittleEndian(static_cast<UInt64>(session_touches.size()), buf);
    for (int64_t session_id : session_touches)
        writeBinaryLittleEndian(session_id, buf);

    return buf.str();
}

void KeeperServer::applySessionTouches(std::string_view metadata)
{
    if (metadata.size() < SESSION_TOUCHES_METADATA_HEADER_SIZE
        || !metadata.starts_with(SESSION_TOUCHES_METADATA_MAGIC))
        return;

    ReadBufferFromMemory in(metadata.substr(SESSION_TOUCHES_METADATA_MAGIC.size()));
    UInt8 version = 0;
    readBinaryLittleEndian(version, in);
    if (static_cast<SessionTouchesMetadataVersion>(version) != CURRENT_SESSION_TOUCHES_METADATA_VERSION)
        return;

    UInt64 count = 0;
    readBinaryLittleEndian(count, in);
    if (count > (metadata.size() - SESSION_TOUCHES_METADATA_HEADER_SIZE) / sizeof(Int64))
    {
        LOG_WARNING(
            log,
            "Ignoring malformed Keeper session touches metadata with {} sessions and {} bytes",
            count,
            metadata.size());
        return;
    }

    const size_t expected_size = SESSION_TOUCHES_METADATA_HEADER_SIZE + sizeof(Int64) * count;
    if (metadata.size() != expected_size)
    {
        LOG_WARNING(
            log,
            "Ignoring malformed Keeper session touches metadata: expected {} bytes, got {}",
            expected_size,
            metadata.size());
        return;
    }

    std::vector<int64_t> session_ids(count);
    for (auto & session_id : session_ids)
        readBinaryLittleEndian(session_id, in);

    std::lock_guard lock(received_session_touches_mutex);
    received_session_touches.insert(session_ids.begin(), session_ids.end());
}

RaftAppendResult KeeperServer::putRequestBatch(const KeeperRequestsForSessions & requests_for_sessions)
{
    KeeperRequestBatch batch;
    batch.requests = requests_for_sessions;
    auto entries = KeeperStateMachine::serializeRequestBatch(batch, keeper_context->getCoordinationSettings()[CoordinationSetting::write_log_entry_version]);

    return raft_instance->append_entries(entries);
}

bool KeeperServer::isLeader() const
{
    return raft_instance && raft_instance->is_leader();
}

bool KeeperServer::isObserver() const
{
    auto srv_config = state_manager->get_srv_config();
    return srv_config->is_learner();
}

bool KeeperServer::isFollower() const
{
    return !isLeader() && !isObserver();
}

bool KeeperServer::isLeaderAlive() const
{
    return raft_instance && raft_instance->is_leader_alive();
}

bool KeeperServer::isExceedingMemorySoftLimit() const
{
    if (!is_standalone_keeper)
        return false;
    Int64 mem_soft_limit = keeper_context->getKeeperMemorySoftLimit();
    return mem_soft_limit > 0 && std::max(total_memory_tracker.get(), total_memory_tracker.getRSS()) >= mem_soft_limit;
}

KeeperServer::RespondingCounts KeeperServer::getRespondingCounts() const
{
    return raft_instance->getRespondingCounts();
}

void KeeperServer::startLeaderUptimeMetrics()
{
    leader_since_ms = getNowMonotonicMs();
}

void KeeperServer::stopLeaderUptimeMetrics()
{
    leader_since_ms = 0;
}

std::optional<uint64_t> KeeperServer::getLeaderUptimeMetrics() const
{
    const UInt64 leader_since = leader_since_ms.load();
    if (leader_since == 0)
        return {};

    return getNowMonotonicMs() - leader_since;
}

void KeeperServer::startLeaderMetricsPolling(int32_t poll_interval_ms)
{
    nuraft::timer_task<void>::executor task_function = [this]
    {
        collectLeaderMetrics();
    };

    {
        std::lock_guard lock(leader_unavailable_metrics_mutex);
        leader_unavailable_poll_interval_ms = std::max(poll_interval_ms, min_leader_metrics_poll_interval_ms);
        leader_unavailable_polling_task.emplace(nuraft::cs_new<nuraft::timer_task<void>>(task_function));
    }

    collectLeaderMetrics();
}

void KeeperServer::stopLeaderMetricsPolling()
{
    std::lock_guard lock(leader_unavailable_metrics_mutex);
    leader_unavailable_polling_task.reset();
}

void KeeperServer::collectLeaderMetrics()
{
    nuraft::ptr<nuraft::delayed_task> polling_task;
    int32_t poll_interval_ms = 0;
    {
        std::lock_guard lock(leader_unavailable_metrics_mutex);
        if (!leader_unavailable_polling_task)
            return;

        const UInt64 now_ms = getNowMonotonicMs();
        if (!raft_instance->is_leader_alive())
        {
            if (leader_unavailable_since_ms == 0)
                leader_unavailable_since_ms = now_ms;
            if (election_since_ms == 0)
                election_since_ms = now_ms;
        }
        else
        {
            const bool is_leader = raft_instance->is_leader();
            if (leader_unavailable_since_ms != 0 && is_leader)
            {
                last_leader_unavailable_time_ms = now_ms - leader_unavailable_since_ms;
                sum_leader_unavailable_time_ms += *last_leader_unavailable_time_ms;
                ++cnt_leader_unavailable_time;
            }
            leader_unavailable_since_ms = 0;

            /// NuRaft changes the local leader state before invoking the
            /// BecomeLeader callback. Preserve a locally observed election
            /// window for finishLeaderElectionMetrics to consume from that
            /// callback; a live leader on another node ends the window here.
            if (!is_leader)
                election_since_ms = 0;
        }

        polling_task = *leader_unavailable_polling_task;
        poll_interval_ms = leader_unavailable_poll_interval_ms;
    }

    /// The optional is the authoritative stopped state. If shutdown resets it
    /// between releasing the lock and scheduling this task, its callback returns
    /// without scheduling another poll.
    asio_service->schedule(polling_task, poll_interval_ms);
}

void KeeperServer::finishLeaderElectionMetrics()
{
    std::lock_guard lock(leader_unavailable_metrics_mutex);
    if (election_since_ms == 0)
        return;

    const UInt64 now_ms = getNowMonotonicMs();
    last_leader_election_time_ms = now_ms - election_since_ms;
    sum_election_time_ms += *last_leader_election_time_ms;
    ++cnt_election_time;
    election_since_ms = 0;
}

void KeeperServer::resetLeaderMetrics()
{
    std::lock_guard lock(leader_unavailable_metrics_mutex);
    leader_unavailable_since_ms = 0;
    election_since_ms = 0;
    sum_leader_unavailable_time_ms = 0;
    cnt_leader_unavailable_time = 0;
    last_leader_unavailable_time_ms.reset();
    sum_election_time_ms = 0;
    cnt_election_time = 0;
    last_leader_election_time_ms.reset();
}

/// Waits for the local log replay, one thread at a time and only up to a deadline, because an
/// unbounded wait on a thread of the Raft event loop would stop the loop.
void KeeperServer::waitForLocalLogsPreprocessing()
{
    if (thread_waiting_for_local_logs_preprocessing.exchange(true))
    {
        LOG_TRACE(log, "Logs not preprocessed, ProcessReq callback: another thread is already waiting for preprocessing");
        return;
    }

    SCOPE_EXIT(thread_waiting_for_local_logs_preprocessing.store(false));
    CurrentMetrics::Increment waiting_metric_increment{CurrentMetrics::KeeperRaftThreadsWaitingForLogsPreprocessing};

    /// Mark the node busy for NuRaft's election timeout while this thread waits; a thread turned away
    /// above does not touch the flag here.
    raft_instance->setServingRequest(true);
    SCOPE_EXIT(raft_instance->setServingRequest(false));

    FailPointInjection::pauseFailPoint(FailPoints::keeper_local_logs_preprocessing_wait);

    /// One heartbeat less than the smaller Raft limit, past which the leader stops waiting for the answer.
    const auto raft_limits = nuraft::raft_server::get_raft_limits();
    const uint64_t heartbeats_to_wait = std::min<uint64_t>(raft_limits.response_limit_, raft_limits.reconnect_limit_);
    const uint64_t wait_timeout_ms = static_cast<uint64_t>(raft_instance->get_current_params().heart_beat_interval_)
        * (heartbeats_to_wait > 1 ? heartbeats_to_wait - 1 : 0);

    LOG_TRACE(log, "Logs not preprocessed, ProcessReq callback: waiting for preprocessing");
    bool preprocessed = keeper_context->waitLocalLogsPreprocessedOrShutdown(wait_timeout_ms);
    LOG_TRACE(log, "Logs not preprocessed, ProcessReq callback: stopped waiting for preprocessing, preprocessed={}", preprocessed);
}

nuraft::cb_func::ReturnCode KeeperServer::callbackFunc(nuraft::cb_func::Type type, nuraft::cb_func::Param * param)
{
    /// We / nuraft currently don't have a good way to recover from exceptions here, the whole
    /// server crashes if this throws. So we suppress MEMORY_LIMIT_EXCEEDED and take the risk of OOM.
    /// The soft limit check in KeeperRequestDispatcher should mostly keep memory in check.
    /// (Although that check is not always applied on the correct node - a request we're applying
    ///  here could come from the dispatcher on another node.)
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    if (type == nuraft::cb_func::BecomeLeader || type == nuraft::cb_func::BecomeFollower)
    {
        session_expiry_queue_refreshed_for_leadership = false;
        /// Do not carry pending touches into another leadership term.
        {
            std::lock_guard lock(session_touches_mutex);
            pending_session_touches.clear();
        }
        {
            std::lock_guard lock(received_session_touches_mutex);
            received_session_touches.clear();
        }
    }

    if (type == nuraft::cb_func::BecomeLeader)
    {
        startLeaderUptimeMetrics();
        finishLeaderElectionMetrics();
    }
    else if (type == nuraft::cb_func::BecomeFollower)
    {
        stopLeaderUptimeMetrics();
    }
    else if (type == nuraft::cb_func::RejectedCommittedLogRollback)
    {
        const auto & args = *static_cast<nuraft::cb_func::RejectedCommittedLogRollbackArgs *>(param->ctx);

        ProfileEvents::increment(ProfileEvents::KeeperRejectedCommittedLogRollback);

        LOG_ERROR(
            log,
            "Refused an `append_entries` request from server {} (term {}) which would have rolled back already "
            "committed logs: it wanted to overwrite starting at log index {}, but this node's commit indices are "
            "already at quick={}, state machine={} (its own last log index is {}, log store start index is {}). "
            "This most likely means that server {} is not a legitimate leader for this term: it may have "
            "(re)started with an empty or stale data directory, or the cluster configuration has a duplicated or "
            "mismatched server id that let it win an election without a genuine majority of votes. The refusal is "
            "kept only in memory, so server {} can still install its snapshot over this node's data, for example "
            "after this node restarts.",
            args.reqSrc,
            args.reqTerm,
            args.logIdx,
            args.quickCommitIndex,
            args.smCommitIndex,
            args.myLastLogIdx,
            args.logStoreStartIndex,
            args.reqSrc,
            args.reqSrc);

        return nuraft::cb_func::ReturnCode::Ok;
    }

    if (is_recovering)
    {
        const auto finish_recovering = [&]
        {
            auto new_params = raft_instance->get_current_params();
            new_params.custom_commit_quorum_size_ = 0;
            new_params.custom_election_quorum_size_ = 0;
            raft_instance->update_params(new_params);

            LOG_INFO(log, "Recovery is done. You can continue using cluster normally.");
            is_recovering = false;
        };

        switch (type)
        {
            case nuraft::cb_func::HeartBeat:
            {
                if (raft_instance->isClusterHealthy())
                    finish_recovering();
                break;
            }
            case nuraft::cb_func::NewConfig:
            {
                // Apply the manually set config when in recovery mode
                // NuRaft will commit but skip the reconfigure if the current
                // config is the same as the committed one
                // Because we manually set the config to commit
                // we need to call the reconfigure also
                uint64_t log_idx = *static_cast<uint64_t *>(param->ctx);

                auto config = state_manager->load_config();
                if (log_idx == config->get_log_idx())
                {
                    raft_instance->forceReconfigure(config);

                    // Single node cluster doesn't need to wait for any other nodes
                    // so we can finish recovering immediately after applying
                    // new configuration
                    if (config->get_servers().size() == 1)
                        finish_recovering();
                }

                break;
            }
            case nuraft::cb_func::ProcessReq:
                // we don't accept requests from our peers or clients
                // while in recovery mode
                return nuraft::cb_func::ReturnCode::ReturnNull;
            default:
                break;
        }
    }

    /// On startup we usually have a snapshot followed by lots of log entries (~snapshot_distance).
    /// Logically, startup is supposed to apply snapshot and `preprocess` all log entries above
    /// it, adding the requests to KeeperStorage's UncommittedState. Then let nuraft's commit
    /// callback eventually tells us which (what prefix) of the entries are committed, and we
    /// `process` them, moving nodes from UncommittedState into the main container.
    /// But there's a problem: preprocessing lots of requests without committing them makes
    /// UncommittedState use a lot of memory. Usually almost all entries that we need to
    /// preprocess on startup have already been committed before this server restarted
    /// (uncommitted entries are usually limited by nuraft_max_uncommitted_log_entries);
    /// but we don't store commit point persistently, so we don't know how many entries are safe
    /// to commit right away.
    /// So we do this hacky dance:
    ///  1. Apply snapshot and start nuraft server without preprocessing uncommitted requests.
    ///     !keeper_context->localLogsPreprocessed() indicates that we're in this state.
    ///  2. In this state, we reject or manipulate NuRaft's requests to mostly avoid appending new
    ///     log entries to our log store, while still allowing nuraft to successfully elect a leader
    ///     and commit (or discard) our pre-existing log entries. During this phase, commit callback
    ///     runs both `preprocess` and `process`.
    ///  3. When nuraft reports that all pre-existing log entries were committed, we preprocess the
    ///     remaining log entries (if any were added after startup, despite the above), set
    ///     keeper_context->localLogsPreprocessed() to true, and the server becomes fully operational.
    /// This code right here does (2) and (3).
    /// TODO: A probably-simpler way to solve this is to store last committed log_idx inside log entry.
    ///       Then on startup we can read the last log entry, get commit point from it, and
    ///       prepare+commit entries up to that point, and prepare entries above.
    ///       Then in commit callback skip processing the entries that were already processed at startup.
    ///       Remove localLogsPreprocessed and the whole dance.
    if (!keeper_context->localLogsPreprocessed())
    {
        const auto preprocess_logs = [&]
        {
            auto lock = raft_instance->lockRaft();

            if (keeper_context->localLogsPreprocessed())
                return;

            keeper_context->setLocalLogsPreprocessed();
            auto log_store = state_manager->load_log_store();
            chassert(state_machine->getLogStore() != nullptr);
            state_machine->preprocessUncommittedLogEntries(
                state_machine->last_commit_index() + 1, log_store->next_slot(), /*lock_mutex=*/true);
        };

        switch (type)
        {
            case nuraft::cb_func::PreAppendLogLeader:
            {
                /// we cannot preprocess anything new as leader because we don't have up-to-date in-memory state
                /// until we preprocess all stored logs
                return nuraft::cb_func::ReturnCode::ReturnNull;
            }
            case nuraft::cb_func::ProcessReq:
            {
                auto & req = *static_cast<nuraft::req_msg *>(param->ctx);

                if (req.get_type() != nuraft::msg_type::append_entries_request)
                    break;

                if (req.log_entries().empty())
                    break;

                LOG_TRACE(
                    log,
                    "Logs not preprocessed, ProcessReq callback with {} entries, last_commit_index={}, last_log_idx_on_disk={}, "
                    "isCommitInProgress={}, get_target_committed_log_idx={}",
                    req.log_entries().size(),
                    state_machine->last_commit_index(),
                    last_log_idx_on_disk.load(),
                    raft_instance->isCommitInProgress(),
                    raft_instance->get_target_committed_log_idx());

                /// maybe we got snapshot installed
                if (state_machine->last_commit_index() >= last_log_idx_on_disk && !raft_instance->isCommitInProgress())
                {
                    LOG_TRACE(log, "Logs not preprocessed, ProcessReq callback: preprocessing logs");
                    /// preprocessing of local logs can take some time and we don't want election to
                    /// start during that time so we set serving requests to avoid elections on timeout
                    raft_instance->setServingRequest(true);
                    SCOPE_EXIT(raft_instance->setServingRequest(false));
                    preprocess_logs();
                }
                /// we don't want to append new logs if we are committing local logs
                else if (raft_instance->get_target_committed_log_idx() >= last_log_idx_on_disk)
                {
                    waitForLocalLogsPreprocessing();
                }
                else
                {
                    LOG_TRACE(log, "Logs not preprocessed, ProcessReq callback: ignoring");
                }

                break;
            }
            case nuraft::cb_func::GotAppendEntryReqFromLeader:
            {
                auto & req = *static_cast<nuraft::req_msg *>(param->ctx);

                if (req.log_entries().empty())
                    break;

                LOG_TRACE(log, "Logs not preprocessed, GotAppendEntryReqFromLeader callback with last_log_idx={}, current last_log_idx_on_disk={}, dropping {} entries from the request", req.get_last_log_idx(), last_log_idx_on_disk.load(), req.log_entries().size());

                /// we need to rollback some local logs so we set last_log_idx_on_disk
                /// to the last common log index from leader
                ///
                /// This is not ideal: the entries don't actually get removed from log store until
                /// after preprocess_logs() preprocesses them. raft_server::handle_append_entries
                /// doesn't truncate the log if log_entries() is empty, and we clear() it below.
                /// So we waste time preprocessing entries that are doomed to be rolled back by the
                /// next append_entries message from leader. At least the number of such entries is
                /// roughly upper-bounded by nuraft_max_uncommitted_log_entries (only truly
                /// uncommitted entries can be rolled back).
                if (req.get_last_log_idx() < last_log_idx_on_disk)
                    last_log_idx_on_disk = req.get_last_log_idx();

                /// if local logs detects invalid entry from leader we don't want to allow
                /// leader to continue committing new logs
                /// so we clear all new log entries until all local logs are processed
                req.log_entries().clear();

                break;
            }
            case nuraft::cb_func::StateMachineExecution:
            {
                if (state_machine->last_commit_index() >= last_log_idx_on_disk)
                    preprocess_logs();
                break;
            }
            default:
                break;
        }
    }

    const auto follower_preappend = [&](const auto & entry)
    {
        if (entry->get_val_type() != nuraft::app_log)
            return nuraft::cb_func::ReturnCode::Ok;

        try
        {
            state_machine->parseRequestBatch(entry->get_buf(), /*final=*/false, nullptr, nullptr, entry.get());
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to parse request from log entry");
            throw;
        }
        return nuraft::cb_func::ReturnCode::Ok;

    };

    if (initialized_flag)
    {
        switch (type)
        {
            // This event is called before a single log is appended to the entry on the leader node
            case nuraft::cb_func::PreAppendLogLeader:
            {
                // we are relying on the fact that request are being processed under a mutex
                // and not a RW lock
                auto & entry = *static_cast<LogEntryPtr *>(param->ctx);

                chassert(entry->get_val_type() == nuraft::app_log);

                auto entry_buf = entry->get_buf_ptr();

                KeeperStateMachine::ZooKeeperLogSerializationVersion serialization_version = {};
                size_t patched_fields_offset = 0;
                auto batch = state_machine->parseRequestBatch(
                    *entry_buf, /*final=*/false, &serialization_version, &patched_fields_offset, entry.get());

                /// Take a run of consecutive zxids for the batch; request i gets zxid first_zxid + i.
                batch->first_zxid = state_machine->getNextZxid();
                auto digest_after_preprocessing = state_machine->preprocessBatch(*batch, /*lock_mutex=*/ true);
                if (!digest_after_preprocessing)
                    return nuraft::cb_func::ReturnCode::ReturnNull;

                batch->digest = *digest_after_preprocessing;
                batch->committed_log_idx = static_cast<int64_t>(state_machine->last_commit_index());

                /// older versions of Keeper can send logs that are missing some fields
                size_t bytes_missing = 0;
                if (serialization_version < KeeperStateMachine::ZooKeeperLogSerializationVersion::WITH_TIME)
                    bytes_missing += sizeof(int64_t) /*time*/;

                if (serialization_version < KeeperStateMachine::ZooKeeperLogSerializationVersion::WITH_ZXID_DIGEST)
                    bytes_missing += sizeof(int64_t) /*zxid*/ + sizeof(uint8_t) /*digest version*/ + sizeof(uint64_t) /*digest value*/;

                if (bytes_missing != 0)
                {
                    auto new_buffer = nuraft::buffer::alloc(entry_buf->size() + bytes_missing);
                    memcpy(new_buffer->data_begin(), entry_buf->data_begin(), entry_buf->size());
                    entry_buf = std::move(new_buffer);
                    entry = nuraft::cs_new<nuraft::log_entry>(entry->get_term(), entry_buf, entry->get_val_type());
                }

                KeeperStateMachine::patchSerializedRequestBatch(*entry_buf, serialization_version, patched_fields_offset, *batch);

                return nuraft::cb_func::ReturnCode::Ok;
            }
            case nuraft::cb_func::PreAppendLogFollower:
            {
                const auto & entry = *static_cast<LogEntryPtr *>(param->ctx);
                return follower_preappend(entry);
            }
            case nuraft::cb_func::AppendLogFailed:
            {
                // we are relying on the fact that request are being processed under a mutex
                // and not a RW lock
                auto & entry = *static_cast<LogEntryPtr *>(param->ctx);

                chassert(entry->get_val_type() == nuraft::app_log);

                auto & entry_buf = entry->get_buf();
                auto batch = state_machine->parseRequestBatch(entry_buf, true, nullptr, nullptr, entry.get());
                state_machine->rollbackRequestBatch(*batch, true);
                return nuraft::cb_func::ReturnCode::Ok;
            }
            default:
                return nuraft::cb_func::ReturnCode::Ok;
        }
    }

    size_t last_commited = state_machine->last_commit_index();
    size_t next_index = state_manager->getLogStore()->next_slot();
    bool commited_store = false;
    if (next_index < last_commited || next_index - last_commited <= 1)
        commited_store = true;

    auto set_initialized = [this]
    {
        {
            std::lock_guard lock(initialized_mutex);
            initialized_flag = true;
        }
        initialized_cv.notify_all();
    };

    switch (type)
    {
        case nuraft::cb_func::BecomeLeader:
        {
            /// We become leader and store is empty or we already committed it
            if (commited_store || initial_batch_committed)
                set_initialized();
            return nuraft::cb_func::ReturnCode::Ok;
        }
        case nuraft::cb_func::BecomeFollower:
        case nuraft::cb_func::GotAppendEntryReqFromLeader:
        {
            if (param->leaderId != -1)
            {
                auto leader_index = raft_instance->get_leader_committed_log_idx();
                auto our_index = raft_instance->get_committed_log_idx();
                /// This may happen when we start RAFT cluster from scratch.
                /// Node first became leader, and after that some other node became leader.
                /// BecameFresh for this node will not be called because it was already fresh
                /// when it was leader.
                if (leader_index < our_index + keeper_context->getCoordinationSettings()[CoordinationSetting::fresh_log_gap])
                    set_initialized();
            }
            return nuraft::cb_func::ReturnCode::Ok;
        }
        case nuraft::cb_func::BecomeFresh:
        {
            set_initialized(); /// We are fresh follower, ready to serve requests.
            return nuraft::cb_func::ReturnCode::Ok;
        }
        case nuraft::cb_func::InitialBatchCommited:
        {
            if (param->myId == param->leaderId) /// We have committed our log store and we are leader, ready to serve requests.
                set_initialized();
            initial_batch_committed = true;
            return nuraft::cb_func::ReturnCode::Ok;
        }
        case nuraft::cb_func::PreAppendLogLeader:
        {
            return nuraft::cb_func::ReturnCode::ReturnNull;
        }
        case nuraft::cb_func::PreAppendLogFollower:
        {
            const auto & entry = *static_cast<LogEntryPtr *>(param->ctx);
            return follower_preappend(entry);
        }
        case nuraft::cb_func::ReceivedMisbehavingMessage:
        {
            auto & req = *static_cast<nuraft::req_msg *>(param->ctx);

            if (req.get_src() == server_id)
            {
                LOG_FATAL
                (
                    log,
                    "Raft received its own message intended for another peer, this indicates misconfiguration; server_id: {}, src: {}, dst: {}",
                    server_id,
                    req.get_src(),
                    req.get_dst()
                );
                std::terminate();
            }

            return nuraft::cb_func::ReturnCode::Ok;
        }
        default: /// ignore other events
            return nuraft::cb_func::ReturnCode::Ok;
    }
}

void KeeperServer::waitInit()
{
    std::unique_lock lock(initialized_mutex);

    int64_t timeout = keeper_context->getCoordinationSettings()[CoordinationSetting::startup_timeout].totalMilliseconds();
    if (!initialized_cv.wait_for(lock, saturatedWaitMilliseconds(timeout), [&] { return initialized_flag.load(); }))
        LOG_WARNING(log, "Failed to wait for RAFT initialization in {}ms, will continue in background", timeout);
}

std::vector<int64_t> KeeperServer::getDeadSessions()
{
    if (!session_expiry_queue_refreshed_for_leadership)
    {
        state_machine->touchAllSessions();
        session_expiry_queue_refreshed_for_leadership = true;
        return {};
    }

    std::unordered_set<int64_t> session_touches;
    {
        std::lock_guard lock(received_session_touches_mutex);
        session_touches.swap(received_session_touches);
    }

    if (!session_touches.empty())
        state_machine->touchSessions({session_touches.begin(), session_touches.end()});

    auto dead_sessions = state_machine->getDeadSessions();
    if (!dead_sessions.empty())
    {
        /// A touch received after the batch was taken must also prevent expiration in this check.
        std::lock_guard lock(received_session_touches_mutex);
        std::erase_if(dead_sessions, [&](int64_t session_id) TSA_REQUIRES(received_session_touches_mutex)
        {
            return received_session_touches.contains(session_id);
        });
    }
    return dead_sessions;
}

KeeperServer::ConfigUpdateState KeeperServer::applyConfigUpdate(
    const ClusterUpdateAction & action, bool last_command_was_leader_change)
{
    using enum ConfigUpdateState;
    ProfiledExclusiveLock _(server_write_mutex, ProfileEvents::KeeperServerWriteLockWaitMicroseconds);

    if (const auto * add = std::get_if<AddRaftServer>(&action))
    {
        if (raft_instance->get_srv_config(add->id) != nullptr)
            return Accepted;

        auto resp = raft_instance->add_srv(static_cast<nuraft::srv_config>(*add));
        resp->get();
        return resp->get_accepted() ? Accepted : Declined;
    }
    if (const auto * remove = std::get_if<RemoveRaftServer>(&action))
    {
        // This corner case is the most problematic. Issue follows: if we agree on a number
        // of commands but don't commit them on leader, and then issue a leadership change via
        // yield/request, leader can pause writes before all commits, therefore commands will be lost
        // (leadership change is not synchronized with committing in NuRaft).
        // However, waiting till some commands get _committed_ instead of _agreed_ is a hard task
        // regarding current library design, and this brings lots of levels of complexity
        // (see https://github.com/ClickHouse/ClickHouse/pull/53481 history). So, a compromise here
        // is a timeout before issuing a leadership change with an ability to change if user knows they
        // have a particularly slow network.
        if (remove->id == raft_instance->get_leader())
        {
            if (!last_command_was_leader_change)
                return WaitBeforeChangingLeader;

            if (isLeader())
                raft_instance->yield_leadership();
            else
                raft_instance->request_leadership();
            return Declined;
        }

        if (raft_instance->get_srv_config(remove->id) == nullptr)
            return Accepted;

        auto resp = raft_instance->remove_srv(remove->id);
        resp->get();
        return resp->get_accepted() ? Accepted : Declined;
    }
    if (const auto * update = std::get_if<UpdateRaftServerPriority>(&action))
    {
        auto ptr = raft_instance->get_srv_config(update->id);

        /// Removed after this update was validated
        if (ptr == nullptr)
        {
            LOG_INFO(log, "Skipping {}: the server is not in the Raft configuration anymore", action);
            return Accepted;
        }
        if (ptr->get_priority() == update->priority)
            return Accepted;

        raft_instance->set_priority_v2(update->id, update->priority);
        return Accepted;
    }
    if (const auto * transfer_leader = std::get_if<TransferLeadership>(&action))
    {
        if (raft_instance->request_leadership(transfer_leader->target_server_id))
            return Accepted;
        else
            return Declined;
    }
    std::unreachable();
}

ClusterUpdateActions KeeperServer::getRaftConfigurationDiff(const Poco::Util::AbstractConfiguration & config)
{
    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();
    auto diff = state_manager->getRaftConfigurationDiff(config, coordination_settings);

    if (!diff.empty())
    {
        ProfiledExclusiveLock lock(server_write_mutex, ProfileEvents::KeeperServerWriteLockWaitMicroseconds);
        last_local_config = state_manager->parseServersConfiguration(config, true, coordination_settings[CoordinationSetting::async_replication]).cluster_config;
    }

    return diff;
}

void KeeperServer::applyConfigUpdateWithReconfigDisabled(const ClusterUpdateAction& action)
{
    ProfiledExclusiveLock server_write_lock(server_write_mutex, ProfileEvents::KeeperServerWriteLockWaitMicroseconds);
    if (is_recovering) return;
    constexpr auto sleep_time = 500ms;

    LOG_INFO(log, "Will try to apply {}", action);

    auto applied = [&] { LOG_INFO(log, "Applied {}", action); };
    auto not_leader = [&] { LOG_INFO(log, "Not leader anymore, aborting"); };
    auto backoff_on_refusal = [&](size_t i) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        LOG_INFO(log, "Update was not accepted (try {}), backing off for {}", i + 1, sleep_time * (i + 1));
        server_write_lock.unlock();
        std::this_thread::sleep_for(sleep_time * (i + 1));
        server_write_lock.lock();
    };

    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();
    if (const auto * add = std::get_if<AddRaftServer>(&action))
    {
        for (size_t i = 0; i < coordination_settings[CoordinationSetting::configuration_change_tries_count] && !is_recovering; ++i)
        {
            if (raft_instance->get_srv_config(add->id) != nullptr)
                return applied(); // NOLINT
            if (!isLeader())
                return not_leader(); // NOLINT
            if (!raft_instance->add_srv(static_cast<nuraft::srv_config>(*add))->get_accepted())
                backoff_on_refusal(i);
        }
    }
    else if (const auto * remove = std::get_if<RemoveRaftServer>(&action))
    {
        if (remove->id == state_manager->server_id())
        {
            LOG_INFO(log,
                "Trying to remove leader node (ourself), so will yield leadership and some other node "
                "(new leader) will try to remove us. "
                "Probably you will have to run SYSTEM RELOAD CONFIG on the new leader node");
            raft_instance->yield_leadership();
            return;
        }

        for (size_t i = 0; i < coordination_settings[CoordinationSetting::configuration_change_tries_count] && !is_recovering; ++i)
        {
            if (raft_instance->get_srv_config(remove->id) == nullptr)
                return applied(); // NOLINT
            if (!isLeader())
                return not_leader(); // NOLINT
            if (!raft_instance->remove_srv(remove->id)->get_accepted())
                backoff_on_refusal(i);
        }
    }
    else if (const auto * update = std::get_if<UpdateRaftServerPriority>(&action))
    {
        raft_instance->set_priority_v2(update->id, update->priority);
        return;
    }

    throw Exception(ErrorCodes::RAFT_ERROR,
        "Configuration change {} was not accepted by Raft after {} retries",
        action, coordination_settings[CoordinationSetting::configuration_change_tries_count].value);
}

bool KeeperServer::waitForConfigUpdateWithReconfigDisabled(const ClusterUpdateAction& action)
{
    if (is_recovering) return false;
    constexpr auto sleep_time = 500ms;

    LOG_INFO(log, "Will try to wait for {}", action);

    auto applied = [&] { LOG_INFO(log, "Applied {}", action); return true; };
    auto became_leader = [&] { LOG_INFO(log, "Became leader, aborting"); return false; };
    auto backoff = [&](size_t i) { std::this_thread::sleep_for(sleep_time * (i + 1)); };

    const auto & coordination_settings = keeper_context->getFixedCoordinationSettings();
    if (const auto* add = std::get_if<AddRaftServer>(&action))
    {
        for (size_t i = 0; i < coordination_settings[CoordinationSetting::configuration_change_tries_count] && !is_recovering; ++i)
        {
            if (raft_instance->get_srv_config(add->id) != nullptr)
                return applied();
            if (isLeader())
                return became_leader();
            backoff(i);
        }
    }
    else if (const auto* remove = std::get_if<RemoveRaftServer>(&action))
    {
        for (size_t i = 0; i < coordination_settings[CoordinationSetting::configuration_change_tries_count] && !is_recovering; ++i)
        {
            if (raft_instance->get_srv_config(remove->id) == nullptr)
                return applied();
            if (isLeader())
                return became_leader();
            backoff(i);
        }
    }
    else if (std::holds_alternative<UpdateRaftServerPriority>(action))
        return true;

    return false;
}

Keeper4LWInfo KeeperServer::getPartiallyFilled4LWInfo() const
{
    Keeper4LWInfo result{};
    result.is_leader = raft_instance->is_leader();

    auto srv_config = state_manager->get_srv_config();
    result.is_observer = srv_config->is_learner();

    result.is_follower = !result.is_leader && !result.is_observer;
    result.has_leader = result.is_leader || isLeaderAlive();
    result.learner_count = 0;
    result.follower_count = 0;
    result.synced_follower_count = 0;
    result.synced_non_voting_follower_count = 0;
    if (result.is_leader)
    {
        result.leader_uptime_ms = getLeaderUptimeMetrics();
        {
            std::lock_guard lock(leader_unavailable_metrics_mutex);
            result.sum_leader_unavailable_time_ms = sum_leader_unavailable_time_ms;
            result.cnt_leader_unavailable_time = cnt_leader_unavailable_time;
            result.last_leader_unavailable_time_ms = last_leader_unavailable_time_ms;
            result.sum_election_time_ms = sum_election_time_ms;
            result.cnt_election_time = cnt_election_time;
            result.last_leader_election_time_ms = last_leader_election_time_ms;
        }

        auto counts = getRespondingCounts();
        result.learner_count = counts.learners;
        result.follower_count = counts.followers;
        result.synced_follower_count = counts.synced_followers;
        result.synced_non_voting_follower_count = counts.synced_non_voting_followers;
    }
    result.is_standalone = !result.is_follower && result.follower_count == 0;
    result.is_exceeding_mem_soft_limit = isExceedingMemorySoftLimit();
    result.is_slow_member_backpressure = isSlowMemberBackpressure();
    return result;
}

uint64_t KeeperServer::createSnapshot()
{
    /// serialize_commit_ makes nuraft lock commit_lock_. This guarantees that we issue the read
    /// view on storage in the state that corresponds to `log_idx`, rather than a
    /// more recent state.
    nuraft::raft_server::create_snapshot_options options;
    options.serialize_commit_ = true;
    uint64_t log_idx = raft_instance->create_snapshot(options);
    if (log_idx != 0)
        LOG_INFO(log, "Snapshot creation scheduled with last committed log index {}.", log_idx);
    else
        LOG_WARNING(log, "Failed to schedule snapshot creation task.");
    return log_idx;
}

KeeperLogInfo KeeperServer::getKeeperLogInfo()
{
    KeeperLogInfo log_info;
    auto log_store = state_manager->load_log_store();
    if (log_store)
    {
        const auto & keeper_log_storage = static_cast<const KeeperLogStore &>(*log_store);
        keeper_log_storage.getKeeperLogInfo(log_info);
    }

    if (raft_instance)
    {
        log_info.last_committed_log_idx = raft_instance->get_committed_log_idx();
        log_info.leader_committed_log_idx = raft_instance->get_leader_committed_log_idx();
        log_info.target_committed_log_idx = raft_instance->get_target_committed_log_idx();
        log_info.last_snapshot_idx = raft_instance->get_last_snapshot_idx();
    }

    return log_info;
}

std::vector<KeeperChangelogStatus> KeeperServer::getChangelogsStatus() const
{
    auto log_store = state_manager->load_log_store();
    if (log_store)
        return static_cast<const KeeperLogStore &>(*log_store).getChangelogsStatus();
    return {};
}

bool KeeperServer::requestLeader()
{
    return isLeader() || raft_instance->request_leadership();
}

bool KeeperServer::requestSlowMemberBackpressure(bool enable)
{
    return raft_instance->request_slow_member_backpressure(enable);
}

bool KeeperServer::isSlowMemberBackpressure() const
{
    return raft_instance->get_current_params().slow_member_backpressure_enabled_;
}

int64_t KeeperServer::getLeaderID() const
{
    return raft_instance->get_leader();
}

std::vector<KeeperClusterMemberInfo> KeeperServer::getClusterMembersInfo() const
{
    const auto cluster_config = state_manager->getClusterConfig();
    const auto & servers = cluster_config->get_servers();

    const int32_t leader_id = static_cast<int32_t>(raft_instance->get_leader());
    const uint64_t self_log_idx = raft_instance->get_last_log_idx();

    std::vector<KeeperClusterMemberInfo> result;
    result.reserve(servers.size());
    for (const auto & cfg : servers)
    {
        KeeperClusterMemberInfo info;
        info.server_id = cfg->get_id();
        info.endpoint = cfg->get_endpoint();
        info.is_observer = cfg->is_learner();
        info.priority = cfg->get_priority();
        info.is_leader = (cfg->get_id() == leader_id);
        info.is_self = (cfg->get_id() == server_id);
        if (info.is_self)
            info.last_log_index = self_log_idx;
        result.push_back(std::move(info));
    }

    if (raft_instance->is_leader())
        raft_instance->applyPeerHealthToMembers(result, self_log_idx);

    return result;
}

void KeeperServer::yieldLeadership()
{
    if (isLeader())
        raft_instance->yield_leadership();
}

void KeeperServer::recalculateStorageStats()
{
    state_machine->recalculateStorageStats();
}

std::vector<std::pair<std::string, Int32>> KeeperServer::getExpiredTTLPathsForGarbageCollector(size_t batch_size) const
{
    return state_machine->getExpiredTTLPathsForGarbageCollector(batch_size);
}

std::vector<std::pair<std::string, Int32>> KeeperServer::getContainerCandidatesForGarbageCollector(size_t batch_size, UInt64 max_never_used_interval_ms) const
{
    return state_machine->getContainerCandidatesForGarbageCollector(batch_size, max_never_used_interval_ms);
}

}
