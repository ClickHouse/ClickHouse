#pragma once

#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <chrono>
#include <memory>
#include <mutex>

namespace DB
{

struct LLMDeployment
{
    String name;
    String route;
    String credentials;
    String model;
    UInt64 weight = 1;
    UInt64 max_requests_per_minute = 0;
    UInt64 max_concurrent_requests = 0;
    UInt64 max_tokens_per_minute = 0;
};

struct LLMDeploymentSnapshot
{
    VectorWithMemoryTracking<LLMDeployment> deployments;
    UInt64 version = 0;
};

/// Keeper owns the configuration; admission counters belong to this server.
class LLMDeploymentRegistry
{
    struct AdmissionState
    {
        struct Counters
        {
            std::chrono::steady_clock::time_point window_start{};
            UInt64 requests = 0;
            UInt64 in_flight = 0;
            std::chrono::steady_clock::time_point tokens_window_start{};
            UInt128 tokens = 0;
            bool unknown_usage = false;

            void refreshTokensWindow(std::chrono::steady_clock::time_point now)
            {
                if (now - tokens_window_start >= std::chrono::minutes(1))
                {
                    tokens_window_start = now;
                    tokens = 0;
                    unknown_usage = false;
                }
            }
        };

        std::mutex mutex;
        UnorderedMapWithMemoryTracking<String, Counters> counters;
    };

public:
    class Reservation
    {
    public:
        ~Reservation();

        Reservation(const Reservation &) = delete;
        Reservation & operator=(const Reservation &) = delete;

        void markDispatched()
        {
            dispatched = true;
        }

        void recordUsage(UInt64 input_tokens, UInt64 output_tokens, bool known)
        {
            reported_tokens = UInt128(input_tokens) + output_tokens;
            usage_known = known;
        }

        const LLMDeployment deployment;

    private:
        friend class LLMDeploymentRegistry;
        Reservation(std::shared_ptr<AdmissionState> state_, const LLMDeployment & deployment_, AdmissionState::Counters & counters);
        std::shared_ptr<AdmissionState> state;
        bool dispatched = false;
        UInt128 reported_tokens = 0;
        bool usage_known = false;
        std::chrono::steady_clock::time_point window_start{};
    };

    explicit LLMDeploymentRegistry(String keeper_path_);

    LLMDeploymentSnapshot getSnapshot(ContextPtr context) const;
    void insert(ContextPtr context, const VectorWithMemoryTracking<LLMDeployment> & deployments);
    void remove(ContextPtr context, const String & name);

    std::unique_ptr<Reservation> reserve(const LLMDeploymentSnapshot & snapshot, const String & route);

private:
    String keeper_path;
    std::shared_ptr<AdmissionState> admission = std::make_shared<AdmissionState>();
};

}
