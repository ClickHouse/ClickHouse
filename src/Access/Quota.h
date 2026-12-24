#pragma once

#include <Access/IAccessEntity.h>
#include <Access/Common/QuotaDefs.h>
#include <Access/RolesOrUsersSet.h>
#include <Common/MapWithMemoryTracking.h>
#include <chrono>
#include <optional>


namespace DB
{

/** Quota for resources consumption for specific interval.
  * Used to limit resource usage by user.
  * Quota is applied "softly" - could be slightly exceed, because it is checked usually only on each block of processed data.
  * Besides the predefined counters (`QuotaType`), limits can be defined over arbitrary profile events;
  * those are accounted once per query, at the moment the query finishes (successfully or with an error),
  * so a query that crosses such a limit still finishes and the subsequent queries are rejected.
  * Accumulated values are not persisted and are lost on server restart.
  * Quota is local to server,
  *  but for distributed queries, accumulated values for read rows and bytes
  *  are collected from all participating servers and accumulated locally.
  */
struct Quota : public IAccessEntity
{
    /// Amount of resources available to consume for each duration.
    struct Limits
    {
        std::optional<QuotaValue> max[static_cast<size_t>(QuotaType::MAX)];

        /// Limits over arbitrary profile events, keyed by the event name (e.g. "S3GetObject").
        /// Events are kept by name rather than by `ProfileEvents::Event` so that a quota
        /// referencing an event unknown to this build (e.g. after a downgrade) still loads;
        /// such limits are preserved but have no effect.
        MapWithMemoryTracking<String, QuotaValue> profile_events_max;

        std::chrono::seconds duration = std::chrono::seconds::zero();

        /// Intervals can be randomized (to avoid DoS if intervals for many users end at one time).
        bool randomize_interval = false;

        friend bool operator ==(const Limits & lhs, const Limits & rhs);
        friend bool operator !=(const Limits & lhs, const Limits & rhs) { return !(lhs == rhs); }
    };

    std::vector<Limits> all_limits;

    /// Key to share quota consumption.
    /// Users with the same key share the same amount of resource.
    QuotaKeyType key_type = QuotaKeyType::NONE;

    std::optional<MaskBits> ipv4_prefix_bits;
    std::optional<MaskBits> ipv6_prefix_bits;

    /// Which roles or users should use this quota.
    RolesOrUsersSet to_roles;

    [[nodiscard]] bool equal(const IAccessEntity & other) const override;
    [[nodiscard]] std::shared_ptr<IAccessEntity> clone() const override { return cloneImpl<Quota>(); }
    static constexpr const auto TYPE = AccessEntityType::QUOTA;
    [[nodiscard]] AccessEntityType getType() const override { return TYPE; }

    [[nodiscard]] std::vector<UUID> findDependencies() const override;
    [[nodiscard]] bool hasDependencies(const std::unordered_set<UUID> & ids) const override;
    void replaceDependencies(const std::unordered_map<UUID, UUID> & old_to_new_ids) override;
    void copyDependenciesFrom(const IAccessEntity & src, const std::unordered_set<UUID> & ids) override;
    void removeDependencies(const std::unordered_set<UUID> & ids) override;
    void clearAllExceptDependencies() override;

    [[nodiscard]] bool isBackupAllowed() const override { return true; }
};

using QuotaPtr = std::shared_ptr<const Quota>;
}
