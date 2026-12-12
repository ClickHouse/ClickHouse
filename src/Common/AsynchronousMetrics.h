#pragma once

#include <Server/ServerType.h>
#include <Common/AsynchronousMetricsKeyValuesMode.h>
#include <Common/CgroupsMemoryUsageObserver.h>
#include <Common/MemoryStatisticsOS.h>
#include <Common/MemoryWorker.h>
#include <Common/ThreadPool.h>
#include <Common/Stopwatch.h>
#include <Common/SharedMutex.h>
#include <IO/ReadBufferFromFile.h>

#include <condition_variable>
#include <limits>
#include <map>
#include <source_location>
#include <string>
#include <vector>
#include <optional>
#include <unordered_map>


namespace Poco
{
    class Logger;
}

namespace DB
{

class ReadBuffer;

/// Per-entity values of a "key-value" metric: one value per CPU core, block device, network interface, etc.
/// Ordered by key for deterministic output.
using AsynchronousMetricKeyValues = std::map<String, double>;

struct AsynchronousMetricValue
{
    /// The value of a scalar metric. For key-value metrics it is NaN: an aggregate across entities
    /// (sum, average, ...) is not meaningful for every metric, so none is provided.
    double value = 0;
    /// The values of a key-value metric (exposed as `Map(String, Float64)` in `system.asynchronous_metrics`).
    /// Empty for scalar metrics.
    AsynchronousMetricKeyValues key_values;
    /// For key-value metrics: what the key means, e.g. "cpu", "device", "disk". It is used as the label name
    /// for the Prometheus endpoint. Non-null if and only if the metric is a key-value metric.
    const char * key_label = nullptr;
    const char * documentation = nullptr;
    /// The source file where this metric and its documentation are produced. Asynchronous metrics are defined across
    /// several files (`AsynchronousMetrics.cpp`, `ServerAsynchronousMetrics.cpp`, `KeeperAsynchronousMetrics.cpp`, ...),
    /// so it is captured per metric at the construction site via the constructor's default argument. Used by
    /// `system.documentation`. May be `nullptr` for a default-constructed value (before it is assigned).
    const char * source = nullptr;

    template <typename T>
    AsynchronousMetricValue(T value_, const char * documentation_, std::source_location source_ = std::source_location::current())
        : value(static_cast<double>(value_)), documentation(documentation_), source(source_.file_name()) {}
    AsynchronousMetricValue(const char * key_label_, AsynchronousMetricKeyValues key_values_, const char * documentation_,
        std::source_location source_ = std::source_location::current())
        : value(std::numeric_limits<double>::quiet_NaN()), key_values(std::move(key_values_)), key_label(key_label_)
        , documentation(documentation_), source(source_.file_name()) {}
    AsynchronousMetricValue() = default; /// For std::unordered_map::operator[].

    [[nodiscard]] bool isMap() const { return key_label != nullptr; }
};

using AsynchronousMetricValues = std::unordered_map<std::string, AsynchronousMetricValue>;

/// The name under which a single key of a key-value metric was published before version 26.8, when every key
/// was a separate scalar metric with the key mangled into the name (`BlockReadBytes_sda`, `OSUserTimeCPU3`).
/// Returns an empty string for a metric family that never had such a name.
String getLegacyAsynchronousMetricName(const String & metric, const String & key);

/// Rewrites the key-value metrics of `values` into the form requested by `mode`: adds their pre-26.8 scalar
/// representation and/or removes the key-value one. Families with no legacy name are left as they are.
void applyAsynchronousMetricsKeyValuesMode(AsynchronousMetricValues & values, AsynchronousMetricsKeyValuesMode mode);

/// The frequency of every CPU core in MHz, keyed by the core number, read from the contents of `/proc/cpuinfo`.
/// Lines that do not parse are skipped.
AsynchronousMetricKeyValues readCPUFrequenciesFromProcCPUInfo(ReadBuffer & in);

struct ProtocolServerMetrics
{
    String port_name;
    /// `ServerType::Type::END` for servers with no protocol type of their own (Keeper listeners).
    ServerType::Type protocol_type = ServerType::Type::END;
    size_t current_threads;
    size_t rejected_connections;
};

/** Periodically (by default, each second)
  * calculates and updates some metrics,
  * that are not updated automatically (so, need to be asynchronously calculated).
  *
  * This includes both general process metrics (like memory usage)
  * and common OS-related metrics (like total memory usage on the server).
  *
  * All the values are either gauge type (like the total number of tables, the current memory usage).
  * Or delta-counters representing some accumulation during the interval of time.
  *
  * Server and Keeper specific metrics are contained inside
  * ServerAsynchronousMetrics and KeeperAsynchronousMetrics respectively.
  */
class AsynchronousMetrics
{
protected:
    using Duration = std::chrono::seconds;
    using TimePoint = std::chrono::system_clock::time_point;

public:
    using ProtocolServerMetricsFunc = std::function<std::vector<ProtocolServerMetrics>()>;

    AsynchronousMetrics(
        unsigned update_period_seconds,
        const ProtocolServerMetricsFunc & protocol_server_metrics_func_,
        bool update_jemalloc_epoch_,
        bool update_rss_,
        bool collect_psi_metrics);

    virtual ~AsynchronousMetrics();

    /// Separate method allows to initialize the `servers` variable beforehand.
    void start();

    void stop();

    void update(TimePoint update_time, bool force_update = false);

    /// Returns copy of all values.
    AsynchronousMetricValues getValues() const;

protected:
    const Duration update_period;

    LoggerPtr log;
private:
    virtual void updateImpl(TimePoint update_time, TimePoint current_time, bool force_update, bool first_run, AsynchronousMetricValues & new_values) = 0;
    virtual void logImpl(AsynchronousMetricValues &) { }

    /// The parts that depend on the environment of the process. The defaults are for a process without a server `Context`,
    /// such as a standalone monitoring agent. `AsynchronousMetricsWithContext` implements them for the server and Keeper.

    /// The size of the userspace page cache, subtracted from the memory usage in the `*WithoutPageCache` metrics.
    virtual UInt64 getUserspacePageCacheBytes() const { return 0; }
    /// Adds the metrics of the process environment (e.g. the logging queues and the compiled expression cache).
    virtual void updateEnvironmentImpl(AsynchronousMetricValues & /*new_values*/) { }
    /// In which form the key-value metrics are published.
    virtual AsynchronousMetricsKeyValuesMode getKeyValuesMode() const { return AsynchronousMetricsKeyValuesMode::KeyValues; }
    /// Looks at the freshly computed values and updates the warnings of the server.
    virtual void processWarnings(const AsynchronousMetricValues & /*values*/) const { }

protected:
    static const AsynchronousMetricValue * getAsynchronousMetricValue(const AsynchronousMetricValues & values, std::string_view name);

private:
    ProtocolServerMetricsFunc protocol_server_metrics_func;

    std::unique_ptr<ThreadFromGlobalPool> thread;

    mutable std::mutex thread_mutex;
    std::condition_variable wait_cond;
    bool quit TSA_GUARDED_BY(thread_mutex) = false;

    /// Protects all raw data and serializes multiple updates.
    mutable std::mutex data_mutex;

    /// Some values are incremental and we have to calculate the difference.
    /// On first run we will only collect the values to subtract later.
    bool first_run TSA_GUARDED_BY(data_mutex) = true;
    TimePoint previous_update_time TSA_GUARDED_BY(data_mutex);

    /// Protects saved values.
    mutable SharedMutex values_mutex;
    /// Values store the result of the last update prepared for reading.
    AsynchronousMetricValues values TSA_GUARDED_BY(values_mutex);

#if HAS_MEMORY_STATISTICS_OS
    MemoryStatisticsOS memory_stat TSA_GUARDED_BY(data_mutex);
#endif

    [[maybe_unused]] const bool update_jemalloc_epoch;
    [[maybe_unused]] const bool update_rss;

#if defined(OS_LINUX)
    std::optional<ReadBufferFromFilePRead> meminfo TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> loadavg TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> proc_stat TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cpuinfo TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> file_nr TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> uptime TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> net_dev TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> net_tcp TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> net_tcp6 TSA_GUARDED_BY(data_mutex);

    std::optional<ReadBufferFromFilePRead> cpu_pressure TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> memory_pressure TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> io_pressure TSA_GUARDED_BY(data_mutex);

    std::unordered_map<String /* PSI stall type */, uint64_t> prev_pressure_vals TSA_GUARDED_BY(data_mutex);

    std::optional<ReadBufferFromFilePRead> cgroupmem_limit_in_bytes TSA_GUARDED_BY(data_mutex);
    std::shared_ptr<ICgroupsReader> cgroupmem_reader;
    std::optional<std::string> cgroupmem_dir TSA_GUARDED_BY(data_mutex);
    /// Where the last reader open failed: the open is retried on every update, the failure is logged once.
    std::optional<std::string> cgroupmem_failed_dir TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpu_cfs_period TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpu_cfs_quota TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpu_max TSA_GUARDED_BY(data_mutex);
    std::optional<std::string> cgroupcpu_max_dir TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpuset TSA_GUARDED_BY(data_mutex);
    std::optional<std::string> cgroupcpuset_dir TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpu_stat TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> cgroupcpuacct_stat TSA_GUARDED_BY(data_mutex);

    std::optional<ReadBufferFromFilePRead> vm_max_map_count TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> vm_maps TSA_GUARDED_BY(data_mutex);
    std::optional<ReadBufferFromFilePRead> process_status TSA_GUARDED_BY(data_mutex);

    std::vector<std::unique_ptr<ReadBufferFromFilePRead>> thermal TSA_GUARDED_BY(data_mutex);

    std::unordered_map<String /* device name */,
        std::unordered_map<String /* label name */,
            std::unique_ptr<ReadBufferFromFilePRead>>> hwmon_devices TSA_GUARDED_BY(data_mutex);

    std::vector<std::pair<
        std::unique_ptr<ReadBufferFromFilePRead> /* correctable errors */,
        std::unique_ptr<ReadBufferFromFilePRead> /* uncorrectable errors */>> edac TSA_GUARDED_BY(data_mutex);

    std::unordered_map<String /* device name */, std::unique_ptr<ReadBufferFromFilePRead>> block_devs TSA_GUARDED_BY(data_mutex);

    /// TODO: socket statistics.

    struct ProcStatValuesCPU
    {
        uint64_t user;
        uint64_t nice;
        uint64_t system;
        uint64_t idle;
        uint64_t iowait;
        uint64_t irq;
        uint64_t softirq;
        uint64_t steal;
        uint64_t guest;
        uint64_t guest_nice;

        void read(ReadBuffer & in);
        ProcStatValuesCPU operator-(const ProcStatValuesCPU & other) const;
    };

    /// Accumulators for the per-CPU-core breakdown of the `/proc/stat` metrics,
    /// published as key-value metrics (`OSUserTimeCPU` and friends) keyed by the CPU core number.
    struct ProcStatPerCPUMaps
    {
        AsynchronousMetricKeyValues user;
        AsynchronousMetricKeyValues nice;
        AsynchronousMetricKeyValues system;
        AsynchronousMetricKeyValues idle;
        AsynchronousMetricKeyValues iowait;
        AsynchronousMetricKeyValues irq;
        AsynchronousMetricKeyValues softirq;
        AsynchronousMetricKeyValues steal;
        AsynchronousMetricKeyValues guest;
        AsynchronousMetricKeyValues guest_nice;
    };

    struct ProcStatValuesOther
    {
        uint64_t interrupts;
        uint64_t context_switches;
        uint64_t processes_created;

        ProcStatValuesOther operator-(const ProcStatValuesOther & other) const;
    };

    /// CFS bandwidth control statistics from the cgroup v2 `cpu.stat`.
    /// The kernel reports them only while the `cpu` controller is enabled for the cgroup.
    struct CgroupCPUThrottlingValues
    {
        uint64_t nr_throttled = 0;
        uint64_t throttled_usec = 0;
    };

    ProcStatValuesCPU cgroup_values_all_cpus TSA_GUARDED_BY(data_mutex){};
    std::optional<CgroupCPUThrottlingValues> cgroup_cpu_throttling_values TSA_GUARDED_BY(data_mutex);
    ProcStatValuesCPU proc_stat_values_all_cpus TSA_GUARDED_BY(data_mutex) {};
    ProcStatValuesOther proc_stat_values_other TSA_GUARDED_BY(data_mutex) {};
    std::vector<ProcStatValuesCPU> proc_stat_values_per_cpu TSA_GUARDED_BY(data_mutex);

    /// https://www.kernel.org/doc/Documentation/block/stat.txt
    struct BlockDeviceStatValues
    {
        uint64_t read_ios;
        uint64_t read_merges;
        uint64_t read_sectors;
        uint64_t read_ticks;
        uint64_t write_ios;
        uint64_t write_merges;
        uint64_t write_sectors;
        uint64_t write_ticks;
        uint64_t in_flight_ios;
        uint64_t io_ticks;
        uint64_t time_in_queue;
        uint64_t discard_ops;
        uint64_t discard_merges;
        uint64_t discard_sectors;
        uint64_t discard_ticks;

        void read(ReadBuffer & in);
        BlockDeviceStatValues operator-(const BlockDeviceStatValues & other) const;
    };

    std::unordered_map<String /* device name */, BlockDeviceStatValues> block_device_stats TSA_GUARDED_BY(data_mutex);

    struct NetworkInterfaceStatValues
    {
        uint64_t recv_bytes;
        uint64_t recv_packets;
        uint64_t recv_errors;
        uint64_t recv_drop;
        uint64_t send_bytes;
        uint64_t send_packets;
        uint64_t send_errors;
        uint64_t send_drop;

        NetworkInterfaceStatValues operator-(const NetworkInterfaceStatValues & other) const;
    };

    std::unordered_map<String /* device name */, NetworkInterfaceStatValues> network_interface_stats TSA_GUARDED_BY(data_mutex);

    Stopwatch block_devices_rescan_delay TSA_GUARDED_BY(data_mutex);

    void openSensors();
    void openCgroupv2MemoryFiles(const std::optional<std::string> & dir);
    void openBlockDevices();
    void openSensorsChips();
    void openEDAC();

    std::unique_ptr<ReadBufferFromFilePRead> openFileIfExists(const std::string & filename);
    void openFileIfExists(const char * filename, std::optional<ReadBufferFromFilePRead> & out);
    /// Returns the cgroup directory of the opened file, or nullopt if it was not opened.
    std::optional<std::string> openCgroupv2MetricFile(const std::string & filename, std::optional<ReadBufferFromFilePRead> & out);

    void applyCgroupCPUMetricsUpdate(AsynchronousMetricValues & new_values, const ProcStatValuesCPU & delta_values, double multiplier);

    void applyCgroupNormalizedCPUMetricsUpdate(
        AsynchronousMetricValues & new_values,
        double num_cpus_to_normalize,
        const ProcStatValuesCPU & delta_values_all_cpus,
        double multiplier);

    void applyCPUMetricsUpdate(
        AsynchronousMetricValues & new_values, const ProcStatValuesCPU & delta_values, double multiplier);

    void applyPerCPUMetricsUpdate(AsynchronousMetricValues & new_values, ProcStatPerCPUMaps && per_cpu_maps);

    void applyNormalizedCPUMetricsUpdate(
        AsynchronousMetricValues & new_values,
        double num_cpus_to_normalize,
        const ProcStatValuesCPU & delta_values_all_cpus,
        double multiplier);
#endif

    void run();
};

}
