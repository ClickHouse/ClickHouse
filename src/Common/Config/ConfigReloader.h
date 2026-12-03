#pragma once

#include <Common/Config/ConfigProcessor.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <ctime>
#include <string>
#include <mutex>


namespace Poco { class Logger; }
namespace zkutil { class ZooKeeperNodeCache; }

namespace DB
{

/** Every two seconds checks configuration files for update.
  * If configuration is changed, then config will be reloaded by ConfigProcessor
  *  and the reloaded config will be applied via Updater functor.
  * It doesn't take into account changes of --config-file and <users_config>.
  */
class ConfigReloader
{
public:
    static constexpr auto DEFAULT_RELOAD_INTERVAL = std::chrono::milliseconds(2000);

    using Updater = std::function<void(ConfigurationPtr, bool)>;

    ConfigReloader(
        std::string_view path_,
        const VectorWithMemoryTracking<std::string>& extra_paths_,
        const std::string & preprocessed_dir,
        std::unique_ptr<zkutil::ZooKeeperNodeCache> && zk_node_cache_,
        const Coordination::EventPtr & zk_changed_event,
        Updater && updater);

    ~ConfigReloader();

    /// Starts periodic reloading in the background thread.
    void start();

    /// Stops periodic reloading reloading in the background thread.
    /// This function is automatically called by the destructor.
    void stop();

    /// Reload immediately. For SYSTEM RELOAD CONFIG query.
    void reload() { reloadIfNewer(/* force */ true, /* throw_on_error */ true, /* fallback_to_preprocessed */ false, /* initial_loading = */ false); }

private:
    void run();

    std::optional<ConfigProcessor::LoadedConfig> reloadIfNewer(bool force, bool throw_on_error, bool fallback_to_preprocessed, bool initial_loading);

    struct FileWithTimestamp;

    struct FilesChangesTracker
    {
        SetWithMemoryTracking<FileWithTimestamp> files;

        void addIfExists(const std::string & path_to_add);
        bool isDifferOrNewerThan(const FilesChangesTracker & rhs);
    };

    FilesChangesTracker getNewFileList() const;

    LoggerPtr log = getLogger("ConfigReloader");

    std::string config_path;
    VectorWithMemoryTracking<std::string> extra_paths;

    /// The substitutions file from the <include_from> element of the loaded config.
    /// Updated on every successful load; accessed only under reload_mutex.
    std::string include_from_path;

    std::string preprocessed_dir;
    FilesChangesTracker files;
    std::unique_ptr<zkutil::ZooKeeperNodeCache> zk_node_cache;
    bool need_reload_from_zk = false;
    Coordination::EventPtr zk_changed_event = std::make_shared<Poco::Event>();

    Updater updater;

    std::atomic<bool> quit{false};
    ThreadFromGlobalPool thread;

    std::chrono::milliseconds reload_interval = DEFAULT_RELOAD_INTERVAL;

    /// Locked inside reloadIfNewer.
    std::mutex reload_mutex;
};

}
