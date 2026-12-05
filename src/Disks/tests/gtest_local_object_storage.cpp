#include <gtest/gtest.h>

#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Core/Defines.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/FailPoint.h>

#include <unistd.h> /// for ::getpid

#include <algorithm> /// for std::sort
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace DB::FailPoints
{
    extern const char local_object_storage_pause_before_staging_file_lock[];
}

namespace
{

/// Build a LocalObjectStorage rooted at `key_prefix` (directory must exist).
DB::ObjectStoragePtr makeLocalObjectStorage(const std::string & key_prefix)
{
    DB::LocalObjectStorageSettings settings(
        /*disk_name_=*/"test_local",
        /*key_prefix_=*/key_prefix,
        /*read_only_=*/false);
    return std::make_shared<DB::LocalObjectStorage>(std::move(settings));
}

/// A scoped temp directory that cleans itself up on destruction.
struct ScopedTempDir
{
    fs::path path;
    explicit ScopedTempDir(const std::string & name_hint)
        : path(fs::temp_directory_path() / fs::path(name_hint + "_" + std::to_string(::getpid())))
    {
        std::error_code ec;
        fs::remove_all(path, ec);
        fs::create_directories(path);
    }
    ~ScopedTempDir()
    {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

void writeObject(const DB::ObjectStoragePtr & storage, const fs::path & path, const std::string & data, const DB::WriteSettings & write_settings)
{
    auto buffer = storage->writeObject(
        DB::StoredObject(path.string()), DB::WriteMode::Rewrite, /*attributes=*/ {}, DB::DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    buffer->write(data.data(), data.size());
    buffer->finalize();
}

DB::WriteSettings ifNoneMatchAll()
{
    DB::WriteSettings write_settings;
    write_settings.object_storage_write_if_none_match = "*";
    return write_settings;
}

DB::WriteSettings ifMatch(const std::string & etag)
{
    DB::WriteSettings write_settings;
    write_settings.object_storage_write_if_match = etag;
    return write_settings;
}

DB::SmallObjectDataWithMetadata readObject(const DB::ObjectStoragePtr & storage, const fs::path & path)
{
    return storage->readSmallObjectAndGetObjectMetadata(DB::StoredObject(path.string()), DB::ReadSettings{}, /*max_size_bytes=*/ 4096);
}

std::vector<std::string> listDirectory(const fs::path & directory)
{
    std::vector<std::string> names;
    for (const auto & entry : fs::directory_iterator(directory))
        names.push_back(entry.path().filename().string());
    std::sort(names.begin(), names.end());
    return names;
}

}


/// `LocalObjectStorage::listObjects` must not follow symlinks into a cycle
/// (otherwise it can blow the stack via unbounded recursion). This test
/// creates two self-referential symlinks — `<root>/loop -> .` (inside the
/// root) and `<root>/sub/back -> ..` (inside a nested directory back to the
/// root) — both of which would cycle forever if symlinks were followed.
/// It then verifies that `listObjects` terminates and returns only the real
/// files on disk.
TEST(LocalObjectStorage, ListObjectsDoesNotFollowSymlinkCycles)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_cycle");
    const auto & root = tmp.path;

    /// Lay out:
    ///   root/
    ///     real.txt            ← regular file
    ///     sub/nested.txt      ← regular file at depth 1
    ///     loop -> .           ← symlink cycle targeting root
    ///     sub/back -> ..      ← another symlink cycle targeting root
    fs::create_directories(root / "sub");

    std::ofstream(root / "real.txt") << "hello";
    std::ofstream(root / "sub" / "nested.txt") << "world";

    std::error_code ec;
    fs::create_symlink(".", root / "loop", ec);
    ASSERT_FALSE(ec) << "Failed to create symlink `loop`: " << ec.message();
    fs::create_symlink("..", root / "sub" / "back", ec);
    ASSERT_FALSE(ec) << "Failed to create symlink `sub/back`: " << ec.message();

    auto storage = makeLocalObjectStorage(root.string());

    DB::RelativePathsWithMetadata children;
    /// Must return (not recurse forever / crash with stack overflow).
    storage->listObjects(root.string(), children, /* max_keys */ 0);

    std::vector<std::string> paths;
    paths.reserve(children.size());
    for (const auto & c : children)
        paths.push_back(c->relative_path);
    std::sort(paths.begin(), paths.end());

    /// Only the real files should be reported; the symlinks to directories
    /// are skipped (the default `recursive_directory_iterator` behaviour).
    ASSERT_EQ(paths.size(), 2u) << "Unexpected listing: {"
        << (paths.empty() ? std::string() : paths[0])
        << (paths.size() > 1 ? (std::string(", ") + paths[1]) : std::string()) << "}";
    EXPECT_EQ(paths[0], (root / "real.txt").string());
    EXPECT_EQ(paths[1], (root / "sub" / "nested.txt").string());
}

/// Sanity: a plain nested tree without symlinks should still be listed
/// exhaustively (i.e. the fix must not regress the common case).
TEST(LocalObjectStorage, ListObjectsWalksNestedDirectoriesWithoutSymlinks)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_nested");
    const auto & root = tmp.path;

    fs::create_directories(root / "a" / "b" / "c");
    std::ofstream(root / "top.txt") << "0";
    std::ofstream(root / "a" / "a_file.txt") << "1";
    std::ofstream(root / "a" / "b" / "b_file.txt") << "2";
    std::ofstream(root / "a" / "b" / "c" / "c_file.txt") << "3";

    auto storage = makeLocalObjectStorage(root.string());

    DB::RelativePathsWithMetadata children;
    storage->listObjects(root.string(), children, /* max_keys */ 0);

    std::vector<std::string> paths;
    paths.reserve(children.size());
    for (const auto & c : children)
        paths.push_back(c->relative_path);
    std::sort(paths.begin(), paths.end());

    ASSERT_EQ(paths.size(), 4u);
    EXPECT_EQ(paths[0], (root / "a" / "a_file.txt").string());
    EXPECT_EQ(paths[1], (root / "a" / "b" / "b_file.txt").string());
    EXPECT_EQ(paths[2], (root / "a" / "b" / "c" / "c_file.txt").string());
    EXPECT_EQ(paths[3], (root / "top.txt").string());
}

/// Regression test for the serverfuzz finding STID 1615-3a7b on master.
/// The `AST fuzzer` injected an embedded NUL byte into an `icebergLocal(...)`
/// path literal, turning the argument into `'<user_files>/lakehouses\0test_3_t0'`.
/// `std::string` preserves the NUL, but every syscall goes through
/// `path.c_str()` which truncates at the NUL — so the kernel always targets
/// the same real directory. With the previous self-recursive implementation
/// of `listObjects`, each recursion created a fresh `fs::directory_iterator`
/// via `::opendir(path.c_str())` on a progressively longer C++ string that
/// still resolves to the same directory — an unbounded self-recursion that
/// blew the thread stack under `ThreadFuzzer` + debug builds (~40 frames of
/// `LocalObjectStorage.cpp:292` in the crash trace).
///
/// `recursive_directory_iterator` descends via `openat(dir_fd, entry_name)`
/// rather than `opendir(full_path)`, so it does not re-open the same
/// directory at every level and its traversal is iterative with constant
/// C++ stack depth. The `listObjects` call must therefore return (either
/// producing the real directory contents, or throwing a `filesystem_error`
/// when subsequent metadata calls hit the kernel truncation) — but it must
/// never crash with a stack overflow.
TEST(LocalObjectStorage, ListObjectsHandlesPathWithEmbeddedNul)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_nul");
    const auto & root = tmp.path;

    /// Small nested tree so the iterator actually descends.
    fs::create_directories(root / "d1" / "d2");
    std::ofstream(root / "top.txt") << "0";
    std::ofstream(root / "d1" / "f1.txt") << "1";
    std::ofstream(root / "d1" / "d2" / "f2.txt") << "2";

    auto storage = makeLocalObjectStorage(root.string());

    /// Build the NUL-injected argument: `<root>\0<garbage>`.
    /// All libc syscalls will see just `<root>` (truncated at the NUL).
    std::string nul_injected = root.string();
    nul_injected.push_back('\0');
    nul_injected.append("this_part_is_never_seen_by_the_kernel");

    DB::RelativePathsWithMetadata children;
    /// Either outcome is acceptable; the key assertion is that the call
    /// returns control to this thread (no SIGSEGV from unbounded recursion):
    ///  - success, in which case the listing reports the real files, OR
    ///  - a `filesystem_error` from a subsequent syscall that trips on the
    ///    NUL-truncated path (e.g. `fs::file_size` on a directory).
    try
    {
        storage->listObjects(nul_injected, children, /* max_keys */ 0);
    }
    catch (const fs::filesystem_error &) // NOLINT(bugprone-empty-catch)
    {
        /// Acceptable — the NUL-injected path produced an invalid argument
        /// for a downstream syscall. Importantly, we reached the catch,
        /// meaning no stack overflow occurred in the iteration.
    }

    /// Sanity: the test finished (no crash / no infinite loop).
    SUCCEED();
}

/// Regression test for the fifth clickhouse-gh[bot] review on PR #107432.
/// The explicit-stack traversal can loop forever on an embedded-NUL root when
/// the real directory contains ONLY subdirectories (no regular file to trip the
/// per-entry stat). Trace: `path = <root>\0tail`, `<root>` contains only `d1/`.
/// `directory_iterator(path)` opens `<root>` (truncated at the NUL), yields
/// `<root>\0tail/d1`; that child path is queued; the next
/// `directory_iterator(<root>\0tail/d1)` is truncated by libc back to `<root>`,
/// re-yields `d1`, queues `<root>\0tail/d1/d1`, ... unbounded. The earlier
/// `ListObjectsHandlesPathWithEmbeddedNul` test escapes only because its
/// top-level `top.txt` reaches `tryGetObjectMetadata`, whose truncated stat
/// targets the `<root>` directory and throws before the phantom directory is
/// drained. A directory-only root never reaches that stat, so the loop never
/// terminates. The fix rejects embedded-NUL input up front, so the call throws
/// immediately regardless of the directory contents. The listing runs on a
/// worker thread guarded by a deadline so a regression manifests as a fast FAIL
/// rather than hanging the whole test binary.
TEST(LocalObjectStorage, ListObjectsRejectsEmbeddedNulRootWithOnlySubdirectories)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_nul_dirs_only");
    const auto & root = tmp.path;

    /// Only subdirectories, NO regular file at any level: nothing trips the
    /// per-entry metadata stat, so the pre-fix loop has no escape hatch.
    fs::create_directories(root / "d1" / "d2");

    auto storage = makeLocalObjectStorage(root.string());

    /// `<root>\0tail` - every syscall sees just `<root>` (truncated at the NUL).
    std::string nul_injected = root.string();
    nul_injected.push_back('\0');
    nul_injected.append("this_part_is_never_seen_by_the_kernel");

    auto state = std::make_shared<std::mutex>();
    auto cv = std::make_shared<std::condition_variable>();
    auto done = std::make_shared<bool>(false);
    auto threw_filesystem_error = std::make_shared<bool>(false);

    /// Detached so a (regressed) infinite loop cannot wedge `join()`.
    std::thread([storage, nul_injected, state, cv, done, threw_filesystem_error]()
    {
        bool local_threw = false;
        try
        {
            DB::RelativePathsWithMetadata children;
            storage->listObjects(nul_injected, children, /* max_keys */ 0);
        }
        catch (const fs::filesystem_error &)
        {
            local_threw = true; /// expected: embedded NUL rejected up front
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: any other exception type leaves `local_threw` false, so the
            /// EXPECT below fails informatively; swallowing here only keeps an
            /// unexpected type from terminating the detached thread.
        }
        {
            std::lock_guard lock(*state);
            *threw_filesystem_error = local_threw;
            *done = true;
        }
        cv->notify_one();
    }).detach();

    {
        std::unique_lock lock(*state);
        const bool finished = cv->wait_for(lock, std::chrono::seconds(20), [&] { return *done; });
        ASSERT_TRUE(finished) << "listObjects did not return on an embedded-NUL directory-only root "
                                 "(unbounded traversal loop regressed)";
        EXPECT_TRUE(*threw_filesystem_error)
            << "embedded-NUL input must be rejected with a filesystem_error";
    }
}

/// Regression test for the Iceberg `test_format_version_upgrade_concurrent_reads`
/// flake. `listObjects` enumerated the directory and then stat-ed each entry with
/// the *throwing* `fs::last_write_time` / `fs::file_size`. When a concurrent writer
/// atomically replaced a file (`write tmp; rename tmp -> final`, exactly what the
/// Iceberg metadata-upgrade path does), the transient name could vanish between
/// enumeration and the stat, so `last_write_time` threw `no_such_file_or_directory`
/// and aborted the whole listing with a `filesystem_error` (surfaced as a query
/// failure: `SELECT ... FROM iceberg_table`). Listing is a best-effort snapshot, so
/// a concurrently-removed entry must simply be omitted, never throw.
///
/// This test reproduces the race deterministically: writer threads churn the
/// directory with atomic renames while reader threads call `listObjects` in a tight
/// loop. Before the fix this reliably throws within a few milliseconds; after it,
/// every listing succeeds.
TEST(LocalObjectStorage, ListObjectsToleratesConcurrentAtomicRename)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_race");
    const auto & root = tmp.path;

    /// A few stable files so a successful listing is non-empty.
    for (int i = 0; i < 4; ++i)
        std::ofstream(root / ("stable_" + std::to_string(i) + ".txt")) << i;

    auto storage = makeLocalObjectStorage(root.string());

    std::atomic<bool> stop{false};
    std::atomic<bool> listing_threw{false};
    std::atomic<size_t> listings_done{0};

    /// Writers: continuously replace `churn_<w>.json` via the same
    /// write-temp-then-rename dance used by the Iceberg metadata writer.
    auto writer_loop = [&](int w)
    {
        const fs::path final_path = root / ("churn_" + std::to_string(w) + ".json");
        size_t gen = 0;
        while (!stop.load(std::memory_order_relaxed))
        {
            const fs::path tmp_path = root / ("churn_" + std::to_string(w) + ".json.tmp." + std::to_string(gen++));
            { std::ofstream(tmp_path) << "{\"v\":" << gen << "}"; }
            std::error_code ec;
            fs::rename(tmp_path, final_path, ec);
            if (ec)
                fs::remove(tmp_path, ec);
        }
    };

    /// Readers: list the directory in a tight loop. A single throw fails the test.
    auto reader_loop = [&]()
    {
        while (!stop.load(std::memory_order_relaxed))
        {
            try
            {
                DB::RelativePathsWithMetadata children;
                storage->listObjects(root.string(), children, /* max_keys */ 0);
                listings_done.fetch_add(1, std::memory_order_relaxed);
            }
            catch (...)
            {
                /// Ok: catch-all is the test's failure assertion. Record only an atomic
                /// flag (not the message) so the reader threads stay data-race-free under TSAN.
                listing_threw.store(true, std::memory_order_relaxed);
                return;
            }
        }
    };

    std::vector<std::thread> threads;
    for (int w = 0; w < 3; ++w)
        threads.emplace_back(writer_loop, w);
    for (int r = 0; r < 4; ++r)
        threads.emplace_back(reader_loop);

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    stop.store(true, std::memory_order_relaxed);
    for (auto & t : threads)
        t.join();

    EXPECT_FALSE(listing_threw.load()) << "listObjects threw on a concurrently-renamed entry";
    EXPECT_GT(listings_done.load(), 0u) << "no listing completed";
}

/// Regression test for the clickhouse-gh[bot] review on PR #107432. The
/// concurrent-rename fix must suppress ONLY the disappearance race (an entry
/// removed mid-listing); a real I/O or permission error must still propagate so
/// callers never read a silently truncated `icebergLocal`/local-object-storage
/// listing. Here a subdirectory is made unreadable (mode 000): the iterator can
/// see the entry but recursing into it fails with EACCES, which must surface as
/// a `filesystem_error` rather than a short listing.
TEST(LocalObjectStorage, ListObjectsThrowsOnPermissionDeniedSubdirectory)
{
    /// Running as root bypasses permission bits, so EACCES would never trigger.
    if (::geteuid() == 0)
        GTEST_SKIP() << "must not run as root (permission checks are bypassed)";

    ScopedTempDir tmp("ch_gtest_local_object_storage_eacces");
    const auto & root = tmp.path;

    std::ofstream(root / "top.txt") << "0";
    const auto no_access = root / "noaccess";
    fs::create_directories(no_access);
    std::ofstream(no_access / "hidden.txt") << "1";

    /// Strip every permission bit: the `noaccess` entry stays visible from the
    /// root, but opening it to recurse fails with EACCES.
    std::error_code ec;
    fs::permissions(no_access, fs::perms::none, fs::perm_options::replace, ec);
    ASSERT_FALSE(ec) << "Failed to chmod 000 the subdirectory: " << ec.message();

    auto storage = makeLocalObjectStorage(root.string());

    DB::RelativePathsWithMetadata children;
    EXPECT_THROW(
        storage->listObjects(root.string(), children, /* max_keys */ 0),
        fs::filesystem_error);

    /// Restore permissions so ScopedTempDir can remove the tree on teardown.
    fs::permissions(no_access, fs::perms::owner_all, fs::perm_options::replace, ec);
}

/// Regression test for the follow-up clickhouse-gh[bot] review on PR #107432.
/// The iterator tolerates the disappearance class (ENOENT + ENOTDIR), but the
/// per-entry metadata stat (`tryGetObjectMetadata`) must apply the same tolerance:
/// after `is_directory` succeeds on a yielded child `<root>/d/file`, the parent
/// `<root>/d` can be concurrently replaced by a file, so `fs::last_write_time` /
/// `fs::file_size` on `<root>/d/file` return `not_a_directory` (ENOTDIR). That
/// is the same race the PR promises to omit, so it must yield an empty optional,
/// not abort the listing. A genuine error (EACCES) must still propagate.
TEST(LocalObjectStorage, TryGetObjectMetadataToleratesNonDirectoryPathComponent)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_enotdir");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());

    /// `<root>/d` is a regular file, so stat-ing `<root>/d/file` walks through a
    /// non-directory component and fails with ENOTDIR (`not_a_directory`).
    std::ofstream(root / "d") << "x";
    EXPECT_NO_THROW({
        auto metadata = storage->tryGetObjectMetadata((root / "d" / "file").string(), /*with_tags=*/ false);
        EXPECT_FALSE(metadata.has_value()) << "a vanished (ENOTDIR) entry must be omitted, not reported";
    });

    /// A genuine, non-disappearance error must still propagate. A subdirectory
    /// stripped of all permissions makes the traversal fail with EACCES.
    if (::geteuid() != 0) /// root bypasses permission bits
    {
        const auto no_access = root / "noaccess";
        fs::create_directories(no_access);
        std::ofstream(no_access / "hidden.txt") << "1";

        std::error_code ec;
        fs::permissions(no_access, fs::perms::none, fs::perm_options::replace, ec);
        ASSERT_FALSE(ec) << "Failed to chmod 000 the subdirectory: " << ec.message();

        EXPECT_THROW(
            (void)storage->tryGetObjectMetadata((no_access / "hidden.txt").string(), /*with_tags=*/ false),
            fs::filesystem_error);

        fs::permissions(no_access, fs::perms::owner_all, fs::perm_options::replace, ec);
    }
}

/// `LocalObjectStorage` derives a strong etag from the sub-second mtime, so it must be
/// usable as a content-cache key. This is the positive counterpart to the HDFS case
/// (weak `(mtime, size)` token): it proves that strong-etag storage still engages the
/// caches via `ObjectMetadata::isEtagUsableAsCacheKey`.
TEST(LocalObjectStorage, GetObjectMetadataReturnsStrongUsableEtag)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_etag");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());

    std::ofstream(root / "file") << "hello";

    auto metadata = storage->tryGetObjectMetadata((root / "file").string(), /*with_tags=*/ false);
    ASSERT_TRUE(metadata.has_value());
    EXPECT_FALSE(metadata->etag.empty());
    EXPECT_TRUE(metadata->etag_is_strong);
    EXPECT_TRUE(metadata->isEtagUsableAsCacheKey());
}

/// Regression test for the third clickhouse-gh[bot] review on PR #107432.
/// Tolerating the disappearance class is not enough: with a single
/// `recursive_directory_iterator`, a vanished *directory* aborts the entire
/// traversal. libc++ opens each child directory with `opendir` while
/// incrementing (`__try_recursion`); if that `opendir` fails (the directory was
/// concurrently removed), the iterator resets itself to `end()`, so every later,
/// still-present sibling is silently dropped. A caller such as
/// `DataLakeCommon::listFiles` then reads a truncated listing with no error.
///
/// The fix descends with an explicit worklist of non-recursive
/// `directory_iterator`s, so a vanished directory skips only its own subtree.
/// This test churns several subdirectories (create inner file, then remove the
/// whole directory) next to a fixed set of stable files, and asserts that every
/// successful listing still reports ALL stable files. Before the fix the listing
/// is intermittently truncated (a stable file goes missing); after it, the stable
/// set is always complete.
TEST(LocalObjectStorage, ListObjectsKeepsSiblingsWhenADirectoryVanishesMidTraversal)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_vanish_dir");
    const auto & root = tmp.path;

    /// A spread of stable files. Some will be enumerated after a churning
    /// directory, so a truncating listing would lose at least one of them.
    constexpr int stable_count = 24;
    for (int i = 0; i < stable_count; ++i)
        std::ofstream(root / ("stable_" + std::to_string(i) + ".txt")) << i;

    auto storage = makeLocalObjectStorage(root.string());

    std::atomic<bool> stop{false};
    std::atomic<bool> listing_threw{false};
    std::atomic<bool> listing_truncated{false};
    std::atomic<size_t> listings_done{0};

    /// Writers: repeatedly create a subdirectory with a file inside and then
    /// remove the whole subtree, reproducing a directory that exists during
    /// enumeration but vanishes when the lister tries to descend into it.
    auto writer_loop = [&](int w)
    {
        const fs::path dir = root / ("churn_dir_" + std::to_string(w));
        while (!stop.load(std::memory_order_relaxed))
        {
            std::error_code ec;
            fs::create_directory(dir, ec);
            std::ofstream(dir / "inner.txt") << w;
            fs::remove_all(dir, ec);
        }
    };

    /// Readers: list the directory in a tight loop. A throw, or a listing that is
    /// missing any stable file, fails the test.
    auto reader_loop = [&]()
    {
        while (!stop.load(std::memory_order_relaxed))
        {
            DB::RelativePathsWithMetadata children;
            try
            {
                storage->listObjects(root.string(), children, /* max_keys */ 0);
            }
            catch (...)
            {
                /// Ok: catch-all is the test's failure assertion. Record only an atomic
                /// flag (not the message) so the reader threads stay data-race-free under TSAN.
                listing_threw.store(true, std::memory_order_relaxed);
                return;
            }

            size_t stable_seen = 0;
            for (const auto & c : children)
                if (fs::path(c->relative_path).filename().string().starts_with("stable_"))
                    ++stable_seen;

            if (stable_seen != static_cast<size_t>(stable_count))
            {
                listing_truncated.store(true, std::memory_order_relaxed);
                return;
            }
            listings_done.fetch_add(1, std::memory_order_relaxed);
        }
    };

    std::vector<std::thread> threads;
    for (int w = 0; w < 4; ++w)
        threads.emplace_back(writer_loop, w);
    for (int r = 0; r < 4; ++r)
        threads.emplace_back(reader_loop);

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    stop.store(true, std::memory_order_relaxed);
    for (auto & t : threads)
        t.join();

    EXPECT_FALSE(listing_threw.load()) << "listObjects threw on a concurrently-removed directory";
    EXPECT_FALSE(listing_truncated.load())
        << "listObjects dropped stable siblings when a directory vanished mid-traversal";
    EXPECT_GT(listings_done.load(), 0u) << "no listing completed";
}

/// Regression test for the fourth clickhouse-gh[bot] review on PR #107432.
/// Each directory-typed entry is probed with `is_symlink(sym_ec)` so symlinked
/// directories are skipped (no-follow, avoids cycles) while real subdirectories
/// are descended. That probe is the fourth stat in the listing path, so its
/// error_code is routed through the same disappearance filter as iterator
/// construction / `is_directory` / `increment`: a real error (EACCES, EIO)
/// propagates, a vanished entry (ENOENT/ENOTDIR) is skipped. A non-disappearance
/// error silently dropped here would truncate the listing without an exception.
///
/// A deterministic EACCES-at-`is_symlink` case is not portably constructible: on
/// filesystems that report `d_type` in `readdir` (ext4/xfs/tmpfs, i.e. the CI
/// runners) libc++'s `directory_iterator` caches the entry type, so
/// `directory_entry::is_symlink` answers from cache with no syscall and `sym_ec`
/// can only be clear or ENOENT, never EACCES/EIO. The error routing is therefore
/// correct by construction and uniform with the other three stat sites; what is
/// testable here is the descend-vs-skip decision the probe drives. This test pins
/// that decision: a real subdirectory is descended (its file is listed) while a
/// symlink-to-directory is neither descended nor reported as an object.
TEST(LocalObjectStorage, ListObjectsDescendsRealDirsButSkipsSymlinkedDirs)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_symlink_dir");
    const auto & root = tmp.path;

    /// root/
    ///   realdir/inside.txt    <- real subdir: descended, file listed
    ///   target/leaf.txt       <- real subdir (the symlink target)
    ///   linkdir -> target     <- symlink-to-dir: not descended, not reported
    fs::create_directories(root / "realdir");
    fs::create_directories(root / "target");
    std::ofstream(root / "realdir" / "inside.txt") << "a";
    std::ofstream(root / "target" / "leaf.txt") << "b";

    std::error_code ec;
    fs::create_directory_symlink("target", root / "linkdir", ec);
    ASSERT_FALSE(ec) << "Failed to create directory symlink: " << ec.message();

    auto storage = makeLocalObjectStorage(root.string());

    DB::RelativePathsWithMetadata children;
    storage->listObjects(root.string(), children, /* max_keys */ 0);

    std::vector<std::string> paths;
    paths.reserve(children.size());
    for (const auto & c : children)
        paths.push_back(c->relative_path);
    std::sort(paths.begin(), paths.end());

    /// Only the two real files via the real directories: `linkdir` is a
    /// symlink-to-dir, so it is neither descended (no `linkdir/leaf.txt`) nor
    /// reported as an object itself.
    ASSERT_EQ(paths.size(), 2u) << "Unexpected listing size " << paths.size();
    EXPECT_EQ(paths[0], (root / "realdir" / "inside.txt").string());
    EXPECT_EQ(paths[1], (root / "target" / "leaf.txt").string());
}

/// A non-existent or non-directory input must return an empty listing,
/// never throw or crash.
TEST(LocalObjectStorage, ListObjectsHandlesMissingAndNonDirectoryPaths)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_missing");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());

    /// Missing path.
    {
        DB::RelativePathsWithMetadata children;
        storage->listObjects((root / "does_not_exist").string(), children, /* max_keys */ 0);
        EXPECT_TRUE(children.empty());
    }

    /// Regular file (not a directory).
    {
        const auto file_path = root / "just_a_file.txt";
        std::ofstream(file_path) << "x";
        DB::RelativePathsWithMetadata children;
        storage->listObjects(file_path.string(), children, /* max_keys */ 0);
        EXPECT_TRUE(children.empty());
    }
}

TEST(LocalObjectStorage, ConditionalWriteIfNoneMatchIsExclusive)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_if_none_match");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "metadata" / "v1.metadata.json";

    writeObject(storage, path, "first", ifNoneMatchAll());
    EXPECT_EQ(readObject(storage, path).data, "first");

    EXPECT_THROW(writeObject(storage, path, "second", ifNoneMatchAll()), DB::Exception);
    EXPECT_EQ(readObject(storage, path).data, "first") << "a failed If-None-Match write must not touch the object";

    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"v1.metadata.json"})
        << "the staging file of the failed write must be cleaned up";
}

TEST(LocalObjectStorage, ConditionalWriteIfMatchRejectsStaleEtag)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_if_match");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "metadata" / "version-hint.text";

    writeObject(storage, path, "1", ifNoneMatchAll());

    const auto etag_seen_by_a = readObject(storage, path).metadata.etag;
    ASSERT_FALSE(etag_seen_by_a.empty()) << "an etag is required for the compare-and-swap to work at all";

    writeObject(storage, path, "3", ifMatch(etag_seen_by_a));
    ASSERT_EQ(readObject(storage, path).data, "3");

    EXPECT_THROW(writeObject(storage, path, "2", ifMatch(etag_seen_by_a)), DB::Exception);
    EXPECT_EQ(readObject(storage, path).data, "3") << "the hint must not go backwards";

    writeObject(storage, path, "4", ifMatch(readObject(storage, path).metadata.etag));
    EXPECT_EQ(readObject(storage, path).data, "4");

    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"version-hint.text"});

    EXPECT_THROW(writeObject(storage, root / "missing.text", "1", ifMatch(etag_seen_by_a)), DB::Exception);
}

/// The etag of this storage is `(mtime, inode, size)`, and none of the three
/// distinguishes two versions of a path on its own: `rename` frees the replaced
/// version's inode number for immediate reuse, equal-length payloads share the size,
/// and a kernel that stamps inode times from the coarse per-tick clock gives every
/// file written inside one tick the same mtime down to the nanosecond. If all three
/// coincide, the etag of an older version compares equal to the current one and a
/// writer holding that older etag silently overwrites a newer version.
///
/// What rules that out is a modification time that strictly increases with every
/// published version. The clock hides a violation of that invariant whenever it
/// happens to advance on its own, so this test removes the clock from the picture: it
/// pushes the current version's mtime into the future and then publishes over it. The
/// publication must still come out strictly later, which it can only do by stamping
/// the mtime rather than by inheriting whatever the clock said.
TEST(LocalObjectStorage, ConditionalWritePublishesStrictlyIncreasingMTime)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_monotonic_mtime");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "metadata" / "version-hint.text";

    writeObject(storage, path, "1", ifNoneMatchAll());

    /// Well past any tick of any clock, and past the runtime of this test.
    std::error_code ec;
    fs::last_write_time(path, fs::last_write_time(path) + std::chrono::hours(1), ec);
    ASSERT_FALSE(ec) << "Failed to set the modification time: " << ec.message();

    const auto mtime_before = fs::last_write_time(path);
    const auto etag_before = readObject(storage, path).metadata.etag;
    ASSERT_FALSE(etag_before.empty());

    /// Same length as the payload it replaces, so `st_size` cannot tell them apart.
    writeObject(storage, path, "2", ifMatch(etag_before));

    EXPECT_GT(fs::last_write_time(path), mtime_before)
        << "the published version must carry a modification time strictly later than the version it replaces, "
           "otherwise its etag can repeat an earlier one and a stale writer passes the If-Match check";

    const auto etag_after = readObject(storage, path).metadata.etag;
    EXPECT_NE(etag_after, etag_before) << "two versions of an object must never share an etag";
    EXPECT_EQ(readObject(storage, path).data, "2");

    /// The stale etag must still be rejected, and the fresh one still accepted.
    EXPECT_THROW(writeObject(storage, path, "3", ifMatch(etag_before)), DB::Exception);
    EXPECT_EQ(readObject(storage, path).data, "2");
    writeObject(storage, path, "4", ifMatch(etag_after));
    EXPECT_EQ(readObject(storage, path).data, "4");

    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"version-hint.text"});
}

/// Every etag this storage hands out has to be the same kind of token, because a
/// caller feeds the etag it read straight back into `If-Match`. `getObjectMetadata`
/// used to build a differently shaped one, which could then only ever compare unequal
/// and turned a conditional write into an unconditional `PreconditionFailed`.
TEST(LocalObjectStorage, EtagFromGetObjectMetadataSatisfiesIfMatch)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_etag_shape");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "metadata" / "v1.metadata.json";

    writeObject(storage, path, "first", ifNoneMatchAll());

    const auto etag = storage->getObjectMetadata(path.string(), /*with_tags=*/ false).etag;
    ASSERT_FALSE(etag.empty());
    EXPECT_EQ(etag, readObject(storage, path).metadata.etag) << "all etag producers of this storage must agree";

    writeObject(storage, path, "second", ifMatch(etag));
    EXPECT_EQ(readObject(storage, path).data, "second");
}

/// A key of this storage is either absolute inside `key_prefix` or relative to it, and
/// every method has to resolve it the same way - otherwise a relative key names a
/// different file depending on which method received it, and a write can land outside
/// the configured root, next to the server's working directory. The conditional-write
/// path, `tryGetObjectMetadata` and `readSmallObjectAndGetObjectMetadata` used to take
/// the key verbatim, so this test drives all of them through a relative key.
TEST(LocalObjectStorage, KeysAreResolvedRelativelyToKeyPrefixOnEveryPath)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_relative_key");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const fs::path key = "metadata/version-hint.text";

    writeObject(storage, key, "1", ifNoneMatchAll());

    ASSERT_TRUE(fs::exists(root / key)) << "a relative key must be published under the key prefix";
    EXPECT_EQ(listDirectory(root / "metadata"), std::vector<std::string>{"version-hint.text"})
        << "the staging file must be created next to the target, inside the key prefix";

    /// Every metadata producer must report the same file and the same etag for the
    /// relative key and for its absolute form.
    const auto absolute_etag = storage->getObjectMetadata((root / key).string(), /*with_tags=*/ false).etag;
    ASSERT_FALSE(absolute_etag.empty());

    const auto small_read = readObject(storage, key);
    EXPECT_EQ(small_read.data, "1");
    EXPECT_EQ(small_read.metadata.etag, absolute_etag);

    auto relative_metadata = storage->tryGetObjectMetadata(key.string(), /*with_tags=*/ false);
    ASSERT_TRUE(relative_metadata.has_value());
    EXPECT_EQ(relative_metadata->etag, absolute_etag);

    /// And the etag read through the relative key satisfies `If-Match` on it.
    writeObject(storage, key, "2", ifMatch(absolute_etag));
    EXPECT_EQ(readObject(storage, key).data, "2");
    EXPECT_EQ(listDirectory(root / "metadata"), std::vector<std::string>{"version-hint.text"});

    /// A key that resolves outside the prefix stays rejected on the conditional path.
    EXPECT_THROW(writeObject(storage, "../escape.text", "x", ifNoneMatchAll()), DB::Exception);
    EXPECT_THROW(writeObject(storage, "../escape.text", "x", ifMatch(absolute_etag)), DB::Exception);
    EXPECT_FALSE(fs::exists(root.parent_path() / "escape.text"));
}

TEST(LocalObjectStorage, ConcurrentConditionalWritesDoNotLoseUpdates)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_cas");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "metadata" / "counter.text";

    writeObject(storage, path, "0", ifNoneMatchAll());

    constexpr size_t num_threads = 8;
    constexpr size_t increments_per_thread = 25;

    std::atomic<size_t> successful_writes{0};
    std::mutex writer_failure_mutex;
    std::exception_ptr writer_failure;

    auto writer_loop = [&]
    {
        for (size_t i = 0; i < increments_per_thread; ++i)
        {
            while (true)
            {
                auto current = readObject(storage, path);
                const auto next_value = std::to_string(std::stoull(current.data) + 1);
                try
                {
                    writeObject(storage, path, next_value, ifMatch(current.metadata.etag));
                }
                catch (const DB::Exception &)
                {
                    continue;
                }
                catch (...)
                {
                    std::lock_guard lock(writer_failure_mutex);
                    if (!writer_failure)
                        writer_failure = std::current_exception();
                    return;
                }
                successful_writes.fetch_add(1, std::memory_order_relaxed);
                break;
            }
        }
    };

    std::vector<std::thread> threads;
    for (size_t t = 0; t < num_threads; ++t)
        threads.emplace_back(writer_loop);
    for (auto & thread : threads)
        thread.join();

    if (writer_failure)
        std::rethrow_exception(writer_failure);

    EXPECT_EQ(successful_writes.load(), num_threads * increments_per_thread);
    EXPECT_EQ(readObject(storage, path).data, std::to_string(num_threads * increments_per_thread))
        << "concurrent compare-and-swap writers lost an update";

    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"counter.text"});
}

/// An atomic write must leave the object with its previous contents until it is finalized, however much of the new
/// contents is already flushed, so that a writer killed in the middle never leaves a torn object.
TEST(LocalObjectStorage, AtomicWritePublishesOnlyCompleteContents)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_atomic_write");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto path = root / "__meta" / "directory" / "prefix.path";

    writeObject(storage, path, "previous", DB::WriteSettings{});

    DB::WriteSettings atomic_settings;
    atomic_settings.object_storage_write_atomically = true;

    {
        auto buffer = storage->writeObject(
            DB::StoredObject(path.string()), DB::WriteMode::Rewrite, /*attributes=*/ {}, /*buf_size=*/ 4096, atomic_settings);
        const std::string chunk(4096, 'x');
        for (size_t i = 0; i < 256; ++i)
            buffer->write(chunk.data(), chunk.size());
        buffer->next();

        EXPECT_EQ(readObject(storage, path).data, "previous") << "a partially written object must not be visible";

        /// Like a writer that is interrupted before it publishes the object.
        buffer->cancel();
    }

    EXPECT_EQ(readObject(storage, path).data, "previous");
    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"prefix.path"})
        << "the staging file of the interrupted write must be cleaned up";

    writeObject(storage, path, "new", atomic_settings);
    EXPECT_EQ(readObject(storage, path).data, "new") << "an atomic write must replace an existing object";
    EXPECT_EQ(listDirectory(path.parent_path()), std::vector<std::string>{"prefix.path"});

    const auto new_path = root / "__meta" / "other" / "prefix.path";
    writeObject(storage, new_path, "created", atomic_settings);
    EXPECT_EQ(readObject(storage, new_path).data, "created") << "an atomic write must create a missing object";
}

/// A process killed while it writes an object atomically leaves the staging file of the write behind, and nothing else
/// refers to it. The next startup removes such a file, but not the staging file of a write that is still in progress.
#if defined(OS_LINUX)
TEST(LocalObjectStorage, StartupRemovesAbandonedStagingFiles)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_abandoned_staging");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto directory = root / "__meta" / "directory";
    const auto path = directory / "prefix.path";

    DB::WriteSettings atomic_settings;
    atomic_settings.object_storage_write_atomically = true;

    writeObject(storage, path, "previous", DB::WriteSettings{});

    /// What a killed writer leaves: a marked staging file, whose lock is gone with the process.
    {
        std::ofstream abandoned(directory / ".tmp_prefix.path_abcdefgh");
        abandoned << "partial";
    }
    fs::permissions(directory / ".tmp_prefix.path_abcdefgh", fs::perms::sticky_bit, fs::perm_options::add);

    /// Files of the same look that are not staging files: without the mark, or with another suffix.
    {
        std::ofstream unmarked(directory / ".tmp_prefix.path_bcdefghi");
        unmarked << "unmarked";
    }
    {
        std::ofstream other(directory / ".tmp_prefix.path_ABCDEFGH");
        other << "other";
    }

    /// Objects whose keys look like staging files, published by a direct and by an atomic write.
    writeObject(storage, directory / ".tmp_user_abcdefgh", "published", DB::WriteSettings{});
    writeObject(storage, directory / ".tmp_user_bcdefghi", "published atomically", atomic_settings);

    auto buffer = storage->writeObject(
        DB::StoredObject(path.string()), DB::WriteMode::Rewrite, /*attributes=*/ {}, /*buf_size=*/ 4096, atomic_settings);
    buffer->write("new", 3);
    buffer->next();

    EXPECT_EQ(listDirectory(directory).size(), 7u);

    storage->startup();

    const auto remaining = listDirectory(directory);
    EXPECT_EQ(remaining.size(), 6u) << "only the abandoned staging file must be removed";
    EXPECT_TRUE(std::find(remaining.begin(), remaining.end(), ".tmp_prefix.path_abcdefgh") == remaining.end());

    buffer->finalize();
    buffer.reset();

    EXPECT_EQ(readObject(storage, path).data, "new") << "the write in progress must not be disturbed";
    EXPECT_EQ(readObject(storage, directory / ".tmp_user_abcdefgh").data, "published");
    EXPECT_EQ(readObject(storage, directory / ".tmp_user_bcdefghi").data, "published atomically");
    EXPECT_EQ(fs::status(path).permissions() & fs::perms::sticky_bit, fs::perms::none)
        << "a published object must not carry the mark of a staging file";
    EXPECT_EQ(listDirectory(directory), (std::vector<std::string>{
        ".tmp_prefix.path_ABCDEFGH", ".tmp_prefix.path_bcdefghi", ".tmp_user_abcdefgh", ".tmp_user_bcdefghi", "prefix.path"}));

    /// A restart does not remove published objects either.
    storage->startup();
    EXPECT_EQ(listDirectory(directory).size(), 5u);
}

/// A writer clears the mark of its file only when it has published the file and removed the staging name. A process killed
/// in between leaves a marked object and, after a publication by a link, a marked staging name of the same file.
/// The next startup removes the staging name and keeps the object.
TEST(LocalObjectStorage, StartupKeepsObjectPublishedByKilledWriter)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_killed_after_publish");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto directory = root / "__meta" / "directory";
    const auto path = directory / "prefix.path";

    writeObject(storage, path, "published", DB::WriteSettings{});
    fs::permissions(path, fs::perms::sticky_bit, fs::perm_options::add);
    fs::create_hard_link(path, directory / ".tmp_prefix.path_abcdefgh");

    storage->startup();

    EXPECT_EQ(listDirectory(directory), std::vector<std::string>{"prefix.path"})
        << "the staging name must be removed, and the object must be kept";
    EXPECT_EQ(readObject(storage, path).data, "published");
}

/// A disk attached with `read_only` keeps a writable object storage, see `ReadOnlyDiskWrapper`. Its startup must not
/// remove the abandoned staging files: the reader may have no permission to, or the directory may be mounted read-only.
TEST(LocalObjectStorage, StartupOfReadOnlyDiskKeepsAbandonedStagingFiles)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_read_only_disk_staging");
    const auto & root = tmp.path;

    const auto directory = root / "__meta" / "directory";
    writeObject(makeLocalObjectStorage(root.string()), directory / "prefix.path", "previous", DB::WriteSettings{});

    {
        std::ofstream abandoned(directory / ".tmp_prefix.path_abcdefgh");
        abandoned << "partial";
    }
    fs::permissions(directory / ".tmp_prefix.path_abcdefgh", fs::perms::sticky_bit, fs::perm_options::add);

    DB::LocalObjectStorageSettings settings(/*disk_name_=*/"test_local", /*key_prefix_=*/root.string(), /*read_only_=*/false);
    settings.read_only_disk = true;
    auto storage = std::make_shared<DB::LocalObjectStorage>(std::move(settings));
    storage->startup();

    EXPECT_EQ(listDirectory(directory), (std::vector<std::string>{".tmp_prefix.path_abcdefgh", "prefix.path"}))
        << "the startup of a read-only disk must not remove anything";

    /// The writer of the directory removes the file on its own startup.
    makeLocalObjectStorage(root.string())->startup();
    EXPECT_EQ(listDirectory(directory), (std::vector<std::string>{"prefix.path"}));
}

/// A writer creates its staging file before it locks and marks it. A startup that runs in between must leave the file
/// alone: if it took the lock of the unmarked file, the writer would fail to take its own lock and abort the write.
TEST(LocalObjectStorage, StartupDoesNotDisturbStagingFileBeforeItIsLocked)
{
    ScopedTempDir tmp("ch_gtest_local_object_storage_staging_before_lock");
    const auto & root = tmp.path;

    auto storage = makeLocalObjectStorage(root.string());
    const auto directory = root / "__meta" / "directory";
    const auto path = directory / "prefix.path";

    writeObject(storage, path, "previous", DB::WriteSettings{});

    DB::WriteSettings atomic_settings;
    atomic_settings.object_storage_write_atomically = true;

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::local_object_storage_pause_before_staging_file_lock);
    std::exception_ptr writer_error;
    std::thread writer([&]
    {
        try
        {
            writeObject(storage, path, "new", atomic_settings);
        }
        catch (...)
        {
            writer_error = std::current_exception();
        }
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::local_object_storage_pause_before_staging_file_lock);
    EXPECT_EQ(listDirectory(directory).size(), 2u) << "the writer must have created its staging file";

    storage->startup();
    EXPECT_EQ(listDirectory(directory).size(), 2u) << "the staging file of the paused writer must not be removed";

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::local_object_storage_pause_before_staging_file_lock);
    writer.join();

    EXPECT_FALSE(writer_error) << "the write must not be disturbed by the startup";
    EXPECT_EQ(readObject(storage, path).data, "new");
    EXPECT_EQ(listDirectory(directory), (std::vector<std::string>{"prefix.path"}));
}
#endif
