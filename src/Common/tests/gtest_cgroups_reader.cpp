#if defined(OS_LINUX)

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromFile.h>
#include <base/cgroupsv1.h>
#include <Common/AsynchronousMetrics.h>
#include <Common/MemoryWorker.h>
#include <Common/filesystemHelpers.h>

using namespace DB;


const std::string SAMPLE_FILE[2] = {
    R"(cache 4673703936
rss 2232029184
rss_huge 0
shmem 0
mapped_file 344678400
dirty 4730880
writeback 135168
swap 0
pgpgin 2038569918
pgpgout 2036883790
pgfault 2055373287
pgmajfault 0
inactive_anon 2156335104
active_anon 0
inactive_file 1841305088
active_file 1653915648
unevictable 256008192
hierarchical_memory_limit 8589934592
hierarchical_memsw_limit 8589934592
total_cache 4673703936
total_rss 2232029184
total_rss_huge 0
total_shmem 0
total_mapped_file 344678400
total_dirty 4730880
total_writeback 135168
total_swap 0
total_pgpgin 2038569918
total_pgpgout 2036883790
total_pgfault 2055373287
total_pgmajfault 0
total_inactive_anon 2156335104
total_active_anon 0
total_inactive_file 2841305088
total_active_file 1653915648
total_unevictable 256008192
)",
    R"(anon 10429399040
file 17410793472
kernel 1537789952
kernel_stack 3833856
pagetables 65441792
sec_pagetables 0
percpu 15232
sock 4192
vmalloc 0
shmem 0
zswap 0
zswapped 0
file_mapped 344010752
file_dirty 2060857344
file_writeback 0
swapcached 0
anon_thp 0
file_thp 0
shmem_thp 0
inactive_anon 0
active_anon 10429370368
inactive_file 8693084160
active_file 8717561856
unevictable 0
slab_reclaimable 1460982504
slab_unreclaimable 5152864
slab 1466135368
workingset_refault_anon 0
workingset_refault_file 0
workingset_activate_anon 0
workingset_activate_file 0
workingset_restore_anon 0
workingset_restore_file 0
workingset_nodereclaim 0
pgscan 0
pgsteal 0
pgscan_kswapd 0
pgscan_direct 0
pgscan_khugepaged 0
pgsteal_kswapd 0
pgsteal_direct 0
pgsteal_khugepaged 0
pgfault 43026352
pgmajfault 36762
pgrefill 0
pgactivate 0
pgdeactivate 0
pglazyfree 259
pglazyfreed 0
zswpin 0
zswpout 0
thp_fault_alloc 0
thp_collapse_alloc 0
)"};

const std::string EXPECTED[2]
    = {"{\"active_anon\": 0, \"active_file\": 1653915648, \"cache\": 4673703936, \"dirty\": 4730880, \"hierarchical_memory_limit\": "
       "8589934592, \"hierarchical_memsw_limit\": 8589934592, \"inactive_anon\": 2156335104, \"inactive_file\": 1841305088, "
       "\"mapped_file\": 344678400, \"pgfault\": 2055373287, \"pgmajfault\": 0, \"pgpgin\": 2038569918, \"pgpgout\": 2036883790, \"rss\": "
       "2232029184, \"rss_huge\": 0, \"shmem\": 0, \"swap\": 0, \"total_active_anon\": 0, \"total_active_file\": 1653915648, "
       "\"total_cache\": 4673703936, \"total_dirty\": 4730880, \"total_inactive_anon\": 2156335104, \"total_inactive_file\": 2841305088, "
       "\"total_mapped_file\": 344678400, \"total_pgfault\": 2055373287, \"total_pgmajfault\": 0, \"total_pgpgin\": 2038569918, "
       "\"total_pgpgout\": 2036883790, \"total_rss\": 2232029184, \"total_rss_huge\": 0, \"total_shmem\": 0, \"total_swap\": 0, "
       "\"total_unevictable\": 256008192, \"total_writeback\": 135168, \"unevictable\": 256008192, \"writeback\": 135168}",
       "{\"active_anon\": 10429370368, \"active_file\": 8717561856, \"anon\": 10429399040, \"anon_thp\": 0, \"file\": 17410793472, "
       "\"file_dirty\": 2060857344, \"file_mapped\": 344010752, \"file_thp\": 0, \"file_writeback\": 0, \"inactive_anon\": 0, "
       "\"inactive_file\": 8693084160, \"kernel\": 1537789952, \"kernel_stack\": 3833856, \"pagetables\": 65441792, \"percpu\": 15232, "
       "\"pgactivate\": 0, \"pgdeactivate\": 0, \"pgfault\": 43026352, \"pglazyfree\": 259, \"pglazyfreed\": 0, \"pgmajfault\": 36762, "
       "\"pgrefill\": 0, \"pgscan\": 0, \"pgscan_direct\": 0, \"pgscan_khugepaged\": 0, \"pgscan_kswapd\": 0, \"pgsteal\": 0, "
       "\"pgsteal_direct\": 0, \"pgsteal_khugepaged\": 0, \"pgsteal_kswapd\": 0, \"sec_pagetables\": 0, \"shmem\": 0, \"shmem_thp\": 0, "
       "\"slab\": 1466135368, \"slab_reclaimable\": 1460982504, \"slab_unreclaimable\": 5152864, \"sock\": 4192, \"swapcached\": 0, "
       "\"thp_collapse_alloc\": 0, \"thp_fault_alloc\": 0, \"unevictable\": 0, \"vmalloc\": 0, \"workingset_activate_anon\": 0, "
       "\"workingset_activate_file\": 0, \"workingset_nodereclaim\": 0, \"workingset_refault_anon\": 0, \"workingset_refault_file\": 0, "
       "\"workingset_restore_anon\": 0, \"workingset_restore_file\": 0, \"zswap\": 0, \"zswapped\": 0, \"zswpin\": 0, \"zswpout\": 0}"};


class CgroupsMemoryUsageObserverFixture : public ::testing::TestWithParam<ICgroupsReader::CgroupsVersion>
{
    void SetUp() override
    {
        const uint8_t version = static_cast<uint8_t>(GetParam());
        tmp_dir = fmt::format("./test_cgroups_{}", magic_enum::enum_name(GetParam()));
        fs::create_directories(tmp_dir);

        auto stat_file = WriteBufferFromFile(tmp_dir + "/memory.stat");
        stat_file.write(SAMPLE_FILE[version].data(), SAMPLE_FILE[version].size());
        stat_file.finalize();
        stat_file.sync();

        if (GetParam() == ICgroupsReader::CgroupsVersion::V2)
        {
            auto current_file = WriteBufferFromFile(tmp_dir + "/memory.current");
            current_file.write("29645422592", 11);
            current_file.finalize();
            current_file.sync();
        }
    }

protected:
    std::string tmp_dir;
};


TEST_P(CgroupsMemoryUsageObserverFixture, ReadMemoryUsageTest)
{
    const auto version = GetParam();
    auto reader = ICgroupsReader::createCgroupsReader(version, tmp_dir);
    ASSERT_EQ(
        reader->readMemoryUsage(),
        version == ICgroupsReader::CgroupsVersion::V1 ? /* rss from memory.stat */ 2232029184
                                                                  : /* anon+sock+kernel-slab_reclaimable from memory.stat */ 10506210680);
}


TEST_P(CgroupsMemoryUsageObserverFixture, ReadMemoryUsageAndInactiveFileTest)
{
    const auto version = GetParam();
    auto reader = ICgroupsReader::createCgroupsReader(version, tmp_dir);
    auto result = reader->readMemoryUsageAndInactiveFile();

    /// The usage reported here must match readMemoryUsage exactly: both compute it with the same
    /// `calculateUsage` helper, so a single source of truth is guaranteed and the two values can never diverge.
    ASSERT_EQ(result.usage, reader->readMemoryUsage());

    /// On an intact `memory.stat`, the best-effort combined read used by `AsynchronousMetrics`
    /// returns exactly the strict result, with `inactive_file` present.
    auto optional_result = reader->readMemoryUsageAndOptionalInactiveFile();
    ASSERT_EQ(optional_result.usage, result.usage);
    ASSERT_TRUE(result.inactive_file.has_value());
    ASSERT_TRUE(optional_result.inactive_file.has_value());
    ASSERT_EQ(*optional_result.inactive_file, *result.inactive_file);

    if (version == ICgroupsReader::CgroupsVersion::V1)
    {
        ASSERT_EQ(result.usage, 2232029184); /* rss */
        /// The fixture deliberately has `inactive_file` (1841305088) != `total_inactive_file` (2841305088),
        /// so this assertion proves the reader returns the hierarchical `total_*` value (matching cAdvisor).
        ASSERT_EQ(*result.inactive_file, 2841305088); /* total_inactive_file */
    }
    else
    {
        ASSERT_EQ(result.usage, 10506210680); /* anon + sock + kernel - slab_reclaimable */
        ASSERT_EQ(*result.inactive_file, 8693084160); /* inactive_file */
    }
}


TEST_P(CgroupsMemoryUsageObserverFixture, DumpAllStatsTest)
{
    const auto version = GetParam();
    auto reader = ICgroupsReader::createCgroupsReader(version, tmp_dir);
    ASSERT_EQ(reader->dumpAllStats(), EXPECTED[static_cast<uint8_t>(version)]);
}


INSTANTIATE_TEST_SUITE_P(
    CgroupsMemoryUsageObserverTests,
    CgroupsMemoryUsageObserverFixture,
    ::testing::Values(ICgroupsReader::CgroupsVersion::V1, ICgroupsReader::CgroupsVersion::V2));


/// Test cgroupv2 memory.stat without kernel/slab_reclaimable (older kernels).
/// Result should be just anon + sock.
TEST(CgroupsV2NoKernel, ReadMemoryUsageTest)
{
    std::string tmp_dir = "./test_cgroups_v2_no_kernel";
    fs::create_directories(tmp_dir);

    auto stat_file = WriteBufferFromFile(tmp_dir + "/memory.stat");
    std::string content = R"(anon 5000000000
file 1000000000
sock 1000
inactive_anon 0
active_anon 5000000000
)";
    stat_file.write(content.data(), content.size());
    stat_file.finalize();
    stat_file.sync();

    auto reader = ICgroupsReader::createCgroupsReader(ICgroupsReader::CgroupsVersion::V2, tmp_dir);
    ASSERT_EQ(reader->readMemoryUsage(), /* anon + sock */ 5000001000);

    fs::remove_all(tmp_dir);
}

/// When `memory.stat` does not contain the inactive-file key at all (`inactive_file` on v2,
/// `total_inactive_file` on v1), the statistic is unavailable, not zero: both the strict and the
/// best-effort combined read must return an empty `inactive_file`, so that `AsynchronousMetrics`
/// omits `CGroupMemoryInactiveFile` instead of publishing a bogus `0`. The usage is unaffected.
TEST(CgroupsMissingInactiveFile, MetricIsAbsentNotZero)
{
    struct Case
    {
        ICgroupsReader::CgroupsVersion version;
        std::string dir;
        std::string content;
        uint64_t expected_usage;
    };

    const std::vector<Case> cases = {
        /// `inactive_file` is present but the hierarchical `total_inactive_file` (the one the v1 reader uses) is not.
        {ICgroupsReader::CgroupsVersion::V1,
         "./test_cgroups_v1_missing_inactive_file",
         "cache 4673703936\nrss 2232029184\ninactive_file 1841305088\ntotal_rss 2232029184\n",
         2232029184},
        /// A minimal v2 trace of an older kernel, as in `CgroupsV2NoKernel`.
        {ICgroupsReader::CgroupsVersion::V2,
         "./test_cgroups_v2_missing_inactive_file",
         "anon 5000000000\nfile 1000000000\nsock 1000\ninactive_anon 0\nactive_anon 5000000000\n",
         5000001000},
    };

    for (const auto & test_case : cases)
    {
        fs::create_directories(test_case.dir);
        auto stat_file = WriteBufferFromFile(test_case.dir + "/memory.stat");
        stat_file.write(test_case.content.data(), test_case.content.size());
        stat_file.finalize();
        stat_file.sync();

        auto reader = ICgroupsReader::createCgroupsReader(test_case.version, test_case.dir);

        auto result = reader->readMemoryUsageAndInactiveFile();
        ASSERT_EQ(result.usage, test_case.expected_usage);
        ASSERT_FALSE(result.inactive_file.has_value());

        auto optional_result = reader->readMemoryUsageAndOptionalInactiveFile();
        ASSERT_EQ(optional_result.usage, test_case.expected_usage);
        ASSERT_FALSE(optional_result.inactive_file.has_value());

        /// Repeated reads on the same reader must not resurrect the key from a previous pass.
        ASSERT_EQ(reader->readMemoryUsage(), test_case.expected_usage);
        ASSERT_FALSE(reader->readMemoryUsageAndInactiveFile().inactive_file.has_value());

        fs::remove_all(test_case.dir);
    }
}

/// A broken `inactive_file` / `total_inactive_file` line must not affect `readMemoryUsage`:
/// that path is long-standing and is used by `MemoryWorker` and by the dynamic hard limit,
/// so it only parses the keys the usage value is made of. Only the new
/// `readMemoryUsageAndInactiveFile` (used by the `CGroupMemoryInactiveFile` metric) sees the failure.
TEST(CgroupsBrokenInactiveFile, UsageIsUnaffected)
{
    struct Case
    {
        ICgroupsReader::CgroupsVersion version;
        std::string dir;
        std::string content;
        uint64_t expected_usage;
    };

    /// The last line is truncated (the key is not followed by a value), as it would be for a short read.
    const std::vector<Case> cases = {
        {ICgroupsReader::CgroupsVersion::V1,
         "./test_cgroups_v1_broken_inactive_file",
         "rss 2232029184\ntotal_rss 2232029184\ntotal_inactive_file",
         2232029184},
        {ICgroupsReader::CgroupsVersion::V2,
         "./test_cgroups_v2_broken_inactive_file",
         "anon 5000000000\nsock 1000\nkernel 2000000000\nslab_reclaimable 1000000000\ninactive_file",
         6000001000},
    };

    for (const auto & test_case : cases)
    {
        fs::create_directories(test_case.dir);
        auto stat_file = WriteBufferFromFile(test_case.dir + "/memory.stat");
        stat_file.write(test_case.content.data(), test_case.content.size());
        stat_file.finalize();
        stat_file.sync();

        auto reader = ICgroupsReader::createCgroupsReader(test_case.version, test_case.dir);
        ASSERT_EQ(reader->readMemoryUsage(), test_case.expected_usage);
        ASSERT_ANY_THROW(reader->readMemoryUsageAndInactiveFile());
        /// The usage path keeps working even after the other one has failed.
        ASSERT_EQ(reader->readMemoryUsage(), test_case.expected_usage);

        /// The best-effort combined read used by `AsynchronousMetrics` must not throw here:
        /// it still reports the usage (so the pre-existing cgroup metrics keep updating) and
        /// only leaves `inactive_file` empty (so only `CGroupMemoryInactiveFile` is skipped).
        auto optional_result = reader->readMemoryUsageAndOptionalInactiveFile();
        ASSERT_EQ(optional_result.usage, test_case.expected_usage);
        ASSERT_FALSE(optional_result.inactive_file.has_value());

        fs::remove_all(test_case.dir);
    }
}

/// cgroup v1 `memory.stat` is non-hierarchical for `rss`: it only counts processes directly in
/// that cgroup, while `total_rss` aggregates descendants. On systemd hosts ClickHouse lives in a
/// child cgroup such as `/system.slice/clickhouse-server.service`, while the root cgroup only has a
/// few MiB of processes left in it. Resolve the process's own cgroup directory from
/// `/proc/self/cgroup` + `/proc/self/mountinfo` instead of always reading the mount root, so that
/// `MemoryWorker` (and `CGroupMemoryUsed`) observe ClickHouse's real resident memory rather
/// than ~0.
TEST(CgroupsV1PathResolution, ResolveProcessCgroup)
{
    const auto base = fs::absolute("./test_cgroups_v1_path_resolution");
    fs::remove_all(base);

    auto write_file = [](const fs::path & path, const std::string & content)
    {
        fs::create_directories(path.parent_path());
        WriteBufferFromFile file(path.string());
        file.write(content.data(), content.size());
        file.finalize();
        file.sync();
    };

    auto make_mountinfo_line = [](const std::string & root, const std::string & mount_point, const std::string & options, const std::string & fs_type = "cgroup")
    {
        return fmt::format("31 23 0:28 {} {} rw,nosuid,nodev,noexec,relatime - {} cgroup {}\n", root, mount_point, fs_type, options);
    };

    const auto memory_mount = base / "sys/fs/cgroup/memory";
    const auto service = memory_mount / "system.slice/clickhouse-server.service";
    write_file(memory_mount / "memory.stat", "rss 5058560\ntotal_rss 52698411008\n");
    write_file(memory_mount / "memory.limit_in_bytes", "9223372036854771712\n");
    write_file(service / "memory.stat", "rss 47701954560\ntotal_rss 47701954560\n");
    write_file(service / "memory.limit_in_bytes", "8589934592\n");
    write_file(memory_mount / "kubepods/pod1/abc.scope/memory.stat", "rss 12345\n");

    const auto default_mountinfo = make_mountinfo_line("/", memory_mount.string(), "rw,memory");

    /// Basic v1 line: controller is `memory`, path points at the service child cgroup.
    {
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n12:perf_event:/\n", default_mountinfo);
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, service.lexically_normal().string());
        ASSERT_EQ(resolved->mount_point, memory_mount.lexically_normal().string());
    }

    /// A reader opened on the resolved path reports the service cgroup's `rss`, not the tiny
    /// root cgroup value (regression for the dynamic hard-limit undercount).
    {
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n", default_mountinfo);
        ASSERT_TRUE(resolved.has_value());
        auto reader = ICgroupsReader::createCgroupsReader(ICgroupsReader::CgroupsVersion::V1, resolved->path);
        ASSERT_EQ(reader->readMemoryUsage(), 47701954560ull);
    }

    /// Resolving `memory.limit_in_bytes` (used by `getMemoryAmountOrZero`) returns the service
    /// cgroup's own directory rather than the mount root, and `readCgroupsV1EffectiveMemoryLimit`
    /// returns the tighter service cap (8 GiB) over the unlimited root.
    {
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n", default_mountinfo, "memory.limit_in_bytes");
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, service.lexically_normal().string());
        auto limit = readCgroupsV1EffectiveMemoryLimit(*resolved);
        ASSERT_TRUE(limit.has_value());
        ASSERT_EQ(*limit, 8589934592ull);
    }

    /// Inherited container memory cap: when the visible mount root has a finite limit (8 GiB)
    /// and the process's child service cgroup has no local limit (`PAGE_COUNTER_MAX`),
    /// `readCgroupsV1EffectiveMemoryLimit` must still return the inherited 8 GiB cap rather
    /// than ignoring it.
    {
        const auto container_root = base / "container-inherited-limit/memory";
        const auto container_service = container_root / "system.slice/clickhouse-server.service";
        write_file(container_root / "memory.limit_in_bytes", "8589934592\n");
        write_file(container_service / "memory.limit_in_bytes", "9223372036854771712\n");
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/", container_root.string(), "rw,memory"),
            "memory.limit_in_bytes");
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, container_service.lexically_normal().string());
        ASSERT_EQ(resolved->mount_point, container_root.lexically_normal().string());
        auto limit = readCgroupsV1EffectiveMemoryLimit(*resolved);
        ASSERT_TRUE(limit.has_value());
        ASSERT_EQ(*limit, 8589934592ull);
    }

    /// Bind-mounted leaf whose local `memory.limit_in_bytes` is unlimited, while an outer
    /// ancestor above the bind mount imposes a cap reflected in `hierarchical_memory_limit`.
    {
        const auto bind_leaf = base / "container-hierarchical-stat/memory";
        write_file(bind_leaf / "memory.limit_in_bytes", "9223372036854771712\n");
        write_file(bind_leaf / "memory.stat", "rss 123456\nhierarchical_memory_limit 6442450944\n");
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/kubepods/pod1/ctr1\n",
            make_mountinfo_line("/kubepods/pod1/ctr1", bind_leaf.string(), "rw,memory"),
            "memory.limit_in_bytes");
        ASSERT_TRUE(resolved.has_value());
        auto limit = readCgroupsV1EffectiveMemoryLimit(*resolved);
        ASSERT_TRUE(limit.has_value());
        ASSERT_EQ(*limit, 6442450944ull);
    }

    /// cgroup v2-looking entries (`0::/`) and unrelated controllers are ignored; `memory` may
    /// also be listed together with other controllers.
    {
        auto resolved = resolveCgroupsV1MemoryPath(
            "0::/\n1:name=systemd:/system.slice/foo.service\n4:cpu,memory:/kubepods/pod1/abc.scope\n",
            default_mountinfo);
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, (memory_mount / "kubepods/pod1/abc.scope").lexically_normal().string());
    }

    /// The root cgroup is addressed as `/`.
    {
        auto resolved = resolveCgroupsV1MemoryPath("12:memory:/\n", default_mountinfo);
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, memory_mount.lexically_normal().string());
    }

    /// Non-default mount point: the mount point comes from mountinfo, not from a hardcoded
    /// `/sys/fs/cgroup/memory` path.
    {
        const auto custom_mount = base / "custom/cg-memory";
        const auto custom_service = custom_mount / "system.slice/clickhouse-server.service";
        write_file(custom_service / "memory.stat", "rss 999\n");
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/", custom_mount.string(), "rw,cpu,memory"));
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, custom_service.lexically_normal().string());
    }

    /// Container bind mount: mountinfo's mount root is the process's cgroup, so the target is
    /// the mount point itself.
    {
        const auto container_mount = base / "container-cgroup-memory";
        write_file(container_mount / "memory.stat", "rss 7777\n");
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/system.slice/clickhouse-server.service", container_mount.string(), "rw,memory"));
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, container_mount.lexically_normal().string());
    }

    /// Container bind mount with octal-escaped backslash (`\134`) in mountinfo's mount root,
    /// as generated by systemd unit names like `clickhouse@foo\x2dbar.service`.
    {
        const auto escaped_root_mount = base / "container-escaped-root";
        write_file(escaped_root_mount / "memory.stat", "rss 4444\n");
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse@foo\\x2dbar.service\n",
            make_mountinfo_line("/system.slice/clickhouse@foo\\134x2dbar.service", escaped_root_mount.string(), "rw,memory"));
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, escaped_root_mount.lexically_normal().string());
    }

    /// Mount point containing spaces, octal-escaped as `\040` in `/proc/self/mountinfo`.
    {
        const auto spaced_mount = base / "mount with spaces/memory";
        const auto spaced_service = spaced_mount / "system.slice/clickhouse-server.service";
        write_file(spaced_service / "memory.stat", "rss 5555\n");
        const std::string encoded_mount = (base / "mount\\040with\\040spaces/memory").string();
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/", encoded_mount, "rw,memory"));
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, spaced_service.lexically_normal().string());
    }

    /// Cgroup namespace with an inherited outer mount: the kernel reports the mount root as
    /// `/..` (or `/../..`) relative to the namespace root. `lexically_normal` must not clamp
    /// `/..` to `/` and accept the outer ancestor's `memory.stat` (`rss 0`).
    {
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/\n",
            make_mountinfo_line("/..", memory_mount.string(), "rw,memory"))
                         .has_value());
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/\n",
            make_mountinfo_line("/../..", memory_mount.string(), "rw,memory"))
                         .has_value());
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/child\n",
            make_mountinfo_line("/../other", memory_mount.string(), "rw,memory"))
                         .has_value());

        /// If a second mount is properly mounted inside the namespace (root `/`), skip `/..`
        /// and select the namespace mount.
        const auto ns_mount = base / "ns-cgroup-memory";
        write_file(ns_mount / "memory.stat", "rss 654321\n");
        const std::string two_mounts
            = make_mountinfo_line("/..", memory_mount.string(), "rw,memory")
            + make_mountinfo_line("/", ns_mount.string(), "rw,memory");
        auto resolved = resolveCgroupsV1MemoryPath("13:memory:/\n", two_mounts);
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, ns_mount.lexically_normal().string());

        /// For memory sizing (`getMemoryAmountOrZero` via `resolveCgroupsV1EffectiveMemoryLimit`),
        /// an inherited ancestor namespace mount (`/..`, `/../..`) still imposes a binding upper
        /// bound on the process even though its non-hierarchical `rss` must not be used.
        const auto ns_parent_mount = base / "ns-parent-limit/memory";
        write_file(ns_parent_mount / "memory.limit_in_bytes", "8589934592\n");
        auto ns_limit = resolveCgroupsV1EffectiveMemoryLimit(
            "13:memory:/\n",
            make_mountinfo_line("/..", ns_parent_mount.string(), "rw,memory"));
        ASSERT_TRUE(ns_limit.has_value());
        ASSERT_EQ(*ns_limit, 8589934592ull);

        auto deep_ns_limit = resolveCgroupsV1EffectiveMemoryLimit(
            "13:memory:/\n",
            make_mountinfo_line("/../..", ns_parent_mount.string(), "rw,memory"));
        ASSERT_TRUE(deep_ns_limit.has_value());
        ASSERT_EQ(*deep_ns_limit, 8589934592ull);

        /// A sibling namespace mount root (`/../other`) is not an ancestor and must not cap
        /// the process's memory limit.
        ASSERT_FALSE(resolveCgroupsV1EffectiveMemoryLimit(
            "13:memory:/\n",
            make_mountinfo_line("/../other", ns_parent_mount.string(), "rw,memory"))
                         .has_value());

        /// When both an ancestor `/..` mount (8 GiB) and an unlimited namespace `/` mount exist,
        /// the tighter inherited 8 GiB cap is preserved.
        write_file(ns_mount / "memory.limit_in_bytes", "9223372036854771712\n");
        auto combined_limit = resolveCgroupsV1EffectiveMemoryLimit(
            "13:memory:/\n",
            make_mountinfo_line("/..", ns_parent_mount.string(), "rw,memory")
                + make_mountinfo_line("/", ns_mount.string(), "rw,memory"));
        ASSERT_TRUE(combined_limit.has_value());
        ASSERT_EQ(*combined_limit, 8589934592ull);
    }

    /// Multiple memory-controller entries: use the one that has an exact matching directory.
    {
        auto resolved = resolveCgroupsV1MemoryPath(
            "13:memory:/does/not/exist\n14:memory:/system.slice/clickhouse-server.service\n",
            default_mountinfo);
        ASSERT_TRUE(resolved.has_value());
        ASSERT_EQ(resolved->path, service.lexically_normal().string());
    }

    /// A cgroup path outside the mount's root cannot be resolved through that mount.
    {
        const auto container_mount = base / "container-cgroup-other";
        write_file(container_mount / "memory.stat", "rss 8888\n");
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/system.slice/other.service", container_mount.string(), "rw,memory"))
                         .has_value());
        /// Shared string prefix that is not a path ancestor must also be rejected.
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/other.service2\n",
            make_mountinfo_line("/system.slice/other.service", container_mount.string(), "rw,memory"))
                         .has_value());
    }

    /// No ancestor fallback: if the exact process cgroup directory has no `memory.stat`, do not
    /// silently fall back to the root cgroup (which has a `memory.stat` with unrelated usage).
    {
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/does-not-exist.service\n", default_mountinfo)
                         .has_value());
    }

    /// No memory-controller line (only cgroup v2 / unrelated hierarchies): cannot resolve.
    ASSERT_FALSE(resolveCgroupsV1MemoryPath("0::/\n1:name=systemd:/foo\n", default_mountinfo).has_value());

    /// The memory cgroup is mounted, but not by a mount that provides the memory controller.
    {
        ASSERT_FALSE(resolveCgroupsV1MemoryPath(
            "13:memory:/system.slice/clickhouse-server.service\n",
            make_mountinfo_line("/", memory_mount.string(), "rw,cpu"))
                         .has_value());
    }

    fs::remove_all(base);
}

namespace
{

class TestAsynchronousMetrics : public AsynchronousMetrics
{
public:
    TestAsynchronousMetrics()
        : AsynchronousMetrics(
            /* update_period_seconds = */ 60,
            [] { return std::vector<ProtocolServerMetrics>{}; },
            /* update_jemalloc_epoch_ = */ false,
            /* update_rss_ = */ false,
            /* collect_psi_metrics = */ false)
    {
    }

    using AsynchronousMetrics::setCgroupV1MemoryPathForTest;

private:
    void updateImpl(TimePoint, TimePoint, bool, bool, AsynchronousMetricValues &) override { }
};

}

/// Regression test for `AsynchronousMetrics` on cgroup v1: `CGroupMemoryTotal` and
/// `CGroupMemoryUsed` must both be read from the resolved process cgroup (not pairing the
/// mount root's limit with the service cgroup's usage), inherited container limits must be
/// respected when the service cgroup is locally unlimited, and metrics must remain available
/// when the memory controller is mounted at a non-default mount point.
TEST(CgroupsV1AsynchronousMetrics, LimitAndUsageFromResolvedCgroup)
{
    const auto base = fs::absolute("./test_cgroups_v1_async_metrics");
    fs::remove_all(base);

    auto write_file = [](const fs::path & path, const std::string & content)
    {
        fs::create_directories(path.parent_path());
        WriteBufferFromFile file(path.string());
        file.write(content.data(), content.size());
        file.finalize();
        file.sync();
    };

    const auto memory_mount = base / "sys/fs/cgroup/memory";
    const auto service = memory_mount / "system.slice/clickhouse-server.service";
    write_file(memory_mount / "memory.limit_in_bytes", "9223372036854771712\n");
    write_file(memory_mount / "memory.stat", "rss 5058560\ntotal_inactive_file 999999\n");
    write_file(service / "memory.limit_in_bytes", "8589934592\n");
    write_file(service / "memory.stat", "rss 4294967296\ntotal_inactive_file 1073741824\n");

    const std::string mountinfo = fmt::format(
        "31 23 0:28 / {} rw,nosuid,nodev,noexec,relatime - cgroup cgroup rw,memory\n", memory_mount.string());
    auto resolved = resolveCgroupsV1MemoryPath("13:memory:/system.slice/clickhouse-server.service\n", mountinfo);
    ASSERT_TRUE(resolved.has_value());

    TestAsynchronousMetrics metrics;
    metrics.setCgroupV1MemoryPathForTest(resolved->path, resolved->mount_point);
    metrics.update(std::chrono::system_clock::now(), /* force_update = */ true);

    auto values = metrics.getValues();
    ASSERT_TRUE(values.contains("CGroupMemoryTotal"));
    ASSERT_TRUE(values.contains("CGroupMemoryUsed"));
    ASSERT_TRUE(values.contains("CGroupMemoryInactiveFile"));
    EXPECT_EQ(values.at("CGroupMemoryTotal").value, 8589934592.0);
    EXPECT_EQ(values.at("CGroupMemoryUsed").value, 4294967296.0);
    EXPECT_EQ(values.at("CGroupMemoryInactiveFile").value, 1073741824.0);

    /// Container with a finite mount-root limit (8 GiB) and a locally unlimited service cgroup:
    /// `CGroupMemoryTotal` must still report the inherited 8 GiB cap alongside service RSS.
    const auto inherited_mount = base / "container-inherited/memory";
    const auto inherited_service = inherited_mount / "system.slice/clickhouse-server.service";
    write_file(inherited_mount / "memory.limit_in_bytes", "8589934592\n");
    write_file(inherited_service / "memory.limit_in_bytes", "9223372036854771712\n");
    write_file(inherited_service / "memory.stat", "rss 3221225472\n");

    const std::string inherited_mountinfo = fmt::format(
        "33 23 0:30 / {} rw - cgroup cgroup rw,memory\n", inherited_mount.string());
    auto inherited_resolved = resolveCgroupsV1MemoryPath("13:memory:/system.slice/clickhouse-server.service\n", inherited_mountinfo);
    ASSERT_TRUE(inherited_resolved.has_value());

    metrics.setCgroupV1MemoryPathForTest(inherited_resolved->path, inherited_resolved->mount_point);
    metrics.update(std::chrono::system_clock::now(), /* force_update = */ true);

    auto inherited_values = metrics.getValues();
    ASSERT_TRUE(inherited_values.contains("CGroupMemoryTotal"));
    ASSERT_TRUE(inherited_values.contains("CGroupMemoryUsed"));
    EXPECT_EQ(inherited_values.at("CGroupMemoryTotal").value, 8589934592.0);
    EXPECT_EQ(inherited_values.at("CGroupMemoryUsed").value, 3221225472.0);

    /// Non-default mount point: metrics are still published from the resolved directory.
    const auto custom_mount = base / "custom/cg-memory";
    const auto custom_service = custom_mount / "system.slice/clickhouse-server.service";
    write_file(custom_service / "memory.limit_in_bytes", "4294967296\n");
    write_file(custom_service / "memory.stat", "rss 2147483648\n");

    const std::string custom_mountinfo = fmt::format(
        "32 23 0:29 / {} rw - cgroup cgroup rw,memory\n", custom_mount.string());
    auto custom_resolved = resolveCgroupsV1MemoryPath("13:memory:/system.slice/clickhouse-server.service\n", custom_mountinfo);
    ASSERT_TRUE(custom_resolved.has_value());

    metrics.setCgroupV1MemoryPathForTest(custom_resolved->path, custom_resolved->mount_point);
    metrics.update(std::chrono::system_clock::now(), /* force_update = */ true);

    auto custom_values = metrics.getValues();
    ASSERT_TRUE(custom_values.contains("CGroupMemoryTotal"));
    ASSERT_TRUE(custom_values.contains("CGroupMemoryUsed"));
    EXPECT_EQ(custom_values.at("CGroupMemoryTotal").value, 4294967296.0);
    EXPECT_EQ(custom_values.at("CGroupMemoryUsed").value, 2147483648.0);

    fs::remove_all(base);
}

/// Decision matrix for the cgroup-aware dynamic hard-limit headroom computation
/// (`MemoryWorker::readAvailableForDynamicLimit`), exercised through the pure
/// `decideCgroupLevelAvailability` helper so the cases do not require real cgroup files.
TEST(DynamicHardLimitCgroupDecision, DecideCgroupLevelAvailability)
{
    using namespace MemoryWorkerHelpers;
    constexpr uint64_t host_ram = 64ull << 30; /// 64 GiB

    /// Finite ancestor `memory.max` with same-level `memory.current`: headroom = max - used.
    {
        auto d = decideCgroupLevelAvailability("10000000000", /* used = */ 3000000000, host_ram);
        ASSERT_EQ(d.kind, CgroupLevelKind::Finite);
        ASSERT_EQ(d.available, 7000000000ull);
    }

    /// A finite limit may have trailing fields/whitespace; only the first token matters.
    {
        auto d = decideCgroupLevelAvailability("10000000000\n", /* used = */ 1, host_ram);
        ASSERT_EQ(d.kind, CgroupLevelKind::Finite);
        ASSERT_EQ(d.available, 9999999999ull);
    }

    /// Usage at or above the limit is a genuine "fully under pressure" signal: available = 0,
    /// distinct from a read failure (which the caller turns into `std::nullopt`).
    {
        auto d = decideCgroupLevelAvailability("10000000000", /* used = */ 10000000000, host_ram);
        ASSERT_EQ(d.kind, CgroupLevelKind::Finite);
        ASSERT_EQ(d.available, 0ull);

        auto d2 = decideCgroupLevelAvailability("10000000000", /* used = */ 20000000000, host_ram);
        ASSERT_EQ(d2.kind, CgroupLevelKind::Finite);
        ASSERT_EQ(d2.available, 0ull);
    }

    /// cgroup v2 `"max"` token: no limit at this level.
    {
        auto d = decideCgroupLevelAvailability("max", /* used = */ 123, host_ram);
        ASSERT_EQ(d.kind, CgroupLevelKind::Unbounded);
    }

    /// cgroup v1 "no limit" sentinel (>= host RAM, e.g. PAGE_COUNTER_MAX ~ 2^63): unbounded.
    {
        auto d = decideCgroupLevelAvailability("9223372036854771712", /* used = */ 123, host_ram);
        ASSERT_EQ(d.kind, CgroupLevelKind::Unbounded);

        /// A limit exactly at host RAM is also treated as unbounded.
        auto d2 = decideCgroupLevelAvailability(std::to_string(host_ram), /* used = */ 0, host_ram);
        ASSERT_EQ(d2.kind, CgroupLevelKind::Unbounded);
    }

    /// With the sentinel filter disabled (`host_memory_bytes == 0`), a huge value is finite.
    {
        auto d = decideCgroupLevelAvailability("9223372036854771712", /* used = */ 0, /* host_memory_bytes = */ 0);
        ASSERT_EQ(d.kind, CgroupLevelKind::Finite);
    }

    /// A `0` limit or an unparseable token is treated as "no usable finite limit", not as a
    /// zero-headroom finite limit (a `0` cap is never a real budget for a running server).
    {
        auto zero = decideCgroupLevelAvailability("0", /* used = */ 0, host_ram);
        ASSERT_EQ(zero.kind, CgroupLevelKind::Unbounded);

        auto garbage = decideCgroupLevelAvailability("not-a-number", /* used = */ 0, host_ram);
        ASSERT_EQ(garbage.kind, CgroupLevelKind::Unbounded);

        auto empty = decideCgroupLevelAvailability("", /* used = */ 0, host_ram);
        ASSERT_EQ(empty.kind, CgroupLevelKind::Unbounded);
    }
}

/// The reclaimable term subtracted from a cgroup v2 level's `memory.current` so that warm
/// page cache and reclaimable slab count as headroom (mirroring `MemAvailable`) rather than
/// as usage. See `MemoryWorker::readAvailableForDynamicLimit`.
TEST(DynamicHardLimitCgroupDecision, ReclaimableFromCgroupV2Stat)
{
    using namespace MemoryWorkerHelpers;

    /// All three reclaimable categories present: result is their sum.
    {
        ReadBufferFromString buf(SAMPLE_FILE[static_cast<uint8_t>(ICgroupsReader::CgroupsVersion::V2)]);
        ASSERT_EQ(
            reclaimableFromCgroupV2Stat(buf),
            /* active_file + inactive_file + slab_reclaimable */ 8717561856ull + 8693084160ull + 1460982504ull);
    }

    /// Older kernels may omit `slab_reclaimable`; missing keys count as 0.
    {
        std::string content = R"(anon 5000000000
file 1000000000
active_file 600000000
inactive_file 400000000
)";
        ReadBufferFromString buf(content);
        ASSERT_EQ(reclaimableFromCgroupV2Stat(buf), /* active_file + inactive_file */ 1000000000ull);
    }

    /// No reclaimable categories at all: nothing to discount.
    {
        std::string content = R"(anon 5000000000
sock 1000
)";
        ReadBufferFromString buf(content);
        ASSERT_EQ(reclaimableFromCgroupV2Stat(buf), 0ull);
    }
}

#endif
