/// Unit tests of the boot-time CPU id -> arena index map (`perCPUArenaMapBuild`): the assertions of jemalloc's
/// `test/unit/percpu_arena_map.c` with synthetic topologies (dense and sparse affinity masks, CPU ids outside the map,
/// physical cores with and without SMT, partial and unknown cores).

#include <allocator/Arenas.h>

#include "Test.h"

#include <climits>
#include <cstring>

using namespace jemalloc;

namespace
{

constexpr unsigned test_num_cpus[] = {1, 2, 3, 4, 5, 7, 8, 64, 88, 176, 1023, 4094};

uint16_t map[PER_CPU_ARENA_MAX_CPUS];
unsigned cpus[PER_CPU_ARENA_MAX_CPUS];
unsigned keys[PER_CPU_ARENA_MAX_CPUS];

/// Invariants every mapping owes its callers: every CPU id maps somewhere in range, and every group is reachable from
/// an allowed CPU.
void checkMapWellFormed(unsigned n, unsigned num_groups)
{
    static bool seen[PER_CPU_ARENA_MAX_CPUS];

    CHECK(num_groups > 0);
    CHECK(num_groups <= n);

    /// An affinity-restricted process counts only the CPUs in its mask but is still told the machine-wide CPU id, so
    /// ids outside the mask are reachable and must still land on a real arena.
    bool all_in_range = true;
    for (unsigned cpu = 0; cpu < PER_CPU_ARENA_MAX_CPUS; ++cpu)
        all_in_range &= map[cpu] < num_groups;
    CHECK(all_in_range);

    std::memset(seen, 0, sizeof(seen));
    for (unsigned pos = 0; pos < n; ++pos)
        seen[map[cpus[pos]]] = true;
    bool all_reachable = true;
    for (unsigned g = 0; g < num_groups; ++g)
        all_reachable &= seen[g];
    CHECK(all_reachable);
}

unsigned build(unsigned n)
{
    unsigned num_groups = 0;
    perCPUArenaMapBuild(map, PER_CPU_ARENA_MAX_CPUS, cpus, keys, n, &num_groups);
    checkMapWellFormed(n, num_groups);
    return num_groups;
}

/// Allowed CPUs `first .. first + n - 1`, keyed as `core_key` says.
unsigned buildRange(unsigned first, unsigned n, unsigned (*core_key)(unsigned cpu))
{
    for (unsigned pos = 0; pos < n; ++pos)
    {
        cpus[pos] = first + pos;
        keys[pos] = core_key(first + pos);
    }
    return build(n);
}

/// 176 CPUs, siblings N and N + 88 (x86 Linux numbering).
unsigned keyHalfSplit(unsigned cpu)
{
    return cpu % 88;
}

/// Siblings 2k and 2k + 1 (Windows, FreeBSD, many VMs).
unsigned keyAdjacent(unsigned cpu)
{
    return cpu & ~1U;
}

unsigned keySMT4(unsigned cpu)
{
    return cpu & ~3U;
}

unsigned keyNoSMT(unsigned cpu)
{
    return cpu;
}

}

TEST(PerCPUArenaMap, Dense)
{
    for (unsigned n : test_num_cpus)
    {
        for (unsigned cpu = 0; cpu < n; ++cpu)
            cpus[cpu] = keys[cpu] = cpu;
        /// percpu uses one arena per CPU.
        CHECK_EQ(build(n), n);
        bool identity = true;
        for (unsigned cpu = 0; cpu < n; ++cpu)
            identity &= map[cpu] == cpu;
        CHECK(identity);
    }
}

TEST(PerCPUArenaMap, SparseUsesAffinityRank)
{
    const unsigned sparse[] = {150, 154, 158, 162};
    for (unsigned pos = 0; pos < 4; ++pos)
        cpus[pos] = keys[pos] = sparse[pos];
    CHECK_EQ(build(4), 4u);
    for (unsigned pos = 0; pos < 4; ++pos)
        CHECK_EQ(unsigned(map[sparse[pos]]), pos);
}

TEST(PerCPUArenaMap, RestrictedToOneCPU)
{
    /// `taskset -c 1`: one allowed CPU whose id is not 0 needs exactly one arena, and every CPU id maps to it.
    cpus[0] = keys[0] = 1;
    CHECK_EQ(build(1), 1u);
    CHECK_EQ(unsigned(map[0]), 0u);
    CHECK_EQ(unsigned(map[1]), 0u);
    CHECK_EQ(unsigned(map[PER_CPU_ARENA_MAX_CPUS - 1]), 0u);
}

TEST(PerCPUArenaMap, CPUIdsOutsideMap)
{
    uint16_t small_map[4];
    unsigned num_groups = 0;
    const unsigned outside[] = {4, UINT_MAX};
    perCPUArenaMapBuild(small_map, 4, outside, outside, 2, &num_groups);
    /// Unrepresentable CPUs use one arena.
    CHECK_EQ(num_groups, 1u);
    for (unsigned cpu = 0; cpu < 4; ++cpu)
        CHECK_EQ(unsigned(small_map[cpu]), 0u);

    const unsigned mixed[] = {0, 3, 4, UINT_MAX};
    perCPUArenaMapBuild(small_map, 4, mixed, mixed, 4, &num_groups);
    /// Only representable CPUs form groups.
    CHECK_EQ(num_groups, 2u);
    CHECK_EQ(unsigned(small_map[0]), 0u);
    CHECK_EQ(unsigned(small_map[3]), 1u);
    for (unsigned cpu = 0; cpu < 4; ++cpu)
        CHECK(small_map[cpu] < num_groups);
}

TEST(PerCPUArenaMap, PhysicalCPUGroupsByCore)
{
    /// Full mask with N / N + 88 siblings gives 88 arenas.
    CHECK_EQ(buildRange(0, 176, keyHalfSplit), 88u);
    bool siblings_share = true;
    bool core_index = true;
    for (unsigned cpu = 0; cpu < 88; ++cpu)
    {
        siblings_share &= map[cpu] == map[cpu + 88];
        core_index &= map[cpu] == cpu;
    }
    CHECK(siblings_share);
    CHECK(core_index);

    /// CPUs 0-15 are 16 distinct cores (the case the old rank pairing got wrong).
    CHECK_EQ(buildRange(0, 16, keyHalfSplit), 16u);

    /// Adjacent siblings pair up.
    CHECK_EQ(buildRange(0, 8, keyAdjacent), 4u);
    CHECK_EQ(map[0], map[1]);
    CHECK_NE(map[1], map[2]);

    /// Four-way SMT puts four CPUs on each arena.
    CHECK_EQ(buildRange(0, 16, keySMT4), 4u);
    CHECK_EQ(map[4], map[7]);

    /// Without SMT every CPU gets its own arena (an odd CPU count is not a misconfiguration).
    CHECK_EQ(buildRange(0, 7, keyNoSMT), 7u);
}

TEST(PerCPUArenaMap, PhysicalCPUPartialAndUnknownCores)
{
    /// Allowed 5, 88, 93 with siblings N / N + 88: core 0 is partial.
    const unsigned partial_cpus[] = {5, 88, 93};
    const unsigned partial_keys[] = {5, 0, 5};
    for (unsigned pos = 0; pos < 3; ++pos)
    {
        cpus[pos] = partial_cpus[pos];
        keys[pos] = partial_keys[pos];
    }
    CHECK_EQ(build(3), 2u);
    CHECK_EQ(map[5], map[93]);
    CHECK_NE(map[5], map[88]);
    /// A disallowed sibling maps to the arena of its core.
    CHECK_EQ(map[0], map[88]);

    /// Unknown cores keep their own ids and are never merged.
    const unsigned unknown[] = {3, 91};
    for (unsigned pos = 0; pos < 2; ++pos)
        cpus[pos] = keys[pos] = unknown[pos];
    CHECK_EQ(build(2), 2u);

    /// A key the map cannot index falls back to the CPU's own id.
    cpus[0] = 1;
    keys[0] = PER_CPU_ARENA_MAX_CPUS;
    cpus[1] = 2;
    keys[1] = PER_CPU_ARENA_MAX_CPUS;
    CHECK_EQ(build(2), 2u);
}
