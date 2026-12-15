#include <gtest/gtest.h>

#include <base/sanitizer_options.h>

#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <IO/SharedThreadPools.h>
#include <Parsers/SecretArguments.h>
#include <Common/tests/gtest_global_context.h>

#include <filesystem>

class ContextEnvironment : public testing::Environment
{
public:
    void SetUp() override { getContext(); }
    void TearDown() override { getMutableContext().destroy(); }
};

int main(int argc, char ** argv)
{
    /// Join global-pool threads before the statics they may have accessed are destroyed.
    /// That way, accesses happen-before destruction.
    SCOPE_EXIT_SAFE({
        DB::StaticThreadPool::shutdownAll();
        GlobalThreadPool::shutdown();
    });

    /// `unit_tests_wyrd` links here; an explicit `--gtest_filter` still overrides this default.
    if (argc > 0 && std::filesystem::path(argv[0]).filename() == "unit_tests_wyrd")
        GTEST_FLAG_SET(filter, "Wyrd*:*.Adversary.*:*.Simulation.*");

    testing::InitGoogleTest(&argc, argv);

    /// No engine is registered, so the secrets of their arguments are shown.
    DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance());

    auto & options = getTestCommandLineOptions();
    options.argc = argc;
    options.argv = argv;

    testing::AddGlobalTestEnvironment(new ContextEnvironment);

    return RUN_ALL_TESTS();
}
