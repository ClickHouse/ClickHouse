/// `main` of `clickhouse-fuzzers`, the binary of all fuzzer targets in a build with `FUZZERS_SINGLE_BINARY`:
/// it runs the target named by the basename of argv[0], e.g. `ln -s clickhouse-fuzzers select_parser_fuzzer && ./select_parser_fuzzer`.

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string_view>
#include <system_error>

#include <FuzzerDefs.h>
#include <FuzzerExtFunctions.h>
#include <Fuzzers/LogicalErrorReporter.h>

#define FUZZER_TARGET(NAME) \
    extern "C" int NAME##_LLVMFuzzerTestOneInput(const uint8_t * data, size_t size); \
    extern "C" [[gnu::weak]] int NAME##_LLVMFuzzerInitialize(int * argc, char *** argv); \
    extern "C" [[gnu::weak]] size_t NAME##_LLVMFuzzerCustomMutator(uint8_t * data, size_t size, size_t max_size, unsigned int seed); \
    extern "C" [[gnu::weak]] size_t NAME##_LLVMFuzzerCustomCrossOver( \
        const uint8_t * data1, size_t size1, const uint8_t * data2, size_t size2, uint8_t * out, size_t max_out_size, unsigned int seed);
#include <fuzzer_targets.h>
#undef FUZZER_TARGET

extern "C" int LLVMFuzzerRunDriver(int * argc, char *** argv, int (*callback)(const uint8_t * data, size_t size));
extern "C" int LLVMFuzzerInitialize(int * argc, char *** argv);

namespace
{

struct Target
{
    std::string_view name;
    int (*test_one_input)(const uint8_t *, size_t);
    int (*initialize)(int *, char ***);
    size_t (*custom_mutator)(uint8_t *, size_t, size_t, unsigned int);
    size_t (*custom_cross_over)(const uint8_t *, size_t, const uint8_t *, size_t, uint8_t *, size_t, unsigned int);
};

const Target targets[] =
{
#define FUZZER_TARGET(NAME) \
    {#NAME, NAME##_LLVMFuzzerTestOneInput, NAME##_LLVMFuzzerInitialize, NAME##_LLVMFuzzerCustomMutator, NAME##_LLVMFuzzerCustomCrossOver},
#include <fuzzer_targets.h>
#undef FUZZER_TARGET
};

const Target * selected_target = nullptr;

const Target * findTargetByName(std::string_view name)
{
    for (const auto & target : targets)
        if (target.name == name)
            return &target;
    return nullptr;
}

/// Follows symlinks, so that an instance `<x>_fuzzer -> <target> -> clickhouse-fuzzers` runs `<target>`.
const Target * findTarget(const char * argv0)
{
    std::filesystem::path path(argv0);
    for (size_t hop = 0; hop <= 8; ++hop)
    {
        if (const auto * target = findTargetByName(path.filename().native()))
            return target;
        std::error_code error;
        std::filesystem::path link = std::filesystem::read_symlink(path, error); /// STYLE_CHECK_ALLOW_STD_FS_SYMLINK
        if (error)
            return nullptr;
        path = link.is_absolute() ? link : path.parent_path() / link;
    }
    return nullptr;
}

int testOneInput(const uint8_t * data, size_t size)
{
    DB::LogicalErrorReporter::setInput(data, size);
    return selected_target->test_one_input(data, size);
}

}

/// libFuzzer calls it before it reads its flags and creates its mutator, which take the custom mutator and crossover
/// from `fuzzer::EF`, filled from the weak hooks of the binary: set them to the selected target's.
extern "C" int LLVMFuzzerInitialize(int * argc, char *** argv)
{
    if (!fuzzer::EF || !selected_target)
    {
        fprintf(stderr, "LLVMFuzzerInitialize is called outside of LLVMFuzzerRunDriver\n");
        abort();
    }
    fuzzer::EF->LLVMFuzzerCustomMutator = selected_target->custom_mutator;
    fuzzer::EF->LLVMFuzzerCustomCrossOver = selected_target->custom_cross_over;
    int res = selected_target->initialize ? selected_target->initialize(argc, argv) : 0;
    DB::LogicalErrorReporter::install();
    return res;
}

int main(int argc, char ** argv)
{
    selected_target = argc > 0 ? findTarget(argv[0]) : nullptr;
    if (!selected_target)
    {
        fprintf(stderr, "Run clickhouse-fuzzers through a symlink named after the fuzzer target, "
                        "e.g. `ln -s clickhouse-fuzzers select_parser_fuzzer && ./select_parser_fuzzer`. Targets:\n");
        for (const auto & target : targets)
            fprintf(stderr, "  %.*s\n", static_cast<int>(target.name.size()), target.name.data());
        return 1;
    }
    return LLVMFuzzerRunDriver(&argc, &argv, testOneInput);
}
