#include <base/types.h>
#include <Formats/FormatSettings.h>

#include <IO/ReadBufferFromMemory.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>

#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/typeid_cast.h>

#include <Core/Field.h>
#include <Columns/IColumn.h>

#include <Interpreters/Context.h>

#include <AggregateFunctions/registerAggregateFunctions.h>

#include <Parsers/SecretArguments.h>

#include <algorithm>

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

using namespace DB;

static ContextMutablePtr context;

static bool nameGivesAnotherType(const IDataType & type)
{
    /// `Set` is also a MySQL alias of `UInt64`.
    if (type.getTypeId() == TypeIndex::Set)
        return true;

    /// The regexps of a `JSON` type are sorted only when it is created from a name.
    if (const auto * object = typeid_cast<const DataTypeObject *>(&type))
        return !std::ranges::is_sorted(object->getPathsToSkip()->getRegexps());

    return false;
}

/// Types are often looked up by name, so a decoded type must be the same as the one its name gives.
static void checkTypeMatchesItsName(const IDataType & type)
{
    const String name = type.getName();

    /// The name does not keep the exact type of the parameters of an aggregate function, and `equals` compares them.
    if (name.contains("AggregateFunction("))
        return;

    if (anyInTypeTree(type, nameGivesAnotherType))
        return;

    DataTypePtr type_from_name;
    try
    {
        type_from_name = DataTypeFactory::instance().get(name);
    }
    catch (...)
    {
        /// Ok: some types, such as `Function`, cannot be created from a name.
        return;
    }

    if (!type.equals(*type_from_name))
        abortOnFailedAssertion("The decoded type differs from the type created from its name " + name);
}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    if (context)
        return true;

    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    registerAggregateFunctions();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1_GiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

        /// Input: [0] = selector byte, [1..] = raw bytes interpreted as a BinaryTypeIndex-encoded
        /// data type, optionally followed by a binary value of that type.
        ///
        /// Selector bit 0 picks the type-complexity limit passed to `decodeDataType` and propagated
        /// into `FormatSettings::binary.max_binary_type_complexity`. `0` is the trusted, unlimited
        /// mode the storage layer uses for already-stored data; `1000` is the production default of
        /// `input_format_binary_max_type_complexity` that input formats apply to untrusted input.
        /// Without a non-zero limit the rejection branch in `decodeDataTypeImpl` is unreachable, so
        /// both shapes are fuzzed explicitly.
        ///
        /// Compile the code as follows:
        ///   mkdir build_asan_fuzz
        ///   cd build_asan_fuzz
        ///   CC=clang CXX=clang++ cmake -D SANITIZE=address -D ENABLE_FUZZING=1 -D WITH_COVERAGE=1 ..
        ///
        /// The fuzzer can be run as follows:
        ///   ../../../build_asan_fuzz/src/DataTypes/fuzzers/decode_data_type_fuzzer corpus \
        ///       -dict=../../../tests/fuzz/binary_types.dict -jobs=8

        if (size < 1)
            return 0;

        const bool limit_binary_type_complexity = (data[0] & 1) != 0;
        const size_t max_binary_type_complexity = limit_binary_type_complexity ? 1000 : 0;

        DB::ReadBufferFromMemory in(data + 1, size - 1);

        DataTypePtr type = decodeDataType(in, max_binary_type_complexity);

        checkTypeMatchesItsName(*type);

        /// Exercise the type's default serialization to increase coverage.
        auto serialization = type->getDefaultSerialization();
        auto column = type->createColumn();

        /// Try deserializing a single binary value from the remaining buffer to
        /// exercise the serialization path without requiring valid data.
        FormatSettings settings;
        settings.binary.max_binary_array_size = 100;
        settings.binary.max_binary_string_size = 100;
        settings.binary.max_binary_type_complexity = max_binary_type_complexity;

        if (!in.eof())
        {
            Field field;
            serialization->deserializeBinary(field, in, settings);
        }
    }
    catch (...)
    {
    }

    return 0;
}
