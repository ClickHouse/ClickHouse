#include "config.h"

#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/scope_guard.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/MemoryTracker.h>
#include <Common/TargetSpecific.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Compression/CompressionCodecMultiple.h>
#include <Compression/CompressionFactory.h>
#include <Compression/FFOR.h>
#include <Compression/MinLZ.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <IO/ReadBufferFromMemory.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/IParser.h>
#include <Parsers/TokenIterator.h>
#include <Common/PODArray.h>
#include <Common/Stopwatch.h>

#include <Compression/ICompressionCodec.h>
#include <Compression/LZ4_decompress_faster.h>
#include <Compression/getCompressionCodecForFile.h>
#include <Compression/CompressionCodecT64Transpose.h>
#include <IO/BufferWithOwnMemory.h>

#include <array>
#include <bit>
#include <bitset>
#include <cmath>
#include <initializer_list>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <numbers>
#include <random>
#include <typeinfo>
#include <vector>

#include <cstring>

#include <fmt/format.h>
#include <pcg_random.hpp>

/// For the expansion of gtest macros.
#include <gtest/gtest.h>

#if USE_SZ3
#    include <SZ3/api/sz.hpp>
#    include <SZ3/lossless/Lossless_zstd.hpp>
#    include <zstd.h>
#endif

using namespace DB;

namespace DB::ErrorCodes
{
extern const int CORRUPTED_DATA;
extern const int MEMORY_LIMIT_EXCEEDED;
extern const int TOO_LARGE_SIZE_COMPRESSED;
}

namespace
{

template <class T> inline constexpr bool is_pod_v = std::is_trivial_v<std::is_standard_layout<T>>;

template <typename T>
struct AsHexStringHelper
{
    const T & container;
};

template <typename T>
std::ostream & operator << (std::ostream & ostr, const AsHexStringHelper<T> & helper)
{
    ostr << std::hex;
    for (const auto & e : helper.container)
    {
        ostr << "\\x" << std::setw(2) << std::setfill('0') << (static_cast<unsigned int>(e) & 0xFF);
    }

    return ostr;
}

template <typename T>
AsHexStringHelper<T> AsHexString(const T & container)
{
    static_assert (sizeof(container[0]) == 1 && is_pod_v<std::decay_t<decltype(container[0])>>, "Only works on containers of byte-size PODs.");

    return AsHexStringHelper<T>{container};
}

template <typename T>
std::string bin(const T & value, size_t bits = sizeof(T)*8)
{
    static const uint8_t MAX_BITS = sizeof(T)*8;
    chassert(bits <= MAX_BITS);

    return std::bitset<sizeof(T) * 8>(static_cast<uint64_t>(value))
            .to_string().substr(MAX_BITS - bits, bits);
}

template <typename T>
const char* type_name()
{
#define MAKE_TYPE_NAME(TYPE) \
    if constexpr (std::is_same_v<TYPE, T>) return #TYPE

    MAKE_TYPE_NAME(UInt8);
    MAKE_TYPE_NAME(UInt16);
    MAKE_TYPE_NAME(UInt32);
    MAKE_TYPE_NAME(UInt64);
    MAKE_TYPE_NAME(Int8);
    MAKE_TYPE_NAME(Int16);
    MAKE_TYPE_NAME(Int32);
    MAKE_TYPE_NAME(Int64);
    MAKE_TYPE_NAME(Float32);
    MAKE_TYPE_NAME(Float64);

#undef MAKE_TYPE_NAME

    return typeid(T).name();
}

template <typename T>
DataTypePtr makeDataType()
{
#define MAKE_DATA_TYPE(TYPE) \
    if constexpr (std::is_same_v<T, TYPE>) return make_intrusive<DataType ## TYPE>()

    MAKE_DATA_TYPE(UInt8);
    MAKE_DATA_TYPE(UInt16);
    MAKE_DATA_TYPE(UInt32);
    MAKE_DATA_TYPE(UInt64);
    MAKE_DATA_TYPE(Int8);
    MAKE_DATA_TYPE(Int16);
    MAKE_DATA_TYPE(Int32);
    MAKE_DATA_TYPE(Int64);
    MAKE_DATA_TYPE(Float32);
    MAKE_DATA_TYPE(Float64);

#undef MAKE_DATA_TYPE

    chassert(false && "unknown datatype");
    return nullptr;
}

template <typename T, typename Container>
class BinaryDataAsSequenceOfValuesIterator
{
    const Container & container;
    const void * data;
    const void * data_end;

    T current_value;

public:
    using Self = BinaryDataAsSequenceOfValuesIterator<T, Container>;

    explicit BinaryDataAsSequenceOfValuesIterator(const Container & container_)
        : container(container_),
          data(container.data()),
          data_end(container.data() + container.size()),
          current_value(T{})
    {
        static_assert(sizeof(container[0]) == 1 && is_pod_v<std::decay_t<decltype(container[0])>>, "Only works on containers of byte-size PODs.");
        read();
    }

    const T & operator*() const
    {
        return current_value;
    }

    [[nodiscard]] size_t itemsLeft() const
    {
        return reinterpret_cast<const char *>(data_end) - reinterpret_cast<const char *>(data);
    }

    Self & operator++()
    {
        read();
        return *this;
    }

    explicit operator bool() const
    {
        return itemsLeft() > 0;
    }

private:
    void read()
    {
        if (!*this)
        {
            throw std::runtime_error("No more data to read");
        }

        current_value = unalignedLoadLittleEndian<T>(data);
        data = reinterpret_cast<const char *>(data) + sizeof(T);
    }
};

template <typename T, typename Container>
BinaryDataAsSequenceOfValuesIterator<T, Container> AsSequenceOf(const Container & container)
{
    return BinaryDataAsSequenceOfValuesIterator<T, Container>(container);
}

template <typename T, typename ContainerLeft, typename ContainerRight>
::testing::AssertionResult EqualByteContainersAs(const ContainerLeft & left, const ContainerRight & right)
{
    static_assert(sizeof(typename ContainerLeft::value_type) == 1, "Expected byte-container");
    static_assert(sizeof(typename ContainerRight::value_type) == 1, "Expected byte-container");

    ::testing::AssertionResult result = ::testing::AssertionSuccess();

    const auto l_size = left.size() / sizeof(T);
    const auto r_size = right.size() / sizeof(T);
    const auto size = std::min(l_size, r_size);

    if (l_size != r_size)
    {
        result = ::testing::AssertionFailure() << "size mismatch, expected: " << l_size << " got:" << r_size;
    }
    if (l_size == 0 || r_size == 0)
    {
        return result;
    }

    auto l = AsSequenceOf<T>(left);
    auto r = AsSequenceOf<T>(right);

    static constexpr auto MAX_MISMATCHING_ITEMS = 5;
    int mismatching_items = 0;
    size_t i = 0;

    while (l && r)
    {
        const auto left_value = *l;
        const auto right_value = *r;
        ++l;
        ++r;
        ++i;

        if (left_value != right_value)
        {
            if (result)
            {
                result = ::testing::AssertionFailure();
            }

            ++mismatching_items;
            if (mismatching_items <= MAX_MISMATCHING_ITEMS)
            {
                result << "\nmismatching " << sizeof(T) << "-byte item #" << i
                   << "\nexpected: " << bin(left_value) << " (0x" << std::hex << size_t(left_value) << ")"
                   << "\ngot     : " << bin(right_value) << " (0x" << std::hex << size_t(right_value) << ")";
                if (mismatching_items == MAX_MISMATCHING_ITEMS)
                {
                    result << "\n..." << std::endl;
                }
            }
        }
    }
    if (mismatching_items > 0)
    {
        result << "total mismatching items:" << mismatching_items << " of " << size;
    }

    return result;
}

template <typename ContainerLeft, typename ContainerRight>
::testing::AssertionResult EqualByteContainers(uint8_t element_size, const ContainerLeft & left, const ContainerRight & right)
{
    switch (element_size)
    {
        case 1:
            return EqualByteContainersAs<UInt8>(left, right);
            break;
        case 2:
            return EqualByteContainersAs<UInt16>(left, right);
            break;
        case 4:
            return EqualByteContainersAs<UInt32>(left, right);
            break;
        case 8:
            return EqualByteContainersAs<UInt64>(left, right);
            break;
        default:
            chassert(false && "Invalid element_size");
            return ::testing::AssertionFailure() << "Invalid element_size: " << element_size;
    }
}

struct Codec
{
    std::string codec_statement;
    std::optional<double> expected_compression_ratio;

    explicit Codec(std::string codec_statement_, std::optional<double> expected_compression_ratio_ = std::nullopt)
        : codec_statement(std::move(codec_statement_)),
          expected_compression_ratio(expected_compression_ratio_)
    {}
};


struct CodecTestSequence
{
    std::string name;
    std::vector<char> serialized_data;
    DataTypePtr data_type;

    CodecTestSequence(std::string name_, std::vector<char> serialized_data_, DataTypePtr data_type_)
        : name(std::move(name_)),
          serialized_data(std::move(serialized_data_)),
          data_type(data_type_)
    {}

    CodecTestSequence & append(const CodecTestSequence & other)
    {
        chassert(data_type->equals(*other.data_type));

        serialized_data.insert(serialized_data.end(), other.serialized_data.begin(), other.serialized_data.end());
        if (!name.empty())
            name += " + ";
        name += other.name;

        return *this;
    }
};

CodecTestSequence operator+(CodecTestSequence && left, const CodecTestSequence & right)
{
    return left.append(right);
}

std::vector<CodecTestSequence> operator+(const std::vector<CodecTestSequence> & left, const std::vector<CodecTestSequence> & right)
{
    std::vector<CodecTestSequence> result(left);
    std::move(std::begin(right), std::end(right), std::back_inserter(result));

    return result;
}

template <typename T>
CodecTestSequence operator*(CodecTestSequence && left, T times)
{
    std::vector<char> data(std::move(left.serialized_data));
    const size_t initial_size = data.size();
    const size_t final_size = initial_size * times;

    data.reserve(final_size);

    for (T i = 0; i < times; ++i)
    {
        data.insert(data.end(), data.begin(), data.begin() + initial_size);
    }

    return CodecTestSequence{
        left.name + " x " + std::to_string(times),
        std::move(data),
        std::move(left.data_type)
    };
}

std::ostream & operator<<(std::ostream & ostr, const Codec & codec)
{
    ostr << "Codec{"
         << "name: " << codec.codec_statement;
    if (codec.expected_compression_ratio)
        return ostr << ", expected_compression_ratio: " << *codec.expected_compression_ratio << "}";
    else
        return ostr << "}";
}

std::ostream & operator<<(std::ostream & ostr, const CodecTestSequence & seq)
{
    return ostr << "CodecTestSequence{"
                << "name: " << seq.name
                << ", type name: " << seq.data_type->getName()
                << ", data size: " << seq.serialized_data.size() << " bytes"
                << "}";
}

template <typename T, typename... Args>
CodecTestSequence makeSeq(Args && ... args)
{
    std::initializer_list<T> vals{static_cast<T>(args)...};
    std::vector<char> data(sizeof(T) * std::size(vals));

    char * write_pos = data.data();
    for (const auto & v : vals)
    {
        unalignedStoreLittleEndian<T>(write_pos, v);
        write_pos += sizeof(v);
    }

    return CodecTestSequence{
            (fmt::format("{} values of {}", std::size(vals), type_name<T>())),
            std::move(data),
            makeDataType<T>()
    };
}

template <typename T, typename Generator, typename B = int, typename E = int>
CodecTestSequence generateSeq(Generator gen, const char* gen_name, B Begin = 0, E End = 10000)
{
    const auto direction = std::signbit(End - Begin) ? -1 : 1;
    std::vector<char> data(sizeof(T) * (End - Begin));
    char * write_pos = data.data();

    for (auto i = Begin; i < End; i += direction)
    {
        /// Pass index as T so generators using decltype(i) produce values of the target type.
        const T v = static_cast<T>(gen(static_cast<T>(i)));

        unalignedStoreLittleEndian<T>(write_pos, v);
        write_pos += sizeof(v);
    }

    return CodecTestSequence{
            (fmt::format("{} values of {} from {}", (End - Begin), type_name<T>(), gen_name)),
            std::move(data),
            makeDataType<T>()
    };
}

struct NoOpTimer
{
    void start() {}
    void report(const char*) {}
};

struct StopwatchTimer
{
    explicit StopwatchTimer(clockid_t clock_type, size_t estimated_marks = 32)
        : stopwatch(clock_type)
    {
        results.reserve(estimated_marks);
    }

    void start()
    {
        stopwatch.restart();
    }

    void report(const char * mark)
    {
        results.emplace_back(mark, stopwatch.elapsed());
    }

    void stop()
    {
        stopwatch.stop();
    }

    [[nodiscard]] const std::vector<std::tuple<const char*, UInt64>> & getResults() const
    {
        return results;
    }

private:
    Stopwatch stopwatch;
    std::vector<std::tuple<const char*, UInt64>> results;
};

CompressionCodecPtr makeCodec(const std::string & codec_string, const DataTypePtr & data_type)
{
    const std::string codec_statement = "(" + codec_string + ")";
    Tokens tokens(codec_statement.data(), codec_statement.data() + codec_statement.size());
    IParser::Pos token_iterator(tokens, 0, 0);

    Expected expected;
    ASTPtr codec_ast;
    ParserCodec parser;

    parser.parse(token_iterator, codec_ast, expected);

    return CompressionCodecFactory::instance().get(codec_ast, data_type);
}

template <typename Timer>
void testTranscoding(Timer & timer, ICompressionCodec & codec, const CodecTestSequence & test_sequence,
                     std::optional<double> expected_compression_ratio = {})
{
    const auto & source_data = test_sequence.serialized_data;

    const UInt32 encoded_max_size = codec.getCompressedReserveSize(
        static_cast<UInt32>(source_data.size()));
    PODArray<char> encoded(encoded_max_size);

    timer.start();

    chassert(source_data.data() != nullptr); // Codec assumes that source buffer is not null.
    const UInt32 encoded_size = codec.compress(
        source_data.data(), static_cast<UInt32>(source_data.size()), encoded.data());
    timer.report("encoding");

    encoded.resize(encoded_size);

    PODArray<char> decoded(source_data.size());

    timer.start();
    const UInt32 decoded_size = codec.decompress(
        encoded.data(), static_cast<UInt32>(encoded.size()), decoded.data());
    timer.report("decoding");

    decoded.resize(decoded_size);

    ASSERT_TRUE(EqualByteContainers(static_cast<uint8_t>(test_sequence.data_type->getSizeOfValueInMemory()), source_data, decoded));

    const auto header_size = ICompressionCodec::getHeaderSize();
    const auto compression_ratio = (encoded_size - header_size) / static_cast<double>(source_data.size());

    if (expected_compression_ratio)
    {
        ASSERT_LE(compression_ratio, *expected_compression_ratio)
                << "\n\tdecoded size: " << source_data.size()
                << "\n\tencoded size: " << encoded_size
                << "(no header: " << encoded_size - header_size << ")";
    }
}

class CodecTest : public ::testing::TestWithParam<std::tuple<Codec, CodecTestSequence>>
{
public:
    enum MakeCodecParam
    {
        CODEC_WITH_DATA_TYPE,
        CODEC_WITHOUT_DATA_TYPE,
    };

    static CompressionCodecPtr makeCodec(MakeCodecParam with_data_type)
    {
        const auto & codec_string = std::get<0>(GetParam()).codec_statement;
        const auto & data_type = with_data_type == CODEC_WITH_DATA_TYPE ? std::get<1>(GetParam()).data_type : nullptr;

        return ::makeCodec(codec_string, data_type);
    }

    static void testTranscoding(ICompressionCodec & codec)
    {
        NoOpTimer timer;
        ::testTranscoding(timer, codec, std::get<1>(GetParam()), std::get<0>(GetParam()).expected_compression_ratio);
    }
};

TEST_P(CodecTest, TranscodingWithDataType)
{
    /// Gorilla, ALP and Wallaby can only be applied to floating point columns
    const auto & codec_statement = std::get<0>(GetParam()).codec_statement;
    const bool codec_is_float_point
        = codec_statement.contains("Gorilla") || codec_statement.contains("ALP") || codec_statement.contains("Wallaby");
    const WhichDataType which(std::get<1>(GetParam()).data_type.get());
    const bool data_is_float = which.isFloat();
    if (codec_is_float_point && !data_is_float)
        GTEST_SKIP() << "Skipping Float-point-compressed non-float column";

    const auto codec = makeCodec(CODEC_WITH_DATA_TYPE);
    testTranscoding(*codec);
}


// Param is tuple-of-tuple to simplify instantiating with values, since typically group of cases test only one codec.
class CodecTestCompatibility : public ::testing::TestWithParam<std::tuple<Codec, std::tuple<CodecTestSequence, std::string>>>
{};

// Check that input sequence when encoded matches the encoded string binary.
TEST_P(CodecTestCompatibility, Encoding)
{
    const auto & codec_spec = std::get<0>(GetParam());
    const auto & [data_sequence, expected] = std::get<1>(GetParam());
    const auto codec = makeCodec(codec_spec.codec_statement, data_sequence.data_type);

    const auto & source_data = data_sequence.serialized_data;

    // Just encode the data with codec
    const UInt32 encoded_max_size = codec->getCompressedReserveSize(
        static_cast<UInt32>(source_data.size()));
    PODArray<char> encoded(encoded_max_size);

    const UInt32 encoded_size = codec->compress(
        source_data.data(), static_cast<UInt32>(source_data.size()), encoded.data());
    encoded.resize(encoded_size);
    SCOPED_TRACE(::testing::Message("encoded:  ") << AsHexString(encoded));

    ASSERT_TRUE(EqualByteContainersAs<UInt8>(expected, encoded));
}

// Check that binary string is exactly decoded into input sequence.
TEST_P(CodecTestCompatibility, Decoding)
{
    const auto & codec_spec = std::get<0>(GetParam());
    const auto & [expected, encoded_data] = std::get<1>(GetParam());
    const auto codec = makeCodec(codec_spec.codec_statement, expected.data_type);

    PODArray<char> decoded(expected.serialized_data.size());
    const UInt32 decoded_size = codec->decompress(
        encoded_data.c_str(), static_cast<UInt32>(encoded_data.size()), decoded.data());
    decoded.resize(decoded_size);

    ASSERT_TRUE(EqualByteContainers(static_cast<UInt8>(expected.data_type->getSizeOfValueInMemory()), expected.serialized_data, decoded));
}

class CodecTestPerformance : public ::testing::TestWithParam<std::tuple<Codec, CodecTestSequence>>
{};

TEST_P(CodecTestPerformance, TranscodingWithDataType)
{
    const auto & [codec_spec, test_seq] = GetParam();
    const auto codec = ::makeCodec(codec_spec.codec_statement, test_seq.data_type);

    const auto runs = 10;
    std::map<std::string, std::vector<UInt64>> results;

    for (size_t i = 0; i < runs; ++i)
    {
        StopwatchTimer timer{CLOCK_THREAD_CPUTIME_ID};
        ::testTranscoding(timer, *codec, test_seq);
        timer.stop();

        for (const auto & [label, value] : timer.getResults())
        {
            results[label].push_back(value);
        }
    }

    auto compute_mean_and_stddev = [](const auto & values)
    {
        double mean{};

        if (values.size() < 2)
            return std::make_tuple(mean, double{});

        using ValueType = typename std::decay_t<decltype(values)>::value_type;
        std::vector<ValueType> tmp_v(std::begin(values), std::end(values));
        std::sort(tmp_v.begin(), tmp_v.end());

        // remove min and max
        tmp_v.erase(tmp_v.begin());
        tmp_v.erase(tmp_v.end() - 1);

        for (const auto & v : tmp_v)
        {
            mean += static_cast<double>(v);
        }

        mean = mean / static_cast<double>(tmp_v.size());
        double std_dev = 0.0;
        for (const auto & v : tmp_v)
        {
            const auto d = (static_cast<double>(v) - mean);
            std_dev += (d * d);
        }
        std_dev = std::sqrt(std_dev / static_cast<double>(tmp_v.size()));

        return std::make_tuple(mean, std_dev);
    };

    std::cerr << codec_spec.codec_statement
              << " " << test_seq.data_type->getName()
              << " (" << test_seq.serialized_data.size() << " bytes, "
              << std::hex << CityHash_v1_0_2::CityHash64(test_seq.serialized_data.data(), test_seq.serialized_data.size()) << std::dec
              << ", average of " << runs << " runs, μs)";

    for (const auto & k : {"encoding", "decoding"})
    {
        const auto & values = results[k];
        const auto & [mean, std_dev] = compute_mean_and_stddev(values);
        // Ensure that Coefficient of variation is reasonably low, otherwise these numbers are meaningless
        EXPECT_GT(0.05, std_dev / mean);
        std::cerr << "\t" << std::fixed << std::setprecision(1) << mean / 1000.0;
    }

    std::cerr << std::endl;
}
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST(CodecTestPerformance);

///////////////////////////////////////////////////////////////////////////////////////////////////
// Here we use generators to produce test payload for codecs.
// Generator is a callable that can produce infinite number of values,
// output value MUST be of the same type as input value.
///////////////////////////////////////////////////////////////////////////////////////////////////

auto SameValueGenerator = [](auto value)
{
    return [=](auto i)
    {
        return static_cast<decltype(i)>(value);
    };
};

/// A negative stride is the documented way of asking for `0xFF, 0xFE, 0xFD, ...` from an unsigned
/// type, so the product is expected to wrap. The attribute cannot be put on the lambda below - it
/// does not reach a lambda body - hence a named helper.
template <typename ValueType, typename StrideType>
NO_SANITIZE_UNSIGNED_OVERFLOW ValueType wrappedStride(StrideType stride, ValueType i)
{
    return static_cast<ValueType>(static_cast<ValueType>(stride) * i);
}

auto SequentialGenerator = [](auto stride = 1)
{
    return [=](auto i)
    {
        using ValueType = decltype(i);
        return wrappedStride<ValueType>(stride, i);
    };
};

template <typename T>
using uniform_distribution =
typename std::conditional_t<std::is_floating_point_v<T>, std::uniform_real_distribution<T>,
        typename std::conditional_t<is_integer<T>, std::uniform_int_distribution<T>, void>>;


template <typename T = Int32>
struct MonotonicGenerator // NOLINT
{
    explicit MonotonicGenerator(T stride_ = 1, T max_step = 10) // NOLINT
        : prev_value(0),
          stride(stride_),
          random_engine(0), /// NOLINT
          distribution(0, max_step)
    {}

    template <typename U>
    U operator()(U)
    {
        prev_value = prev_value + stride * distribution(random_engine);
        return static_cast<U>(prev_value);
    }

private:
    T prev_value;
    const T stride;
    std::default_random_engine random_engine;
    uniform_distribution<T> distribution;
};

template <typename T>
struct RandomGenerator
{
    explicit RandomGenerator(T seed = 0, T value_min = std::numeric_limits<T>::min(), T value_max = std::numeric_limits<T>::max())
        : random_engine(static_cast<uint_fast32_t>(seed)),
          distribution(value_min, value_max)
    {
    }

    template <typename U>
    U operator()(U)
    {
        return static_cast<U>(distribution(random_engine));
    }

private:
    std::default_random_engine random_engine;
    uniform_distribution<T> distribution;
};

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunused-function"
MonotonicGenerator() -> MonotonicGenerator<Int32>;
#pragma clang diagnostic pop

auto RandomishGenerator = [](auto i)
{
    using T = decltype(i);
    double sin_value = sin(static_cast<double>(i * i)) * static_cast<double>(i);
    if (sin_value < static_cast<double>(std::numeric_limits<T>::lowest()) || sin_value > static_cast<double>(std::numeric_limits<T>::max()))
        return T{};
    return T(sin_value);
};

auto MinMaxGenerator = []()
{
    return [step = 0](auto i) mutable
    {
        const int old_step = step;
        ++step;
        if (old_step % 2 == 0)
        {
            return std::numeric_limits<decltype(i)>::min();
        }
        else
        {
            return std::numeric_limits<decltype(i)>::max();
        }
    };
};

// Fill dest value with 0x00 or 0xFF
auto FFand0Generator = []()
{
    return [step = 0](auto i) mutable
    {
        decltype(i) result;

        if (step % 2 == 0)
            memset(&result, 0, sizeof(result));
        else
            memset(&result, 0xFF, sizeof(result));

        ++step;
        return result;
    };
};


// Makes many sequences with generator, first sequence length is 0, second is 1..., third is 2 up to `sequences_count`.
template <typename T, typename Generator>
std::vector<CodecTestSequence> generatePyramidOfSequences(const size_t sequences_count, Generator && generator, const char* generator_name)
{
    std::vector<CodecTestSequence> sequences;
    sequences.reserve(sequences_count);

    // Don't test against sequence of size 0, since it causes a nullptr source buffer as codec input and produces an error.
    // sequences.push_back(makeSeq<T>()); // sequence of size 0
    for (size_t i = 1; i < sequences_count; ++i)
    {
        std::string name = generator_name + std::string(" from 0 to ") + std::to_string(i);
        sequences.push_back(generateSeq<T>(generator, name.c_str(), 0, i));
    }

    return sequences;
}

// helper macro to produce human-friendly sequence name from generator
#define G(generator) generator, #generator

const auto DefaultCodecsToTest = ::testing::Values(
    Codec("DoubleDelta"),
    Codec("DoubleDelta, LZ4"),
    Codec("DoubleDelta, ZSTD"),
    Codec("Gorilla"),
    Codec("Gorilla, LZ4"),
    Codec("Gorilla, ZSTD"),
    Codec("ALP(AUTO)"),
    Codec("ALP(AUTO), LZ4"),
    Codec("ALP(AUTO), ZSTD"),
    Codec("ALP(STD)"),
    Codec("ALP(STD), LZ4"),
    Codec("ALP(STD), ZSTD"),
    Codec("ALP(RD)"),
    Codec("ALP(RD), LZ4"),
    Codec("ALP(RD), ZSTD"),
    Codec("Wallaby"),
    Codec("Wallaby, LZ4"),
    Codec("Wallaby, ZSTD")
);

///////////////////////////////////////////////////////////////////////////////////////////////////
// test cases
///////////////////////////////////////////////////////////////////////////////////////////////////

INSTANTIATE_TEST_SUITE_P(Simple,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            makeSeq<Float64>(1, 2, 3, 5, 7, 11, 13, 17, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67, 71, 73, 79, 83, 89, 97)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SmallSequences,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::ValuesIn(
                  generatePyramidOfSequences<Int8 >(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<Int16 >(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<Int32 >(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<Int64 >(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<UInt8 >(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<UInt16>(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<UInt32>(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<UInt64>(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<Float32>(42, G(SequentialGenerator(1)))
                + generatePyramidOfSequences<Float64>(42, G(SequentialGenerator(1)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(Mixed,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(MinMaxGenerator()), 1, 5) + generateSeq<Int8>(G(SequentialGenerator(1)), -128, 128),
            generateSeq<Int16>(G(MinMaxGenerator()), 1, 5) + generateSeq<Int16>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<Int32>(G(MinMaxGenerator()), 1, 5) + generateSeq<Int32>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<Int64>(G(MinMaxGenerator()), 1, 5) + generateSeq<Int64>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<UInt8>(G(MinMaxGenerator()), 1, 5) + generateSeq<UInt8>(G(SequentialGenerator(1)), 0, 256),
            generateSeq<UInt16>(G(MinMaxGenerator()), 1, 5) + generateSeq<UInt16>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<UInt32>(G(MinMaxGenerator()), 1, 5) + generateSeq<UInt32>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<UInt64>(G(MinMaxGenerator()), 1, 5) + generateSeq<UInt64>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<Float32>(G(MinMaxGenerator()), 1, 5) + generateSeq<Float32>(G(SequentialGenerator(1)), 1, 1001),
            generateSeq<Float64>(G(MinMaxGenerator()), 1, 5) + generateSeq<Float64>(G(SequentialGenerator(1)), 1, 1001)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SameValueInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(SameValueGenerator(1000))),
            generateSeq<Int16 >(G(SameValueGenerator(1000))),
            generateSeq<Int32 >(G(SameValueGenerator(1000))),
            generateSeq<Int64 >(G(SameValueGenerator(1000))),
            generateSeq<UInt8 >(G(SameValueGenerator(1000))),
            generateSeq<UInt16>(G(SameValueGenerator(1000))),
            generateSeq<UInt32>(G(SameValueGenerator(1000))),
            generateSeq<UInt64>(G(SameValueGenerator(1000)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SameNegativeValueInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(SameValueGenerator(-1000))),
            generateSeq<Int16 >(G(SameValueGenerator(-1000))),
            generateSeq<Int32 >(G(SameValueGenerator(-1000))),
            generateSeq<Int64 >(G(SameValueGenerator(-1000))),
            generateSeq<UInt8 >(G(SameValueGenerator(-1000))),
            generateSeq<UInt16>(G(SameValueGenerator(-1000))),
            generateSeq<UInt32>(G(SameValueGenerator(-1000))),
            generateSeq<UInt64>(G(SameValueGenerator(-1000)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SameValueFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("Gorilla, LZ4"),
            Codec("Gorilla, ZSTD"),
            Codec("ALP(AUTO)"),
            Codec("ALP(AUTO), LZ4"),
            Codec("ALP(AUTO), ZSTD"),
            Codec("ALP(STD)"),
            Codec("ALP(STD), LZ4"),
            Codec("ALP(STD), ZSTD"),
            Codec("ALP(RD)"),
            Codec("ALP(RD), LZ4"),
            Codec("ALP(RD), ZSTD"),
            Codec("Wallaby"),
            Codec("Wallaby, LZ4"),
            Codec("Wallaby, ZSTD")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(SameValueGenerator(std::numbers::e_v<Float32>))),
            generateSeq<Float64>(G(SameValueGenerator(std::numbers::e_v<Float64>)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SameNegativeValueFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("Gorilla, LZ4"),
            Codec("Gorilla, ZSTD"),
            Codec("ALP(AUTO)"),
            Codec("ALP(AUTO), LZ4"),
            Codec("ALP(AUTO), ZSTD"),
            Codec("ALP(STD)"),
            Codec("ALP(STD), LZ4"),
            Codec("ALP(STD), ZSTD"),
            Codec("ALP(RD)"),
            Codec("ALP(RD), LZ4"),
            Codec("ALP(RD), ZSTD"),
            Codec("Wallaby"),
            Codec("Wallaby, LZ4"),
            Codec("Wallaby, ZSTD")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(SameValueGenerator(-std::numbers::e_v<Float32>))),
            generateSeq<Float64>(G(SameValueGenerator(-std::numbers::e_v<Float64>)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SequentialInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(SequentialGenerator(1)), 1, 128),
            generateSeq<Int16 >(G(SequentialGenerator(1))),
            generateSeq<Int32 >(G(SequentialGenerator(1))),
            generateSeq<Int64 >(G(SequentialGenerator(1))),
            generateSeq<UInt8 >(G(SequentialGenerator(1)), 1, 128),
            generateSeq<UInt16>(G(SequentialGenerator(1))),
            generateSeq<UInt32>(G(SequentialGenerator(1))),
            generateSeq<UInt64>(G(SequentialGenerator(1)))
        )
    )
);

// -1, -2, -3, ... etc for signed
// 0xFF, 0xFE, 0xFD, ... for unsigned
INSTANTIATE_TEST_SUITE_P(SequentialReverseInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(SequentialGenerator(-1)), 1, 128),
            generateSeq<Int16 >(G(SequentialGenerator(-1))),
            generateSeq<Int32 >(G(SequentialGenerator(-1))),
            generateSeq<Int64 >(G(SequentialGenerator(-1))),
            generateSeq<UInt8 >(G(SequentialGenerator(-1)), 0, 256),
            generateSeq<UInt16>(G(SequentialGenerator(-1))),
            generateSeq<UInt32>(G(SequentialGenerator(-1))),
            generateSeq<UInt64>(G(SequentialGenerator(-1)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SequentialFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("Gorilla, LZ4"),
            Codec("Gorilla, ZSTD"),
            Codec("ALP(AUTO)"),
            Codec("ALP(AUTO), LZ4"),
            Codec("ALP(AUTO), ZSTD"),
            Codec("ALP(STD)"),
            Codec("ALP(STD), LZ4"),
            Codec("ALP(STD), ZSTD"),
            Codec("ALP(RD)"),
            Codec("ALP(RD), LZ4"),
            Codec("ALP(RD), ZSTD"),
            Codec("Wallaby"),
            Codec("Wallaby, LZ4"),
            Codec("Wallaby, ZSTD")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(SequentialGenerator(std::numbers::e_v<Float32>))),
            generateSeq<Float64>(G(SequentialGenerator(std::numbers::e_v<Float64>)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(SequentialReverseFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("Gorilla, LZ4"),
            Codec("Gorilla, ZSTD"),
            Codec("ALP(AUTO)"),
            Codec("ALP(AUTO), LZ4"),
            Codec("ALP(AUTO), ZSTD"),
            Codec("ALP(STD)"),
            Codec("ALP(STD), LZ4"),
            Codec("ALP(STD), ZSTD"),
            Codec("ALP(RD)"),
            Codec("ALP(RD), LZ4"),
            Codec("ALP(RD), ZSTD"),
            Codec("Wallaby"),
            Codec("Wallaby, LZ4"),
            Codec("Wallaby, ZSTD")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(SequentialGenerator(-std::numbers::e_v<Float32>))),
            generateSeq<Float64>(G(SequentialGenerator(-std::numbers::e_v<Float64>)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(MonotonicInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(MonotonicGenerator(1, 5))),
            generateSeq<Int16>(G(MonotonicGenerator(1, 5))),
            generateSeq<Int32>(G(MonotonicGenerator(1, 5))),
            generateSeq<Int64>(G(MonotonicGenerator(1, 5))),
            generateSeq<UInt8 >(G(MonotonicGenerator(1, 5))),
            generateSeq<UInt16>(G(MonotonicGenerator(1, 5))),
            generateSeq<UInt32>(G(MonotonicGenerator(1, 5))),
            generateSeq<UInt64>(G(MonotonicGenerator(1, 5)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(MonotonicReverseInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int8>(G(MonotonicGenerator(-1, 5))),
            generateSeq<Int16>(G(MonotonicGenerator(-1, 5))),
            generateSeq<Int32>(G(MonotonicGenerator(-1, 5))),
            generateSeq<Int64>(G(MonotonicGenerator(-1, 5))),
            generateSeq<UInt8>(G(MonotonicGenerator(-1, 5))),
            generateSeq<UInt16>(G(MonotonicGenerator(-1, 5))),
            generateSeq<UInt32>(G(MonotonicGenerator(-1, 5))),
            generateSeq<UInt64>(G(MonotonicGenerator(-1, 5)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(MonotonicFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("ALP(AUTO)"),
            Codec("ALP(STD)"),
            Codec("ALP(RD)")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(MonotonicGenerator<Float32>(std::numbers::e_v<Float32>, 5))),
            generateSeq<Float64>(G(MonotonicGenerator<Float64>(std::numbers::e_v<Float64>, 5)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(MonotonicReverseFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla"),
            Codec("ALP(AUTO)"),
            Codec("ALP(STD)"),
            Codec("ALP(RD)")
        ),
        ::testing::Values(
            generateSeq<Float32>(G(MonotonicGenerator<Float32>(-std::numbers::e_v<Float32>, 5))),
            generateSeq<Float64>(G(MonotonicGenerator<Float64>(-std::numbers::e_v<Float64>, 5)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(RandomInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<UInt8 >(G(RandomGenerator<uint8_t>(0))),
            generateSeq<UInt16>(G(RandomGenerator<UInt16>(0))),
            generateSeq<UInt32>(G(RandomGenerator<UInt32>(0, 0, 1000'000'000))),
            generateSeq<UInt64>(G(RandomGenerator<UInt64>(0, 0, 1000'000'000)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(RandomishInt,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Int32>(G(RandomishGenerator)),
            generateSeq<Int64>(G(RandomishGenerator)),
            generateSeq<UInt32>(G(RandomishGenerator)),
            generateSeq<UInt64>(G(RandomishGenerator)),
            generateSeq<Float32>(G(RandomishGenerator)),
            generateSeq<Float64>(G(RandomishGenerator))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(RandomishFloat,
    CodecTest,
    ::testing::Combine(
        DefaultCodecsToTest,
        ::testing::Values(
            generateSeq<Float32>(G(RandomishGenerator)),
            generateSeq<Float64>(G(RandomishGenerator))
        )
    )
);

// Double delta overflow case, deltas are out of bounds for target type
INSTANTIATE_TEST_SUITE_P(OverflowInt,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("DoubleDelta", 1.2),
            Codec("DoubleDelta, LZ4", 1.0)
        ),
        ::testing::Values(
            generateSeq<UInt32>(G(MinMaxGenerator())),
            generateSeq<Int32>(G(MinMaxGenerator())),
            generateSeq<UInt64>(G(MinMaxGenerator())),
            generateSeq<Int64>(G(MinMaxGenerator()))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(OverflowFloat,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("Gorilla", 1.1),
            Codec("Gorilla, LZ4", 1.0),
            Codec("Gorilla, ZSTD", 1.0),
            Codec("ALP(AUTO)", 1.1),
            Codec("ALP(AUTO), LZ4", 1.0),
            Codec("ALP(AUTO), ZSTD", 1.0),
            Codec("ALP(STD)", 1.1),
            Codec("ALP(STD), LZ4", 1.0),
            Codec("ALP(STD), ZSTD", 1.0),
            Codec("ALP(RD)", 1.1),
            Codec("ALP(RD), LZ4", 1.0),
            Codec("ALP(RD), ZSTD", 1.0)
        ),
        ::testing::Values(
            generateSeq<Float32>(G(MinMaxGenerator())),
            generateSeq<Float64>(G(MinMaxGenerator())),
            generateSeq<Float32>(G(FFand0Generator())),
            generateSeq<Float64>(G(FFand0Generator()))
        )
    )
);

/// Size of data after ZSTD is not a multiple of 8,
/// and may break DoubleDelta.
INSTANTIATE_TEST_SUITE_P(DoubleDeltaUnalignedTranscode,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ZSTD, DoubleDelta")
        ),
        ::testing::Values(
            makeSeq<Float64>(0, 1),
            makeSeq<Float64>(1, 0)
        )
    )
);


/// The corner points fed to the generator below are negative, so over an unsigned `ValueType` every
/// addition of this recurrence wraps around - which is the sequence the test is built to exercise.
/// All three additions live in one annotated function, both because `no_sanitize` does not reach a
/// lambda body and because a helper per addition would still leave the accumulators unsigned.
template <typename DeltaType>
NO_SANITIZE_UNSIGNED_OVERFLOW auto wrappedDoubleDeltaStep(DeltaType dd, Int64 & prev, Int64 & prev_delta)
{
    const auto curr = dd + prev + prev_delta;
    prev = curr;
    prev_delta = dd + prev_delta;
    return curr;
}

template <typename ValueType>
auto DDCompatibilityTestSequence()
{
    // Generates sequences with double delta in given range.
    auto dd_generator = [prev_delta = static_cast<Int64>(0), prev = static_cast<Int64>(0)](auto dd) mutable
    {
        return wrappedDoubleDeltaStep(dd, prev, prev_delta);
    };

    auto ret = generateSeq<ValueType>(G(SameValueGenerator(42)), 0, 3);

    // These values are from DoubleDelta paper (and implementation) and represent points at which DD encoded length is changed.
    // DD value less that this point is encoded in shorter binary form (bigger - longer binary).
    const Int64 dd_corner_points[] = {-63, 64, -255, 256, -2047, 2048, std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max()};
    for (const auto & p : dd_corner_points)
    {
        if (std::abs(p) > std::numeric_limits<ValueType>::max())
        {
            break;
        }

        // - 4 is to allow DD value to settle before transitioning through important point,
        // since DD depends on 2 previous values of data, + 2 is arbitrary.
        ret.append(generateSeq<ValueType>(G(dd_generator), p - 4, p + 2));
    }

    return ret;
}

#define BIN_STR(x) std::string{x, sizeof(x) - 1}

INSTANTIATE_TEST_SUITE_P(DoubleDelta,
    CodecTestCompatibility,
    ::testing::Combine(
        ::testing::Values(Codec("DoubleDelta")),
        ::testing::ValuesIn(std::initializer_list<std::tuple<CodecTestSequence, std::string>>{
            {
                DDCompatibilityTestSequence<Int8>(),
                BIN_STR("\x94\x21\x00\x00\x00\x0f\x00\x00\x00\x01\x00\x0f\x00\x00\x00\x2a\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xb1\xaa\xf4\xf6\x7d\x87\xf8\x80")
            },
            {
                DDCompatibilityTestSequence<UInt8>(),
                BIN_STR("\x94\x27\x00\x00\x00\x15\x00\x00\x00\x01\x00\x15\x00\x00\x00\x2a\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xb1\xaa\xf4\xf6\x7d\x87\xf8\x81\x8e\xd0\xca\x02\x01\x01")
            },
            {
                DDCompatibilityTestSequence<Int16>(),
                BIN_STR("\x94\x70\x00\x00\x00\x4e\x00\x00\x00\x02\x00\x27\x00\x00\x00\x2a\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x40\x00\x0f\xf2\x78\x00\x01\x7f\x83\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00")
            },
            {
                DDCompatibilityTestSequence<UInt16>(),
                BIN_STR("\x94\x70\x00\x00\x00\x4e\x00\x00\x00\x02\x00\x27\x00\x00\x00\x2a\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x40\x00\x0f\xf2\x78\x00\x01\x7f\x83\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00")
            },
            {
                DDCompatibilityTestSequence<Int32>(),
                BIN_STR("\x94\x74\x00\x00\x00\x9c\x00\x00\x00\x04\x00\x27\x00\x00\x00\x2a\x00\x00\x00\x00\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x00\x00\x70\x0d\x7a\x00\x02\x80\x7b\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00")
            },
            {
                DDCompatibilityTestSequence<UInt32>(),
                BIN_STR("\x94\xb5\x00\x00\x00\xcc\x00\x00\x00\x04\x00\x33\x00\x00\x00\x2a\x00\x00\x00\x00\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x00\x00\x70\x0d\x7a\x00\x02\x80\x7b\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00\xf3\xff\xf9\x41\xaf\xbf\xff\xd6\x0c\xfc\xff\xff\xff\xfb\xf0\x00\x00\x00\x07\xff\xff\xff\xef\xc0\x00\x00\x00\x3f\xff\xff\xff\xfb\xff\xff\xff\xfa\x69\x74\xf3\xff\xff\xff\xe7\x9f\xff\xff\xff\x7e\x00\x00\x00\x00\xff\xff\xff\xfd\xf8\x00\x00\x00\x07\xff\xff\xff\xf0")
            },
            {
                DDCompatibilityTestSequence<Int64>(),
                BIN_STR("\x94\xd4\x00\x00\x00\x98\x01\x00\x00\x08\x00\x33\x00\x00\x00\x2a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x00\x00\x70\x0d\x7a\x00\x02\x80\x7b\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00\xfc\x00\x00\x00\x04\x00\x06\xbe\x4f\xbf\xff\xd6\x0c\xff\x00\x00\x00\x01\x00\x00\x00\x03\xf8\x00\x00\x00\x08\x00\x00\x00\x0f\xc0\x00\x00\x00\x3f\xff\xff\xff\xfb\xff\xff\xff\xfb\xe0\x00\x00\x01\xc0\x00\x00\x06\x9f\x80\x00\x00\x0a\x00\x00\x00\x34\xf3\xff\xff\xff\xe7\x9f\xff\xff\xff\x7e\x00\x00\x00\x00\xff\xff\xff\xfd\xf0\x00\x00\x00\x07\xff\xff\xff\xf0")
            },
            {
                DDCompatibilityTestSequence<UInt64>(),
                BIN_STR("\x94\xd4\x00\x00\x00\x98\x01\x00\x00\x08\x00\x33\x00\x00\x00\x2a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6b\x65\x5f\x50\x34\xff\x4f\xaf\xbc\xe3\x5d\xa3\xd3\xd9\xf6\x1f\xe2\x07\x7c\x47\x20\x67\x48\x07\x47\xff\x47\xf6\xfe\xf8\x00\x00\x70\x6b\xd0\x00\x02\x83\xd9\xfb\x9f\xdc\x1f\xfc\x20\x1e\x80\x00\x22\xc8\xf0\x00\x00\x66\x67\xa0\x00\x02\x00\x3d\x00\x00\x0f\xff\xe8\x00\x00\x7f\xee\xff\xdf\x00\x00\x70\x0d\x7a\x00\x02\x80\x7b\x9f\xf7\x9f\xfb\xc0\x00\x00\xff\xfe\x00\x00\x08\x00\xfc\x00\x00\x00\x04\x00\x06\xbe\x4f\xbf\xff\xd6\x0c\xff\x00\x00\x00\x01\x00\x00\x00\x03\xf8\x00\x00\x00\x08\x00\x00\x00\x0f\xc0\x00\x00\x00\x3f\xff\xff\xff\xfb\xff\xff\xff\xfb\xe0\x00\x00\x01\xc0\x00\x00\x06\x9f\x80\x00\x00\x0a\x00\x00\x00\x34\xf3\xff\xff\xff\xe7\x9f\xff\xff\xff\x7e\x00\x00\x00\x00\xff\xff\xff\xfd\xf0\x00\x00\x00\x07\xff\xff\xff\xf0")
            },
        })
    )
);

template <typename ValueType>
auto DDperformanceTestSequence()
{
    const auto times = 100'000;
    return DDCompatibilityTestSequence<ValueType>() * times // average case
        + generateSeq<ValueType>(G(MinMaxGenerator()), 0, times) // worst
        + generateSeq<ValueType>(G(SameValueGenerator(42)), 0, times); // best
}

TEST(LZ4Test, DecompressMalformedInput)
{
    /// This malformed input was initially found by lz4_decompress_fuzzer and causes failure under UBSAN.
    constexpr unsigned char data[]
        = {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
           0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00,
           0x00, 0x20, 0x00, 0x00, 0x66, 0x66, 0x66, 0x66, 0xff, 0xff, 0xff, 0x17, 0xff, 0xff, 0x0f, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff,
           0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
           0xfe, 0x1f, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};

    const char * const source = reinterpret_cast<const char * const>(data);
    const uint32_t source_size = std::size(data);
    constexpr uint32_t uncompressed_size = 80;

    DB::Memory<> memory;
    memory.resize(ICompressionCodec::getHeaderSize() + uncompressed_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
    unalignedStoreLittleEndian<uint8_t>(memory.data(), static_cast<uint8_t>(CompressionMethodByte::LZ4));
    unalignedStoreLittleEndian<uint32_t>(&memory[1], source_size);
    unalignedStoreLittleEndian<uint32_t>(&memory[5], uncompressed_size);

    auto codec = CompressionCodecFactory::instance().get("LZ4", {});
    ASSERT_THROW(codec->decompress(source, source_size, memory.data()), Exception);
}

TEST(DoubleDeltaTest, TranscodeRawInput)
{
    DataTypes types = {
        make_intrusive<DataTypeInt8>(),
        make_intrusive<DataTypeInt16>(),
        make_intrusive<DataTypeInt32>(),
        make_intrusive<DataTypeInt64>(),
        make_intrusive<DataTypeUInt8>(),
        make_intrusive<DataTypeUInt16>(),
        make_intrusive<DataTypeUInt32>(),
        make_intrusive<DataTypeUInt64>(),
        make_intrusive<DataTypeFloat32>(),
        make_intrusive<DataTypeFloat64>(),
    };

    for (const auto & type : types)
    {
        for (size_t buffer_size = 1; buffer_size < 40; buffer_size++)
        {
            DB::Memory<> source_memory;
            source_memory.resize(buffer_size);

            for (size_t i = 0; i < buffer_size; ++i)
                source_memory.data()[i] = static_cast<char>(i);

            DB::Memory<> memory_for_compression;
            memory_for_compression.resize(ICompressionCodec::getHeaderSize() + buffer_size);

            auto codec = makeCodec("DoubleDelta", type);

            auto compressed = codec->compress(source_memory.data(), UInt32(source_memory.size()), memory_for_compression.data());

            DB::Memory<> memory_for_decompression;
            memory_for_decompression.resize(buffer_size);
            auto decompressed = codec->decompress(memory_for_compression.data(), compressed, memory_for_decompression.data());

            ASSERT_EQ(decompressed, source_memory.size());
            for (size_t i = 0; i < decompressed; ++i)
                ASSERT_EQ(memory_for_decompression.data()[i], source_memory.data()[i]) << "with data type " << type->getName() << " with buffer size " << buffer_size << " at position " << i;
        }
    }
}

TEST(T64Test, TranscodeRawInput)
{
    DataTypes types = {
        make_intrusive<DataTypeInt8>(),
        make_intrusive<DataTypeInt16>(),
        make_intrusive<DataTypeInt32>(),
        make_intrusive<DataTypeInt64>(),
        make_intrusive<DataTypeUInt8>(),
        make_intrusive<DataTypeUInt16>(),
        make_intrusive<DataTypeUInt32>(),
        make_intrusive<DataTypeUInt64>(),
    };

    for (const auto & type : types)
    {
        for (size_t buffer_size = 1; buffer_size < 2000; buffer_size++)
        {
            DB::Memory<> source_memory;
            source_memory.resize(buffer_size);

            for (size_t i = 0; i < buffer_size; ++i)
                source_memory.data()[i] = static_cast<char>(i);

            DB::Memory<> memory_for_compression;
            auto codec = makeCodec("T64", type);

            memory_for_compression.resize(codec->getCompressedReserveSize(static_cast<UInt32>(buffer_size)));

            auto compressed = codec->compress(source_memory.data(), UInt32(source_memory.size()), memory_for_compression.data());

            DB::Memory<> memory_for_decompression;
            memory_for_decompression.resize(buffer_size);
            auto decompressed = codec->decompress(memory_for_compression.data(), compressed, memory_for_decompression.data());

            ASSERT_EQ(decompressed, source_memory.size());
            for (size_t i = 0; i < decompressed; ++i)
                ASSERT_EQ(memory_for_decompression.data()[i], source_memory.data()[i]) << "with data type " << type->getName() << " with buffer size " << buffer_size << " at position " << i;
        }
    }
}

TEST(T64Test, CompressedBytesMatchPreTransposeRewrite)
{
    /// These payloads are the `T64` on-disk format, produced by the scalar transposes. Every
    /// implementation of either transpose has to keep reproducing them byte for byte, including
    /// one that changes encode and decode together.
    constexpr unsigned char bit_u64_nb16[] = {
        0x93, 0x9A, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x84, 0x07, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE2, 0x96, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x99, 0x99,
        0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x4B, 0x4B, 0x4B, 0x4B, 0x4B, 0x4B,
        0x4B, 0x4B, 0x92, 0x6D, 0x92, 0x6D, 0x92, 0x6D, 0x92, 0x6D, 0x1C, 0x8E,
        0xE3, 0x71, 0x1C, 0x8E, 0xE3, 0x71, 0x4A, 0xA5, 0x56, 0x2B, 0xB5, 0x5A,
        0xA9, 0xD4, 0xC6, 0x9C, 0x31, 0xE7, 0x8C, 0x39, 0x67, 0xCC, 0x94, 0xD6,
        0x5A, 0x4A, 0x29, 0xAD, 0xB5, 0x96, 0x18, 0xE7, 0x9C, 0x73, 0xCE, 0x31,
        0xC6, 0x18, 0x4A, 0xAD, 0xB5, 0xD6, 0x5A, 0x6B, 0xAD, 0xB5, 0x6C, 0x36,
        0xD9, 0x64, 0x93, 0x4D, 0x36, 0xD9, 0x70, 0x38, 0x1E, 0x87, 0xE3, 0x71,
        0x38, 0x1E, 0x80, 0x3F, 0xE0, 0x07, 0xFC, 0x81, 0x3F, 0xE0, 0x00, 0xC0,
        0xFF, 0x07, 0x00, 0xFE, 0x3F, 0x00, 0x00, 0x00, 0x00, 0xF8, 0xFF, 0xFF,
        0x3F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xC0, 0xFF,
    };

    constexpr unsigned char bit_u64_nb20[] = {
        0x93, 0xBA, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x84, 0x05, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x85, 0x61, 0x0F, 0x00, 0x00, 0x00,
        0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xAA, 0xAA,
        0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xCC, 0xCC, 0xCC, 0xCC, 0xCC, 0xCC,
        0xCC, 0xCC, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A, 0xC6, 0x39,
        0xC6, 0x39, 0xC6, 0x39, 0xC6, 0x39, 0x3E, 0xF8, 0xC1, 0x07, 0x3E, 0xF8,
        0xC1, 0x07, 0xFE, 0x07, 0xC0, 0xFF, 0x01, 0xF8, 0x3F, 0x00, 0xFE, 0xFF,
        0x3F, 0x00, 0x00, 0xF8, 0xFF, 0xFF, 0x54, 0x55, 0x55, 0x55, 0x55, 0xAD,
        0xAA, 0xAA, 0x98, 0x99, 0x99, 0x99, 0x99, 0x31, 0x33, 0x33, 0xE0, 0xE1,
        0xE1, 0xE1, 0xE1, 0xC1, 0xC3, 0xC3, 0x00, 0xFE, 0x01, 0xFE, 0x01, 0xFE,
        0x03, 0xFC, 0x00, 0x00, 0xFE, 0xFF, 0x01, 0x00, 0xFC, 0xFF, 0x00, 0x00,
        0x00, 0x00, 0xFE, 0xFF, 0xFF, 0xFF,
    };

    constexpr unsigned char bit_u64_nb64[] = {
        0x93, 0x12, 0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x84, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xD1, 0xAD, 0x47, 0xE1, 0x7A, 0x14,
        0xAE, 0x47, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0x66, 0x66,
        0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x1E, 0x1E, 0x1E, 0x1E, 0x1E, 0x1E,
        0x1E, 0x1E, 0xFE, 0x01, 0xFE, 0x01, 0xFE, 0x01, 0xFE, 0x01, 0x54, 0x55,
        0xAB, 0xAA, 0x54, 0x55, 0xAB, 0xAA, 0x32, 0x33, 0x99, 0x99, 0xCD, 0xCC,
        0x66, 0x66, 0x0E, 0x0F, 0x87, 0x87, 0xC3, 0xC3, 0xE1, 0xE1, 0xFE, 0x00,
        0x7F, 0x80, 0x3F, 0xC0, 0x1F, 0xE0, 0xFE, 0xFF, 0x00, 0x80, 0xFF, 0x3F,
        0x00, 0xE0, 0x54, 0x55, 0x55, 0xD5, 0xAA, 0xAA, 0xAA, 0x4A, 0x32, 0x33,
        0x33, 0xB3, 0x99, 0x99, 0x99, 0xD9, 0x0E, 0x0F, 0x0F, 0x8F, 0x87, 0x87,
        0x87, 0xC7, 0x54, 0xAA, 0x55, 0x2A, 0xD5, 0x2A, 0xD5, 0x6A, 0x98, 0x33,
        0x66, 0xCC, 0x19, 0x33, 0xE6, 0x8C, 0x4A, 0x69, 0x2D, 0xA5, 0xB4, 0x96,
        0x52, 0x5A, 0xC6, 0x18, 0xE3, 0x9C, 0x73, 0x8E, 0x31, 0xC6, 0x3E, 0xF8,
        0xE0, 0x83, 0x0F, 0x7E, 0xF0, 0xC1, 0xFE, 0x07, 0xE0, 0x7F, 0x00, 0xFE,
        0x0F, 0xC0, 0x54, 0x55, 0xB5, 0xAA, 0xAA, 0x54, 0x55, 0x95, 0x32, 0x33,
        0x93, 0x99, 0x99, 0xCD, 0xCC, 0x4C, 0xA4, 0xA5, 0x25, 0x2D, 0x2D, 0x69,
        0x69, 0x69, 0x92, 0x6C, 0x93, 0x64, 0x9B, 0x24, 0xDB, 0x24, 0x24, 0x49,
        0xDA, 0xB6, 0x2D, 0x49, 0x92, 0xB6, 0x92, 0x24, 0x49, 0x92, 0x64, 0xDB,
        0xB6, 0x6D, 0x8E, 0xE3, 0x38, 0x8E, 0xE3, 0x38, 0x8E, 0xE3, 0xD4, 0x4A,
        0xAD, 0xD4, 0x4A, 0xAD, 0xD4, 0x4A, 0x18, 0x73, 0xCE, 0x18, 0x73, 0xCE,
        0x18, 0x73, 0x4A, 0x29, 0xA5, 0xB5, 0xD6, 0x5A, 0x4A, 0x29, 0x6C, 0xB2,
        0xC9, 0x26, 0x9B, 0x6C, 0x93, 0x4D, 0x70, 0x3C, 0x0E, 0xC7, 0xE3, 0x70,
        0x1C, 0x8E, 0x80, 0x3F, 0xF0, 0x07, 0xFC, 0x80, 0x1F, 0xF0, 0xAA, 0x6A,
        0x55, 0xAD, 0xAA, 0x55, 0xB5, 0xAA, 0x66, 0xE6, 0xCC, 0x9C, 0x99, 0x33,
        0x73, 0x66, 0x1E, 0x1E, 0x3C, 0x7C, 0x78, 0xF0, 0xF0, 0xE1, 0xFE, 0x01,
        0xFC, 0x03, 0xF8, 0x0F, 0xF0, 0x1F, 0x54, 0x55, 0xA9, 0xAA, 0x52, 0x55,
        0xA5, 0xAA, 0x98, 0x99, 0x31, 0x33, 0x63, 0x66, 0xC6, 0xCC, 0x4A, 0x4B,
        0x6B, 0x69, 0x29, 0x2D, 0xAD, 0xA5, 0xC6, 0x38, 0xE7, 0x18, 0xE7, 0x1C,
        0x63, 0x9C, 0x94, 0x52, 0x4A, 0xAD, 0xB5, 0x56, 0x4A, 0x29, 0xB2, 0xC9,
        0x26, 0x9B, 0x6C, 0x32, 0xD9, 0x64, 0x24, 0x6D, 0x4B, 0xD2, 0xB6, 0xA4,
        0x6D, 0x49, 0x92, 0x24, 0xD9, 0xB6, 0x6D, 0x92, 0x24, 0xDB, 0x24, 0x49,
        0x92, 0x24, 0x49, 0xDB, 0xB6, 0x6D, 0x38, 0x8E, 0xE3, 0x38, 0x8E, 0xE3,
        0x38, 0x8E, 0xC0, 0x0F, 0xFC, 0xC0, 0x0F, 0xFC, 0xC0, 0x0F, 0xAA, 0x5A,
        0x55, 0xAA, 0x5A, 0x55, 0xAA, 0x5A, 0xCC, 0x6C, 0x66, 0x33, 0x93, 0x99,
        0xCC, 0x6C, 0x5A, 0xDA, 0xD2, 0x96, 0xB6, 0xB4, 0xA5, 0x25, 0xC6, 0x39,
        0xCE, 0x71, 0x8E, 0x73, 0x9C, 0xE3, 0x94, 0x52, 0x6B, 0xA5, 0xD4, 0x5A,
        0x29, 0xB5, 0x18, 0x63, 0x8C, 0x39, 0xE7, 0x9C, 0x31, 0xC6, 0xE0, 0x83,
        0x0F, 0x3E, 0xF8, 0xE0, 0xC1, 0x07, 0xAA, 0x56, 0xA5, 0x6A, 0x55, 0xAA,
        0x54, 0xAD, 0xCC, 0x64, 0x36, 0xB3, 0x99, 0xCC, 0x66, 0x36, 0xF0, 0x78,
        0x38, 0x3C, 0x1E, 0x0F, 0x87, 0xC7, 0xAA, 0xD5, 0x6A, 0x95, 0x4A, 0xA5,
        0x52, 0xAD, 0xCC, 0x66, 0xB3, 0xD9, 0x6C, 0x36, 0x9B, 0xC9, 0xF0, 0x78,
        0x3C, 0x1E, 0x8F, 0xC7, 0xE3, 0xF1, 0x00, 0x7F, 0xC0, 0x1F, 0xF0, 0x07,
        0xFC, 0x01, 0x00, 0x80, 0xFF, 0x1F, 0x00, 0xF8, 0xFF, 0x01, 0x00, 0x00,
        0x00, 0xE0, 0xFF, 0xFF, 0xFF, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0xFE,
    };

    constexpr unsigned char byte_u64_nb16[] = {
        0x93, 0x9A, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x04, 0x07, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE2, 0x96, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x07, 0x6C, 0xD1, 0x36, 0x9B, 0x00, 0x65, 0xCA, 0x2F, 0x94,
        0xF9, 0x5E, 0xC3, 0x28, 0x8D, 0xF2, 0x57, 0xBC, 0x21, 0x86, 0xEB, 0x50,
        0xB5, 0x1A, 0x7F, 0xE4, 0x49, 0xAE, 0x13, 0x78, 0xDD, 0x42, 0xA7, 0x0C,
        0x71, 0xD6, 0x3B, 0xA0, 0x05, 0x6A, 0xCF, 0x34, 0x99, 0xFE, 0x63, 0xC8,
        0x2D, 0x92, 0xF7, 0x5C, 0xC1, 0x26, 0x8B, 0xF0, 0x55, 0xBA, 0x1F, 0x84,
        0xE9, 0x4E, 0xB3, 0x18, 0x7D, 0xE2, 0x00, 0x02, 0x04, 0x07, 0x09, 0x0C,
        0x0E, 0x10, 0x13, 0x15, 0x17, 0x1A, 0x1C, 0x1F, 0x21, 0x23, 0x26, 0x28,
        0x2B, 0x2D, 0x2F, 0x32, 0x34, 0x37, 0x39, 0x3B, 0x3E, 0x40, 0x43, 0x45,
        0x47, 0x4A, 0x4C, 0x4F, 0x51, 0x53, 0x56, 0x58, 0x5B, 0x5D, 0x5F, 0x62,
        0x64, 0x66, 0x69, 0x6B, 0x6E, 0x70, 0x72, 0x75, 0x77, 0x7A, 0x7C, 0x7E,
        0x81, 0x83, 0x86, 0x88, 0x8A, 0x8D, 0x8F, 0x92, 0x94, 0x96,
    };

    constexpr unsigned char bit_i64_sign[] = {
        0x93, 0x9A, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x89, 0xC8, 0xB5,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xA3, 0x4C, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xAA, 0xCC, 0xCC,
        0xCC, 0xCC, 0xCC, 0xCC, 0xCC, 0xCC, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A, 0x5A,
        0x5A, 0x5A, 0x93, 0x6C, 0x93, 0x6C, 0x93, 0x6C, 0x93, 0x6C, 0x1C, 0x8F,
        0xE3, 0x70, 0x1C, 0x8F, 0xE3, 0x70, 0x4A, 0xA5, 0x56, 0x2A, 0xB5, 0x5A,
        0xA9, 0xD5, 0x39, 0x63, 0xCE, 0x19, 0x73, 0xC6, 0x98, 0x33, 0xAD, 0xB5,
        0x94, 0x52, 0x5A, 0x6B, 0x2D, 0xA5, 0x31, 0xC6, 0x18, 0x63, 0x9C, 0x73,
        0xCE, 0x39, 0x94, 0x52, 0x4A, 0x29, 0xB5, 0xD6, 0x5A, 0x6B, 0xD9, 0x64,
        0x93, 0x4D, 0x26, 0x9B, 0x6C, 0xB2, 0x1E, 0x87, 0xE3, 0x71, 0x38, 0x1C,
        0x8F, 0xC3, 0x1F, 0xF8, 0x03, 0x7E, 0xC0, 0x1F, 0xF0, 0x03, 0x1F, 0x00,
        0xFC, 0x7F, 0x00, 0xE0, 0xFF, 0x03, 0xE0, 0xFF, 0xFF, 0x7F, 0x00, 0x00,
        0x00, 0xFC, 0xFF, 0xFF, 0xFF, 0x7F, 0x00, 0x00, 0x00, 0x00,
    };

    constexpr unsigned char bit_u32_nb16[] = {
        0x93, 0x9A, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x83, 0x07, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE2, 0x96, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x55, 0x99, 0x99,
        0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x4B, 0x4B, 0x4B, 0x4B, 0x4B, 0x4B,
        0x4B, 0x4B, 0x92, 0x6D, 0x92, 0x6D, 0x92, 0x6D, 0x92, 0x6D, 0x1C, 0x8E,
        0xE3, 0x71, 0x1C, 0x8E, 0xE3, 0x71, 0x4A, 0xA5, 0x56, 0x2B, 0xB5, 0x5A,
        0xA9, 0xD4, 0xC6, 0x9C, 0x31, 0xE7, 0x8C, 0x39, 0x67, 0xCC, 0x94, 0xD6,
        0x5A, 0x4A, 0x29, 0xAD, 0xB5, 0x96, 0x18, 0xE7, 0x9C, 0x73, 0xCE, 0x31,
        0xC6, 0x18, 0x4A, 0xAD, 0xB5, 0xD6, 0x5A, 0x6B, 0xAD, 0xB5, 0x6C, 0x36,
        0xD9, 0x64, 0x93, 0x4D, 0x36, 0xD9, 0x70, 0x38, 0x1E, 0x87, 0xE3, 0x71,
        0x38, 0x1E, 0x80, 0x3F, 0xE0, 0x07, 0xFC, 0x81, 0x3F, 0xE0, 0x00, 0xC0,
        0xFF, 0x07, 0x00, 0xFE, 0x3F, 0x00, 0x00, 0x00, 0x00, 0xF8, 0xFF, 0xFF,
        0x3F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xC0, 0xFF,
    };

    const auto check = [](const char * label, const std::string & codec_spec, const DataTypePtr & type,
                          const char * values, size_t values_size, const unsigned char * expected, size_t expected_size)
    {
        auto codec = makeCodec(codec_spec, type);
        PODArray<char> encoded(codec->getCompressedReserveSize(static_cast<UInt32>(values_size)));
        const UInt32 encoded_size = codec->compress(values, static_cast<UInt32>(values_size), encoded.data());

        ASSERT_EQ(encoded_size, expected_size) << label;
        for (UInt32 i = 0; i < encoded_size; ++i)
            ASSERT_EQ(static_cast<unsigned char>(encoded[i]), expected[i]) << label << " at byte " << i;

        /// The pinned payload must also still decode to the input on this binary.
        PODArray<char> decoded(values_size);
        ASSERT_EQ(codec->decompress(reinterpret_cast<const char *>(expected), static_cast<UInt32>(expected_size),
                                    decoded.data()), values_size) << label;
        ASSERT_EQ(memcmp(decoded.data(), values, values_size), 0) << label;
    };

    /// The input to the codec is the serialized little-endian stream on all hosts.
    std::array<UInt64, 64> u64_nb16{};
    std::array<UInt64, 64> u64_nb20{};
    std::array<UInt64, 64> u64_nb64{};
    std::array<Int64, 64> i64_sign{};
    std::array<UInt32, 64> u32_nb16{};
    for (size_t i = 0; i < 64; ++i)
    {
        unalignedStoreLittleEndian<UInt64>(&u64_nb16[i], i * 613 + 7);
        unalignedStoreLittleEndian<UInt64>(&u64_nb20[i], i * 16000 + 5);
        unalignedStoreLittleEndian<UInt64>(&u64_nb64[i], i * 0x0123456789ABCDEFULL);
        unalignedStoreLittleEndian<Int64>(&i64_sign[i], static_cast<Int64>(i) * 613 - 19000);
        unalignedStoreLittleEndian<UInt32>(&u32_nb16[i], static_cast<UInt32>(i * 613 + 7));
    }

    const auto u64 = make_intrusive<DataTypeUInt64>();

    /// `num_bits` = 16: two whole-byte bit-transpose passes, no partial byte.
    check("bit_u64_nb16", "T64('bit')", u64, reinterpret_cast<const char *>(u64_nb16.data()),
          u64_nb16.size() * sizeof(UInt64), bit_u64_nb16, std::size(bit_u64_nb16));
    /// `num_bits` = 20: whole bytes plus a partial trailing byte.
    check("bit_u64_nb20", "T64('bit')", u64, reinterpret_cast<const char *>(u64_nb20.data()),
          u64_nb20.size() * sizeof(UInt64), bit_u64_nb20, std::size(bit_u64_nb20));
    /// `num_bits` = 64: every whole-byte pass.
    check("bit_u64_nb64", "T64('bit')", u64, reinterpret_cast<const char *>(u64_nb64.data()),
          u64_nb64.size() * sizeof(UInt64), bit_u64_nb64, std::size(bit_u64_nb64));
    /// The byte variant transposes bits only for the partial trailing byte.
    check("byte_u64_nb16", "T64", u64, reinterpret_cast<const char *>(u64_nb16.data()),
          u64_nb16.size() * sizeof(UInt64), byte_u64_nb16, std::size(byte_u64_nb16));
    /// Signed values crossing zero take the `sign_bit` path.
    check("bit_i64_sign", "T64('bit')", make_intrusive<DataTypeInt64>(), reinterpret_cast<const char *>(i64_sign.data()),
          i64_sign.size() * sizeof(Int64), bit_i64_sign, std::size(bit_i64_sign));
    /// A width narrower than 64 bits keeps the scalar matrix helpers.
    check("bit_u32_nb16", "T64('bit')", make_intrusive<DataTypeUInt32>(), reinterpret_cast<const char *>(u32_nb16.data()),
          u32_nb16.size() * sizeof(UInt32), bit_u32_nb16, std::size(bit_u32_nb16));
}

TEST(T64Test, DecompressMalformedInputBytesToSkip)
{
    /// Reproducer for heap-buffer-overflow when `bytes_to_skip > bytes_size`
    /// in `decompressData`. Cookie 0x84 -> UInt64; bytes_to_skip = 26757 % 8 = 5,
    /// but only 1 payload byte remains after the cookie.
    constexpr unsigned char block[] = {
        0x93,                   /// T64 method byte
        0x0B, 0x00, 0x00, 0x00, /// compressed_size = 11 (9-byte header + 2-byte payload)
        0x85, 0x68, 0x00, 0x00, /// decompressed_size = 26757
        0x84, 0x2C,             /// cookie 0x84 = UInt64/Bit; bytes_to_skip=5 > bytes_size=1
    };

    const char * source = reinterpret_cast<const char *>(block);
    const UInt32 source_size = static_cast<UInt32>(std::size(block));

    DB::Memory<> dest;
    dest.resize(26757);

    auto codec = makeCodec("T64", make_intrusive<DataTypeUInt64>());
    ASSERT_THROW(codec->decompress(source, source_size, dest.data()), Exception);
}

TEST(T64Test, DecompressMalformedInputShortHeader)
{
    /// Reproducer for heap-buffer-overflow when payload has no bytes_to_skip
    /// but is shorter than the 16-byte min/max header required by T64.
    /// decompressed_size=8 → bytes_to_skip = 8 % 8 = 0; bytes_size=8 < header_size=16.
    constexpr unsigned char block[] = {
        0x93,                   /// T64 method byte
        0x11, 0x00, 0x00, 0x00, /// compressed_size = 17 (9-byte header + 8-byte payload)
        0x08, 0x00, 0x00, 0x00, /// decompressed_size = 8 (bytes_to_skip = 8 % 8 = 0)
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, /// 8-byte payload; bytes_size=8 < header_size=16
    };

    const char * source = reinterpret_cast<const char *>(block);
    const UInt32 source_size = static_cast<UInt32>(std::size(block));

    DB::Memory<> dest;
    dest.resize(8);

    auto codec = makeCodec("T64", make_intrusive<DataTypeUInt64>());
    ASSERT_THROW(codec->decompress(source, source_size, dest.data()), Exception);
}

#if T64_CODEC_SIMD_TRANSPOSE
TEST(T64Test, SimdTransposeMatchesScalar)
{
    namespace tt = DB::T64Transpose;

    std::mt19937_64 rng(0xC0FFEEULL); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    constexpr size_t iterations = 2048;

    for (size_t it = 0; it < iterations; ++it)
    {
        UInt64 line[8];
        for (auto & v : line)
            v = rng();

        auto run64x8 = [&](auto kernel, UInt64 (&buf)[8]) { memcpy(buf, line, sizeof(buf)); kernel(buf); };

        UInt64 fwd_scalar[8];
        UInt64 fwd_simd[8];
        run64x8(tt::scalar::transpose64x8, fwd_scalar);
        run64x8(tt::simd::transpose64x8, fwd_simd);
        ASSERT_EQ(memcmp(fwd_scalar, fwd_simd, sizeof(fwd_scalar)), 0) << "transpose64x8 mismatch at iteration " << it;

        UInt64 rev_scalar[8];
        UInt64 rev_simd[8];
        run64x8(tt::scalar::reverseTranspose64x8, rev_scalar);
        run64x8(tt::simd::reverseTranspose64x8, rev_simd);
        ASSERT_EQ(memcmp(rev_scalar, rev_simd, sizeof(rev_scalar)), 0) << "reverseTranspose64x8 mismatch at iteration " << it;

        /// Only the 8-byte, full-64 case takes the SIMD group shuffle, other widths and tails delegate to the scalar loop in both.
        UInt64 src[64];
        for (auto & v : src)
            v = rng();

        UInt64 mat_scalar[64] = {};
        UInt64 mat_simd[64] = {};
        tt::scalar::transposeMatrixBytes<UInt64>(src, mat_scalar, 64);
        tt::simd::transposeMatrixBytes<UInt64>(src, mat_simd, 64);
        ASSERT_EQ(memcmp(mat_scalar, mat_simd, sizeof(mat_scalar)), 0) << "transposeMatrixBytes mismatch at iteration " << it;

        const UInt64 common_negative = rng();
        const UInt64 common_positive = rng();
        const UInt64 sign_bit = UInt64(1) << (rng() % 64);
        char dst_scalar[64 * sizeof(UInt64)];
        char dst_simd[64 * sizeof(UInt64)];
        tt::scalar::reverseTransposeMatrixBytes<UInt64>(mat_scalar, dst_scalar, 64, common_negative, common_positive, sign_bit);
        tt::simd::reverseTransposeMatrixBytes<UInt64>(mat_simd, dst_simd, 64, common_negative, common_positive, sign_bit);
        ASSERT_EQ(memcmp(dst_scalar, dst_simd, sizeof(dst_scalar)), 0) << "reverseTransposeMatrixBytes mismatch at iteration " << it;
    }
}

/// `reverseTransposeByteRows` against the matrix path it replaces, for every type and width it takes.
TEST(T64Test, ByteRowsMatchScalar)
{
    namespace tt = DB::T64Transpose;

    std::mt19937_64 rng(0xB17E5ULL); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    constexpr size_t iterations = 64;

    auto check = [&]<typename T>(T, const char * type_name)
    {
        constexpr UInt32 type_bits = 8 * sizeof(T);
        /// 0: common bits as the codec sets them for a range of one sign, 1: arbitrary, 2: as for a signed range crossing zero.
        constexpr size_t modes = std::is_signed_v<T> ? 3 : 2;

        for (UInt32 num_bits = 9; num_bits <= type_bits; ++num_bits)
        {
            const UInt32 full_bytes = num_bits / 8;
            const UInt32 part_bits = num_bits % 8;
            const UInt64 above = num_bits < 64 ? ~0ULL << num_bits : 0;

            for (size_t it = 0; it < iterations; ++it)
            {
                /// Exactly the bytes of one matrix, so that a sanitizer sees a read past them.
                std::vector<UInt64> src(num_bits);
                for (auto & plane : src)
                    plane = rng();

                const size_t mode = it % modes;
                T common_negative = 0;
                T common_positive = 0;
                T sign_bit = 0;
                if (mode == 0)
                {
                    common_negative = static_cast<T>(rng() & above);
                }
                else if (mode == 1)
                {
                    common_negative = static_cast<T>(rng());
                    common_positive = static_cast<T>(rng());
                    sign_bit = rng() % 2 ? static_cast<T>(1ULL << (rng() % type_bits)) : T(0);
                }
                else
                {
                    common_negative = static_cast<T>(rng() & above);
                    common_positive = static_cast<T>(rng() & above);
                    sign_bit = static_cast<T>(1ULL << (num_bits - 1));
                }

                UInt64 matrix[64] = {};
                memcpy(matrix, src.data(), full_bytes * 64);
                if (part_bits)
                {
                    memcpy(&matrix[8 * full_bytes], src.data() + 8 * full_bytes, part_bits * sizeof(UInt64));
                    tt::scalar::reverseTranspose64x8(&matrix[8 * full_bytes]);
                }

                std::vector<T> expected(64);
                std::vector<T> actual(64);
                tt::scalar::reverseTransposeMatrixBytes<T>(
                    matrix, reinterpret_cast<char *>(expected.data()), 64, common_negative, common_positive, sign_bit);
                tt::simd::reverseTransposeByteRows<T>(
                    reinterpret_cast<const char *>(src.data()), reinterpret_cast<char *>(actual.data()), num_bits,
                    common_negative, common_positive, sign_bit);
                ASSERT_EQ(memcmp(expected.data(), actual.data(), 64 * sizeof(T)), 0)
                    << type_name << ", num_bits " << num_bits << ", mode " << mode << ", iteration " << it;
            }
        }
    };

    check(UInt16{}, "UInt16");
    check(Int16{}, "Int16");
    check(UInt32{}, "UInt32");
    check(Int32{}, "Int32");
    check(UInt64{}, "UInt64");
    check(Int64{}, "Int64");
}
#endif

TEST(CompressionCodecMultipleTest, UnconfiguredNestedCodec)
{
    /// A `LOGICAL_ERROR` aborts in debug and sanitizer builds.
#ifndef DEBUG_OR_SANITIZER_BUILD
    auto decoder = std::make_shared<CompressionCodecMultiple>();
    EXPECT_THROW((void)decoder->getCodecDescription(), Exception);
    EXPECT_THROW((void)decoder->getFullCodecDescription(), Exception);
    /// Reject an unconfigured nested `Multiple` during construction, before requesting its description.
    EXPECT_THROW(CompressionCodecMultiple{Codecs{decoder}}, Exception);
#endif

    /// An explicitly configured empty chain has a description and can be nested.
    auto empty = std::make_shared<CompressionCodecMultiple>(Codecs{});
    EXPECT_EQ(empty->getFullCodecDescription()->formatForErrorMessage(), "CODEC()");
    EXPECT_NO_THROW(CompressionCodecMultiple{Codecs{empty}});
}

TEST(CompressionCodecMultipleTest, NestedCodecDescription)
{
    auto inner = CompressionCodecFactory::instance().get("LZ4, ZSTD(3)");
    CompressionCodecPtr outer = std::make_shared<CompressionCodecMultiple>(Codecs{inner});

    /// The inner chain is one argument of `CODEC`, even though its description is a list.
    const auto full_description = outer->getFullCodecDescription();
    const auto * function = full_description->as<ASTFunction>();
    ASSERT_NE(function, nullptr);
    EXPECT_EQ(function->name, "CODEC");
    ASSERT_EQ(function->arguments->children.size(), 1);

    const auto & inner_description = function->arguments->children.front();
    ASSERT_NE(inner_description->as<ASTExpressionList>(), nullptr);
    ASSERT_EQ(inner_description->children.size(), 2);
    EXPECT_EQ(inner_description->formatForErrorMessage(), "LZ4, ZSTD(3)");
}

TEST(CompressionCodecMultipleTest, DescriptionsHaveCodecKind)
{
    /// `findSecretArguments` skips `Kind::CODEC`, so programs without a secret arguments finder can format these.
    const auto kind = [](const ASTPtr & description) { return description->as<const ASTFunction &>().getKind(); };

    const auto single = CompressionCodecFactory::instance().get("ZSTD(3)");
    const auto chain = CompressionCodecFactory::instance().get("LZ4, ZSTD(3)");
    const CompressionCodecPtr nested = std::make_shared<CompressionCodecMultiple>(Codecs{chain});

    EXPECT_EQ(kind(single->getCodecDescription()), ASTFunction::Kind::CODEC);
    EXPECT_EQ(kind(single->getFullCodecDescription()), ASTFunction::Kind::CODEC);
    EXPECT_EQ(kind(chain->getFullCodecDescription()), ASTFunction::Kind::CODEC);
    EXPECT_EQ(kind(nested->getFullCodecDescription()), ASTFunction::Kind::CODEC);
}

TEST(CompressionCodecMultipleTest, DecompressMalformedInputReversedRange)
{
    /// Reproducer for process abort when `compression_methods_size + 1 > source_size`:
    /// PODArray constructed from reversed pointer range → ~2^64-byte allocation.
    /// source[0] = 0x9a = 154 codecs claimed in a 1-byte payload.
    constexpr unsigned char block[] = {
        0x91,                   /// Multiple method byte
        0x0A, 0x00, 0x00, 0x00, /// compressed_size = 10 (9-byte header + 1-byte payload)
        0x00, 0x00, 0x00, 0x00, /// decompressed_size = 0
        0x9A,                   /// claims 154 codecs in a 1-byte payload
    };

    const char * source = reinterpret_cast<const char *>(block);
    const UInt32 source_size = static_cast<UInt32>(std::size(block));

    DB::Memory<> dest;
    dest.resize(64);

    auto codec = CompressionCodecFactory::instance().get(static_cast<UInt8>(CompressionMethodByte::Multiple));
    ASSERT_THROW(codec->decompress(source, source_size, dest.data()), Exception);
}

TEST(CompressionCodecMultipleTest, DecompressMalformedInputShortBlockHeader)
{
    /// Reproducer for OOB read when the compressed payload after the methods list
    /// is shorter than COMPRESSED_BLOCK_HEADER_SIZE (9 bytes).
    /// 1 codec declared; 4 bytes of compressed data follow — too short for a block header.
    constexpr unsigned char block[] = {
        0x91,                   /// Multiple method byte
        0x0F, 0x00, 0x00, 0x00, /// compressed_size = 15 (9-byte header + 6-byte payload)
        0x00, 0x00, 0x00, 0x00, /// decompressed_size = 0
        0x01,                   /// compression_methods_size = 1
        0x82,                   /// LZ4 method byte
        0x00, 0x01, 0x02, 0x03, /// 4-byte compressed data; source_size=4 < COMPRESSED_BLOCK_HEADER_SIZE=9
    };

    const char * source = reinterpret_cast<const char *>(block);
    const UInt32 source_size = static_cast<UInt32>(std::size(block));

    DB::Memory<> dest;
    dest.resize(64);

    auto codec = CompressionCodecFactory::instance().get(static_cast<UInt8>(CompressionMethodByte::Multiple));
    ASSERT_THROW(codec->decompress(source, source_size, dest.data()), Exception);
}

/// A level of the `compression` section of the server configuration is an integer, and not a literal made by the
/// parser, and the fastest level of `MinLZ` is negative.
TEST(MinLZTest, LevelGivenAsInteger)
{
    const auto & factory = CompressionCodecFactory::instance();
    for (const int level : {-1, 1, 2, 4, 5, 6, 7})
    {
        const auto codec = factory.get("MinLZ", level);
        EXPECT_EQ(codec->getCodecDescription()->formatForErrorMessage(), "MinLZ(" + std::to_string(level) + ")");

        EXPECT_NO_THROW(factory.validateCodec("MinLZ", level, CodecValidationSettings::trusted()));
    }

    for (const int level : {-2, 0, 3, 8, 260})
        EXPECT_THROW((void)factory.get("MinLZ", level), Exception) << level;
}

namespace
{

/// Data of several kinds, so that every stream of a block with entropy coding gets something to do: text of
/// skewed words, numbers that grow by small steps, a few distinct wide values, runs of one byte, noise, and
/// a mix of pieces of all of them.
PaddedPODArray<UInt8> generateDataForMinLZ(size_t kind, size_t size, UInt64 seed)
{
    pcg64 rng(seed);
    PaddedPODArray<UInt8> data;
    data.reserve(size + 4096);

    std::vector<std::string> words;
    for (size_t i = 0; i < 300; ++i)
    {
        std::string word(1 + rng() % 9, ' ');
        for (auto & c : word)
            c = "etaoinshrdlucmfwypvbgkqjxz"[std::min<UInt64>(rng() % 26, rng() % 26)];
        words.push_back(std::move(word));
    }

    auto append = [&](const void * bytes, size_t length)
    {
        const auto * begin = static_cast<const UInt8 *>(bytes);
        data.insert(begin, begin + length);
    };

    auto piece = [&](size_t piece_kind, size_t piece_size)
    {
        const size_t end = data.size() + piece_size;
        UInt32 counter = static_cast<UInt32>(rng());
        while (data.size() < end)
        {
            switch (piece_kind)
            {
                case 0:
                {
                    const auto & word = words[std::min<UInt64>(rng() % words.size(), rng() % words.size())];
                    append(word.data(), word.size());
                    append(rng() % 8 ? " " : ", ", 1);
                    break;
                }
                case 1:
                {
                    counter += rng() % 5;
                    append(&counter, sizeof(counter));
                    break;
                }
                case 2:
                {
                    const UInt64 value = 0x0123456789ABCDEFULL * (1 + std::min<UInt64>(rng() % 12, rng() % 12));
                    append(&value, sizeof(value));
                    break;
                }
                case 3:
                {
                    const size_t length = 1 + rng() % 700;
                    const std::string run(length, static_cast<char>(rng() % 7));
                    append(run.data(), run.size());
                    break;
                }
                default:
                {
                    const UInt64 noise = rng();
                    append(&noise, sizeof(noise));
                    break;
                }
            }
        }
    };

    if (kind < 5)
    {
        piece(kind, size);
    }
    else
    {
        while (data.size() < size)
            piece(rng() % 5, 16 + rng() % 3000);
    }

    data.resize(size);
    return data;
}

}

/// The working memory of `MinLZ` is kept between the blocks, and is not a state: a block does not depend on what
/// the memory was used for before, whatever the order of the levels and of the sizes (a part of the memory grows
/// for a larger block and is used as it is for a smaller one).
TEST(MinLZTest, ScratchIsNotAState)
{
    MinLZ::Scratch used;
    size_t largest = 0;
    size_t blocks_with_entropy_coding = 0;
    size_t compressed_without_scratch = 0;

    for (const size_t kind : std::initializer_list<size_t>{5, 0, 3, 4, 1, 2})
    {
        for (const size_t size : std::initializer_list<size_t>{300000, 17, 65537, 1, 1048576, 4096, 255, 2500000})
        {
            const auto data = generateDataForMinLZ(kind, size, kind * 1000003 + size);

            for (const int level : {6, -1, 7, 4, 2, 5, 1})
            {
                SCOPED_TRACE(fmt::format("kind {}, size {}, level {}", kind, size, level));

                PaddedPODArray<UInt8> expected(MinLZ::maxCompressedSize(size));
                {
                    MinLZ::Scratch fresh;
                    expected.resize(MinLZ::compress(data.data(), size, expected.data(), level, fresh));
                }

                PaddedPODArray<UInt8> block(MinLZ::maxCompressedSize(size));
                block.resize(MinLZ::compress(data.data(), size, block.data(), level, used));
                ASSERT_EQ(expected.size(), block.size());
                ASSERT_EQ(0, memcmp(expected.data(), block.data(), block.size()));

                /// Small data of the levels -1 and 1 is compressed without the working memory, and the data
                /// of a few bytes is stored as is at every level.
                if (!MinLZ::needsScratchToCompress(size, level))
                {
                    ASSERT_TRUE(level < 2 || size < 16);
                    ASSERT_LE(size, 65536);
                    MinLZ::Scratch unused;
                    PaddedPODArray<UInt8> again(MinLZ::maxCompressedSize(size));
                    again.resize(MinLZ::compress(data.data(), size, again.data(), level, unused));
                    ASSERT_EQ(expected.size(), again.size());
                    ASSERT_EQ(0, memcmp(expected.data(), again.data(), again.size()));
                    ASSERT_EQ(unused.allocatedBytes(), 0);
                    ++compressed_without_scratch;
                }

                PaddedPODArray<UInt8> decoded(size);
                ASSERT_TRUE(MinLZ::decompress(block.data(), block.size(), decoded.data(), size, used));
                ASSERT_EQ(0, memcmp(decoded.data(), data.data(), size));

                /// A block that is cut short is rejected, and the memory is as good as before.
                ASSERT_FALSE(MinLZ::decompress(block.data(), block.size() / 2, decoded.data(), size, used));

                /// Only a block with entropy coding is decompressed with the working memory, and only the levels
                /// from 4 write such blocks.
                if (MinLZ::needsScratchToDecompress(block.data(), block.size()))
                {
                    ASSERT_GE(level, 4);
                    ++blocks_with_entropy_coding;
                }
                else
                {
                    MinLZ::Scratch unused;
                    memset(decoded.data(), 0, size);
                    ASSERT_TRUE(MinLZ::decompress(block.data(), block.size(), decoded.data(), size, unused));
                    ASSERT_EQ(0, memcmp(decoded.data(), data.data(), size));
                    ASSERT_EQ(unused.allocatedBytes(), 0);
                }

                /// The memory does not become smaller by itself.
                ASSERT_GE(used.allocatedBytes(), largest);
                largest = used.allocatedBytes();
            }

            /// A caller may free the largest parts of the memory at any time: they are allocated again.
            if (size == 65537)
            {
                used.shrinkTo(largest / 2);
                ASSERT_LE(used.allocatedBytes(), largest / 2);
                largest = used.allocatedBytes();
            }
        }
    }

    EXPECT_GT(largest, 0);
    used.shrinkTo(0);
    EXPECT_EQ(used.allocatedBytes(), 0);
    EXPECT_GT(blocks_with_entropy_coding, 0);
    EXPECT_GT(compressed_without_scratch, 0);
}

/// The working memory is under the memory limit, as the other buffers are: a part that cannot become larger
/// is left empty, and the object is usable afterwards.
TEST(MinLZTest, ScratchIsUnderMemoryLimit)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    MinLZ::Scratch scratch;
    memset(scratch.get(MinLZ::Scratch::TABLES, 4096), 1, 4096);
    memset(scratch.get(MinLZ::Scratch::STREAMS, 4096), 2, 4096);
    const size_t allocated_bytes = scratch.allocatedBytes();
    ASSERT_GE(allocated_bytes, 2 * 4096);

    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    auto lift_limit = [&] { thread_tracker.setHardLimit(saved_hard_limit); };
    SCOPE_EXIT_SAFE(lift_limit());

    /// The size is far above what a thread may leave untracked, so the allocation reaches the tracker at once.
    constexpr size_t large_size = 64 << 20;
    thread_tracker.resetCounters();
    thread_tracker.setHardLimit(1 << 20);

    bool thrown = false;
    int code = 0;
    try
    {
        scratch.get(MinLZ::Scratch::TABLES, large_size);
    }
    catch (const Exception & e)
    {
        thrown = true;
        code = e.code();
    }

    /// Lift the limit before anything else: the assertions allocate.
    lift_limit();

    ASSERT_TRUE(thrown) << "the allocation was expected to fail under the memory limit";
    EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    /// The part that did not grow is empty, and the other part is as it was.
    EXPECT_LT(scratch.allocatedBytes(), allocated_bytes);
    EXPECT_GE(scratch.allocatedBytes(), 4096);

    memset(scratch.get(MinLZ::Scratch::TABLES, 8192), 3, 8192);
    EXPECT_GE(scratch.allocatedBytes(), 4096 + 8192);
}

/// The memory limit applies to the working memory of the codec the same way whether a context is new or from a pool:
/// what happens to a query that has no memory for it does not depend on what other queries left in the pools.
TEST(MinLZTest, PooledContextIsUnderMemoryLimit)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    const auto codec = CompressionCodecFactory::instance().get("MinLZ", 6);
    const auto data = generateDataForMinLZ(0, 1 << 20, 1);
    const char * const source = reinterpret_cast<const char *>(data.data());
    const UInt32 source_size = static_cast<UInt32>(data.size());
    PaddedPODArray<char> first(codec->getCompressedReserveSize(source_size));
    PaddedPODArray<char> second(first.size());

    /// The encoder of the level 6 needs megabytes for this much data: the context of this call goes to a pool.
    const UInt32 first_size = codec->compress(source, source_size, first.data());

    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    auto lift_limit = [&]
    {
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
    };
    SCOPE_EXIT_SAFE(lift_limit());

    /// Every charge reaches the tracker at once.
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    thread_tracker.resetCounters();
    thread_tracker.setHardLimit(1 << 20);

    bool thrown = false;
    int code = 0;
    try
    {
        codec->compress(source, source_size, second.data());
    }
    catch (const Exception & e)
    {
        thrown = true;
        code = e.code();
    }
    const Int64 charged_after_refusal = thread_tracker.get();

    /// Lift the limit before anything else: the assertions allocate.
    lift_limit();

    ASSERT_TRUE(thrown) << "the compression was expected to fail under the memory limit";
    EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    /// The charge for the context that the call did not get is not left behind.
    EXPECT_LT(charged_after_refusal, 1 << 20);

    /// The context is where it was, and the codec writes the same data as before.
    const UInt32 second_size = codec->compress(source, source_size, second.data());
    ASSERT_EQ(first_size, second_size);
    EXPECT_EQ(0, memcmp(first.data(), second.data(), first_size));
}

#if USE_X86_64_MULTITARGET_CODE

/// The kernels with AVX-512 of `MinLZ` are chosen at run time, and the machines of CI have AVX-512, so the kernels
/// that the build has for its baseline (with AVX2 in the usual build) would never run there. This runs both:
/// they must write the same block, decode the blocks of each other, and agree about every damaged block.
TEST(MinLZTest, KernelTiersAgree)
{
    const UInt32 icelake = static_cast<UInt32>(TargetArch::x86_64_icelake);
    const UInt32 detected = supported_archs;
    if (!(detected & icelake))
        GTEST_SKIP() << "The CPU does not have AVX-512 of the Ice Lake level";

    /// The test changes what the runtime detection reports: nothing else may compress at the same time.
    SCOPE_EXIT({ supported_archs = detected; });
    auto useAVX512 = [&](bool enable) { supported_archs = enable ? detected : (detected & ~icelake); };

    pcg64 rng(137180);
    size_t accepted = 0;
    size_t rejected = 0;
    MinLZ::Scratch scratch;

    for (const size_t kind : std::initializer_list<size_t>{0, 1, 2, 3, 4, 5})
    {
        for (const size_t size : std::initializer_list<size_t>{1, 17, 255, 4096, 65537, 300000, 1048576})
        {
            const auto data = generateDataForMinLZ(kind, size, kind * 1000003 + size);

            for (const int level : {-1, 1, 2, 4, 5, 6, 7})
            {
                SCOPED_TRACE(fmt::format("kind {}, size {}, level {}", kind, size, level));

                PaddedPODArray<UInt8> wide(MinLZ::maxCompressedSize(size));
                PaddedPODArray<UInt8> narrow(MinLZ::maxCompressedSize(size));

                useAVX512(true);
                wide.resize(MinLZ::compress(data.data(), size, wide.data(), level, scratch));
                useAVX512(false);
                narrow.resize(MinLZ::compress(data.data(), size, narrow.data(), level, scratch));

                ASSERT_EQ(wide.size(), narrow.size());
                ASSERT_EQ(0, memcmp(wide.data(), narrow.data(), wide.size()));

                PaddedPODArray<UInt8> decoded_wide(size);
                PaddedPODArray<UInt8> decoded_narrow(size);

                ASSERT_TRUE(MinLZ::decompress(narrow.data(), narrow.size(), decoded_narrow.data(), size, scratch));
                ASSERT_EQ(0, memcmp(decoded_narrow.data(), data.data(), size));
                useAVX512(true);
                ASSERT_TRUE(MinLZ::decompress(wide.data(), wide.size(), decoded_wide.data(), size, scratch));
                ASSERT_EQ(0, memcmp(decoded_wide.data(), data.data(), size));

                /// Damaged blocks: a block that one tier accepts, the other accepts too, with the same data.
                if (size < 4096 || size > 65537)
                    continue;

                for (size_t iteration = 0; iteration < 60; ++iteration)
                {
                    PaddedPODArray<UInt8> damaged(wide.begin(), wide.end());
                    const size_t changes = 1 + rng() % 3;
                    for (size_t i = 0; i < changes; ++i)
                    {
                        /// Half of the changes go to the beginning of the block, where the headers of its streams are.
                        const size_t range = rng() % 2 ? std::min<size_t>(damaged.size(), 96) : damaged.size();
                        const size_t position = rng() % range;
                        if (rng() % 2)
                            damaged[position] ^= static_cast<UInt8>(1U << (rng() % 8));
                        else
                            damaged[position] = static_cast<UInt8>(rng());
                    }
                    if (rng() % 8 == 0)
                        damaged.resize(1 + rng() % damaged.size());

                    useAVX512(true);
                    const bool ok_wide = MinLZ::decompress(damaged.data(), damaged.size(), decoded_wide.data(), size, scratch);
                    useAVX512(false);
                    const bool ok_narrow = MinLZ::decompress(damaged.data(), damaged.size(), decoded_narrow.data(), size, scratch);

                    ASSERT_EQ(ok_wide, ok_narrow) << "iteration " << iteration;
                    if (ok_wide)
                    {
                        ASSERT_EQ(0, memcmp(decoded_wide.data(), decoded_narrow.data(), size)) << "iteration " << iteration;
                        ++accepted;
                    }
                    else
                        ++rejected;
                }
            }
        }
    }

    /// Both outcomes must be there, or the damaged blocks test nothing.
    EXPECT_GT(accepted, 0);
    EXPECT_GT(rejected, 0);
}

#endif

#if USE_SZ3
TEST(SZ3Test, DecompressRejectsOversizedInnerLosslessSize)
{
    /// Regression for an unbounded allocation in the SZ3 lossy decompression path. The generic lossy
    /// decompressor (`ALGO_INTERP` / `ALGO_LORENZO_REG` / `ALGO_INTERP_LORENZO`) inflates an internal buffer
    /// whose size is read from the (untrusted) compressed payload. A corrupted block whose `config.num`
    /// matches the trusted output size could still declare an arbitrary inner-buffer size and force a raw
    /// `malloc` of that size before any validation. The decompressor must reject such a block before it
    /// allocates the declared size.
    auto codec = makeCodec("SZ3", make_intrusive<DataTypeFloat64>());

    /// A smooth, highly compressible sequence so SZ3 keeps the lossy (generic) algorithm rather than falling
    /// back to the bit-exact lossless path; the lossy round-trip below confirms which path was taken.
    constexpr size_t num_values = 8192;
    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = std::sin(static_cast<double>(i) * 0.001) * 100.0;

    const char * source = reinterpret_cast<const char *>(values.data());
    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));

    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(source, source_size, encoded.data());
    encoded.resize(encoded_size);

    /// Sanity: the unmodified block round-trips, and the result is LOSSY (differs from the input). A lossy
    /// result proves the block uses the generic interpolation/Lorenzo path - the bit-exact lossless fallback
    /// would reproduce the input exactly and would exercise a different (already-bounded) decoder.
    {
        PODArray<char> decoded(source_size);
        const UInt32 decoded_size = codec->decompress(encoded.data(), encoded_size, decoded.data());
        ASSERT_EQ(decoded_size, source_size);
        ASSERT_NE(0, memcmp(source, decoded.data(), source_size)) << "Expected a lossy (generic-path) SZ3 block";
    }

    /// The inner lossless buffer size is the 8-byte little-endian prefix of the lossless payload, which sits
    /// right after the 9-byte compressed-block header, the 1-byte SZ3 float-width byte and the 16-byte SZ3
    /// stream header.
    constexpr size_t inner_size_offset = ICompressionCodec::getHeaderSize() + 1 + 16;
    ASSERT_GT(encoded_size, inner_size_offset + sizeof(size_t));

    const size_t oversized = static_cast<size_t>(1) << 50; /// ~1 PiB, far above any legitimate inner buffer
    memcpy(encoded.data() + inner_size_offset, &oversized, sizeof(oversized));

    PODArray<char> decoded(source_size);
    bool rejected_before_allocation = false;
    try
    {
        codec->decompress(encoded.data(), encoded_size, decoded.data());
    }
    catch (const Exception & e)
    {
        rejected_before_allocation = e.message().contains("exceeds the allowed capacity");
    }
    ASSERT_TRUE(rejected_before_allocation)
        << "Decompression must reject the oversized inner lossless size before allocating it";
}

namespace
{

/// An SZ3-encoded ClickHouse block produced by `CompressionCodecSZ3` is laid out as
///   [ CH codec header: getHeaderSize() bytes ][ 1-byte float width ][ SZ3 stream ]
/// where the SZ3 stream (see `SZ3/api/sz.hpp`) is
///   [ magic 4 ][ data version 4 ][ cmpDataSize 8 ][ lossless payload: cmpDataSize bytes ][ config blob ]
/// and the lossless payload (`SZ3::Lossless_zstd` framing) is
///   [ decompressed size: 8 bytes ][ zstd frame ].
/// `SZGenericCompressor` parses the decompressed lossless payload (the "inner buffer") to drive decompression.
constexpr size_t SZ3_STREAM_HEADER_SIZE = 16;

size_t sz3StreamOffset()
{
    return ICompressionCodec::getHeaderSize() + 1; /// CH block header + the 1-byte float-width prefix
}

/// Decompresses the inner buffer of a valid SZ3 block, so a test can tamper it and feed it back.
std::vector<unsigned char> sz3ExtractInnerBuffer(const char * encoded)
{
    const size_t prefix = sz3StreamOffset();
    const auto * stream = reinterpret_cast<const unsigned char *>(encoded) + prefix;
    uint64_t cmp_data_size = 0;
    memcpy(&cmp_data_size, stream + 8, sizeof(cmp_data_size)); /// skip magic (4) + version (4)
    const unsigned char * payload = stream + SZ3_STREAM_HEADER_SIZE;

    SZ3::Lossless_zstd lossless;
    unsigned char * inner = nullptr;
    size_t inner_size = 0; /// 0 capacity means "allocate, no upper bound" for this trusted, test-built block
    lossless.decompress(payload, cmp_data_size, inner, inner_size);
    std::vector<unsigned char> result(inner, inner + inner_size);
    free(inner);
    return result;
}

/// Rebuilds an SZ3 block whose inner buffer is replaced by `inner`, reusing the trailing config blob and the
/// CH/float-width prefix of `encoded`. `ICompressionCodec::decompress` reads neither a checksum nor the
/// header's compressed-size field (it takes the size from its argument), so the prefix can be reused verbatim.
std::vector<char> sz3RebuildBlockWithInner(const char * encoded, UInt32 encoded_size, const std::vector<unsigned char> & inner)
{
    const size_t prefix = sz3StreamOffset();
    const auto * stream = reinterpret_cast<const unsigned char *>(encoded) + prefix;
    const size_t stream_size = encoded_size - prefix;
    uint64_t old_cmp_data_size = 0;
    memcpy(&old_cmp_data_size, stream + 8, sizeof(old_cmp_data_size));
    const unsigned char * config_blob = stream + SZ3_STREAM_HEADER_SIZE + old_cmp_data_size;
    const size_t config_blob_size = stream_size - SZ3_STREAM_HEADER_SIZE - old_cmp_data_size;

    SZ3::Lossless_zstd lossless;
    std::vector<unsigned char> payload(ZSTD_compressBound(inner.size()) + 64 + sizeof(size_t));
    const size_t new_cmp_data_size = lossless.compress(inner.data(), inner.size(), payload.data(), payload.size());

    std::vector<char> out;
    const auto * stream_chars = reinterpret_cast<const char *>(stream);
    out.insert(out.end(), encoded, encoded + prefix); /// CH header + float width (unchanged)
    out.insert(out.end(), stream_chars, stream_chars + 8); /// magic + version (unchanged)
    const auto * size_bytes = reinterpret_cast<const char *>(&new_cmp_data_size);
    out.insert(out.end(), size_bytes, size_bytes + 8); /// updated cmpDataSize
    const auto * payload_chars = reinterpret_cast<const char *>(payload.data());
    out.insert(out.end(), payload_chars, payload_chars + new_cmp_data_size);
    const auto * config_chars = reinterpret_cast<const char *>(config_blob);
    out.insert(out.end(), config_chars, config_chars + config_blob_size);
    return out;
}

}

TEST(SZ3Test, DecompressRejectsTamperedInterpolationDimensions)
{
    /// Regression for an out-of-bounds read/write in the SZ3 interpolation decompressor. `ALGO_INTERP` stores
    /// its own dimensions array inside the (untrusted) compressed payload, separate from the trusted
    /// `config.dims`. A crafted block can keep `config.num` equal to the trusted output size while declaring
    /// larger interpolation dimensions, which would make the decompressor iterate past the end of the output
    /// buffer (and past the decoded quantization vector). The decompressor must reject the mismatch first.
    auto codec = makeCodec("SZ3('ALGO_INTERP', 'ABS', 0.001)", make_intrusive<DataTypeFloat64>());

    /// A smooth, highly compressible ramp so the forced `ALGO_INTERP` is not downgraded to the plain lossless
    /// fallback (which happens for poorly compressible data); the config check below confirms the algorithm.
    constexpr size_t num_values = 8192;
    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = static_cast<double>(i) * 0.5;

    const char * source = reinterpret_cast<const char *>(values.data());
    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));

    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(source, source_size, encoded.data());
    encoded.resize(encoded_size);

    /// Confirm the block actually uses the interpolation algorithm (not the lossless fallback), otherwise the
    /// inner buffer would not begin with the interpolation dimensions this test tampers with.
    {
        SZ3::Config config;
        SZ_load_config(config, encoded.data() + sz3StreamOffset(), encoded_size - sz3StreamOffset());
        ASSERT_EQ(config.cmprAlgo, SZ3::ALGO_INTERP) << "Test setup expects a forced ALGO_INTERP block";
        ASSERT_EQ(config.num, num_values);
    }

    /// The interpolation decomposition writes its dimensions array first, so it occupies the leading
    /// `N * sizeof(size_t)` bytes (N == 2: {number of vectors, inner dimension}) of the inner buffer.
    std::vector<unsigned char> inner = sz3ExtractInnerBuffer(encoded.data());
    ASSERT_GE(inner.size(), 2 * sizeof(size_t));

    /// Inflate the first stored dimension so the product of the dimensions exceeds the trusted element count.
    const size_t oversized_dimension = num_values * 2;
    const size_t inner_dimension = 1;
    memcpy(inner.data(), &oversized_dimension, sizeof(oversized_dimension));
    memcpy(inner.data() + sizeof(oversized_dimension), &inner_dimension, sizeof(inner_dimension));

    std::vector<char> tampered = sz3RebuildBlockWithInner(encoded.data(), encoded_size, inner);

    PODArray<char> decoded(source_size);
    bool rejected_dimensions = false;
    try
    {
        codec->decompress(tampered.data(), static_cast<UInt32>(tampered.size()), decoded.data());
    }
    catch (const Exception & e)
    {
        rejected_dimensions = e.message().contains("stored dimensions do not match");
    }
    ASSERT_TRUE(rejected_dimensions)
        << "Decompression must reject tampered interpolation dimensions before any out-of-bounds access";
}

template <typename T>
void checkSZ3InterpolationHeaderField(
    size_t field_offset, T invalid_value, const char * field_name, size_t num_values = 8192, size_t vector_dimension = 32)
{
    auto codec = makeCodec("SZ3('ALGO_INTERP', 'ABS', 0.001)", make_intrusive<DataTypeFloat64>());
    codec->setAndCheckVectorDimension(vector_dimension);

    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = static_cast<double>(i) * 0.5;

    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));
    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(reinterpret_cast<const char *>(values.data()), source_size, encoded.data());
    encoded.resize(encoded_size);

    SZ3::Config config;
    SZ_load_config(config, encoded.data() + sz3StreamOffset(), encoded_size - sz3StreamOffset());
    ASSERT_EQ(config.cmprAlgo, SZ3::ALGO_INTERP);
    ASSERT_EQ(config.N, 2u);
    ASSERT_EQ(config.num, num_values);

    PODArray<char> decoded(source_size);
    ASSERT_EQ(codec->decompress(encoded.data(), encoded_size, decoded.data()), source_size);

    auto inner = sz3ExtractInnerBuffer(encoded.data());
    ASSERT_GE(inner.size(), field_offset + sizeof(T));
    memcpy(inner.data() + field_offset, &invalid_value, sizeof(T));
    auto tampered = sz3RebuildBlockWithInner(encoded.data(), encoded_size, inner);

    try
    {
        codec->decompress(tampered.data(), static_cast<UInt32>(tampered.size()), decoded.data());
        FAIL() << "Invalid " << field_name << " was accepted";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
        EXPECT_NE(e.message().find(field_name), std::string::npos) << e.message();
    }
}

constexpr size_t sz3BlocksizeOffset = 2 * sizeof(size_t);
constexpr size_t sz3InterpIdOffset = sz3BlocksizeOffset + sizeof(unsigned int);
constexpr size_t sz3DirectionIdOffset = sz3InterpIdOffset + sizeof(int);
constexpr size_t sz3AnchorStrideOffset = sz3DirectionIdOffset + sizeof(int);

TEST(SZ3Test, DecompressRejectsInvalidAnchorStride)
{
    checkSZ3InterpolationHeaderField(sz3AnchorStrideOffset, size_t{3}, "anchor_stride");
}

TEST(SZ3Test, DecompressRejectsZeroBlocksize)
{
    checkSZ3InterpolationHeaderField(sz3BlocksizeOffset, 0u, "blocksize");
}

TEST(SZ3Test, DecompressRejectsOddBlocksize)
{
    checkSZ3InterpolationHeaderField(sz3BlocksizeOffset, 3u, "blocksize");
}

TEST(SZ3Test, DecompressRejectsHugeEvenBlocksize)
{
    checkSZ3InterpolationHeaderField(sz3BlocksizeOffset, 1u << 31, "blocksize", 262144, 131072);
}

TEST(SZ3Test, DecompressRejectsNegativeInterpId)
{
    checkSZ3InterpolationHeaderField(sz3InterpIdOffset, -1, "interp_id");
}

TEST(SZ3Test, DecompressRejectsHighInterpId)
{
    checkSZ3InterpolationHeaderField(sz3InterpIdOffset, 2, "interp_id");
}

TEST(SZ3Test, DecompressRejectsNegativeDirectionSequenceId)
{
    checkSZ3InterpolationHeaderField(sz3DirectionIdOffset, -1, "direction_sequence_id");
}

TEST(SZ3Test, DecompressRejectsHighDirectionSequenceId)
{
    checkSZ3InterpolationHeaderField(sz3DirectionIdOffset, 2, "direction_sequence_id");
}

TEST(SZ3Test, DecompressAcceptsZeroAnchorStride)
{
    auto codec = makeCodec("SZ3('ALGO_INTERP', 'ABS', 0.001)", make_intrusive<DataTypeFloat64>());

    constexpr size_t num_values = 4096;
    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = static_cast<double>(i) * 0.5;

    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));
    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(reinterpret_cast<const char *>(values.data()), source_size, encoded.data());
    encoded.resize(encoded_size);

    SZ3::Config config;
    SZ_load_config(config, encoded.data() + sz3StreamOffset(), encoded_size - sz3StreamOffset());
    ASSERT_EQ(config.cmprAlgo, SZ3::ALGO_INTERP);
    ASSERT_EQ(config.N, 1u);
    ASSERT_EQ(config.num, num_values);

    auto inner = sz3ExtractInnerBuffer(encoded.data());
    constexpr size_t anchor_stride_offset = sizeof(size_t) + sizeof(unsigned int) + 2 * sizeof(int);
    ASSERT_GE(inner.size(), anchor_stride_offset + sizeof(size_t));
    size_t anchor_stride = 1;
    memcpy(&anchor_stride, inner.data() + anchor_stride_offset, sizeof(anchor_stride));
    ASSERT_EQ(anchor_stride, 0u);

    PODArray<char> decoded(source_size);
    EXPECT_EQ(codec->decompress(encoded.data(), encoded_size, decoded.data()), source_size);
}

TEST(SZ3Test, DecompressFreesScratchBufferOnTruncatedPayload)
{
    /// Regression for a memory leak (and a check that no parse step reads out of bounds) in the SZ3 generic
    /// decompression path. After the lossless layer allocates the internal scratch buffer, several parsing
    /// steps run on the (untrusted) decompressed payload and can throw (`decomposition.load`, `encoder.load`,
    /// the quantization-index count read/check, `encoder.decode`). The scratch buffer must be freed on every
    /// such path - verified here under ASan/LSan by truncating a valid inner buffer to many lengths and
    /// feeding each back, so the parser fails at different stages without leaking or crashing.
    auto codec = makeCodec("SZ3('ALGO_INTERP', 'ABS', 0.001)", make_intrusive<DataTypeFloat64>());

    constexpr size_t num_values = 8192;
    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = static_cast<double>(i) * 0.5;

    const char * source = reinterpret_cast<const char *>(values.data());
    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));

    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(source, source_size, encoded.data());
    encoded.resize(encoded_size);

    const std::vector<unsigned char> inner = sz3ExtractInnerBuffer(encoded.data());
    ASSERT_GE(inner.size(), 2 * sizeof(size_t));

    /// A 4-byte payload deterministically makes the very first parse step (reading the interpolation
    /// dimensions) read past the end of the scratch buffer; it must throw rather than crash, and the buffer
    /// must be freed on that path.
    {
        const std::vector<unsigned char> tiny(inner.begin(), inner.begin() + 4);
        std::vector<char> block = sz3RebuildBlockWithInner(encoded.data(), encoded_size, tiny);
        PODArray<char> decoded(source_size);
        ASSERT_THROW(
            codec->decompress(block.data(), static_cast<UInt32>(block.size()), decoded.data()), Exception);
    }

    /// Sweep truncation lengths so the parser fails at different stages; each must throw without leaking.
    bool saw_rejection = false;
    const size_t step = std::max<size_t>(1, inner.size() / 50);
    for (size_t len = 0; len < inner.size(); len += step)
    {
        const std::vector<unsigned char> truncated(inner.begin(), inner.begin() + len);
        std::vector<char> block = sz3RebuildBlockWithInner(encoded.data(), encoded_size, truncated);
        PODArray<char> decoded(source_size);
        try
        {
            codec->decompress(block.data(), static_cast<UInt32>(block.size()), decoded.data());
        }
        catch (const Exception &)
        {
            saw_rejection = true; /// expected: a truncated payload can not be fully parsed
        }
    }
    ASSERT_TRUE(saw_rejection) << "A truncated SZ3 payload must be rejected, not silently accepted";
}

TEST(SZ3Test, LorenzoRegSerializesAndDecodesRegressionCoefficients)
{
    /// Companion to the SQL test 04604_sz3_codec_lorenzo_reg: a positive signal that this data shape really
    /// exercises the `ALGO_LORENZO_REG` loaders whose `remaining_length` accounting was fixed
    /// (`RegressionPredictor::load` and `ComposedPredictor::load` decrement it by the bytes the Huffman
    /// `decode` consumed, not by the uncompressed index count). A plain round trip could silently pass
    /// through the bit-exact `ALGO_LOSSLESS` fallback, or through a lossy block in which no block selected
    /// the regression predictor, and then a regression in the fixed loaders would go unnoticed.
    auto codec = makeCodec("SZ3('ALGO_LORENZO_REG', 'ABS', 0.01)", make_intrusive<DataTypeFloat64>());

    /// The same data shape as the SQL test: a smooth signal with a linear trend, so the per-block predictor
    /// selection picks the regression predictor for the blocks.
    constexpr size_t num_values = 8192;
    std::vector<Float64> values(num_values);
    for (size_t i = 0; i < num_values; ++i)
        values[i] = static_cast<double>(i) * 0.5 + std::sin(static_cast<double>(i) * 0.1);

    const char * source = reinterpret_cast<const char *>(values.data());
    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));

    PODArray<char> encoded(codec->getCompressedReserveSize(source_size));
    const UInt32 encoded_size = codec->compress(source, source_size, encoded.data());
    encoded.resize(encoded_size);

    /// The stored config must keep ALGO_LORENZO_REG: SZ3 rewrites `cmprAlgo` to ALGO_LOSSLESS when the
    /// lossy result does not win over plain zstd, and that path would never reach the fixed loaders.
    {
        SZ3::Config config;
        SZ_load_config(config, encoded.data() + sz3StreamOffset(), encoded_size - sz3StreamOffset());
        ASSERT_EQ(config.cmprAlgo, SZ3::ALGO_LORENZO_REG) << "Test setup expects an ALGO_LORENZO_REG block";
        ASSERT_EQ(config.num, num_values);
    }

    /// The regression-coefficient stream must be non-empty. Its element count is the first field of the
    /// inner buffer: `BlockwiseDecomposition::save` writes the Lorenzo fallback predictor (nothing), then
    /// `ComposedPredictor::save` writes each sub-predictor - the Lorenzo predictor (nothing), then the
    /// regression predictor, which starts with the count of its quantized coefficients. A zero count would
    /// mean no block selected the regression predictor, and `RegressionPredictor::load` would never run
    /// the fixed decode.
    {
        const std::vector<unsigned char> inner = sz3ExtractInnerBuffer(encoded.data());
        ASSERT_GE(inner.size(), sizeof(size_t));
        size_t coeff_count = 0;
        memcpy(&coeff_count, inner.data(), sizeof(coeff_count));
        ASSERT_GT(coeff_count, 0u) << "Expected at least one regression-predicted block";
        /// Every regression-predicted 1-D block stores two quantized coefficients (slope and intercept).
        ASSERT_EQ(coeff_count % 2, 0u);
    }

    /// Decompression must decode those coefficients. Before the fix, `RegressionPredictor::load`
    /// understated `remaining_length` (the uncompressed coefficient count overshoots the Huffman-compressed
    /// stream size), so the following `encoder.load` rejected the block with "SZ3 Huffman: encoded length
    /// exceeds compressed buffer" (CORRUPTED_DATA) and the data was unreadable. The round trip must also be
    /// lossy - within the ABS bound but not bit-exact - proving the quantizer path produced the block.
    PODArray<char> decoded(source_size);
    const UInt32 decoded_size = codec->decompress(encoded.data(), encoded_size, decoded.data());
    ASSERT_EQ(decoded_size, source_size);
    const auto * decoded_values = reinterpret_cast<const Float64 *>(decoded.data());
    Float64 max_error = 0.0;
    size_t changed = 0;
    for (size_t i = 0; i < num_values; ++i)
    {
        max_error = std::max(max_error, std::fabs(values[i] - decoded_values[i]));
        changed += (values[i] != decoded_values[i]) ? 1 : 0;
    }
    ASSERT_LE(max_error, 0.011);
    ASSERT_GT(changed, 0u) << "Expected a lossy round trip; a bit-exact result means the lossless fallback was used";
}
#endif

/// Expects getCompressionCodecForFile to reject the block with the given error code.
void expectRejectedBlock(ReadBuffer & in, int expected_code, bool skip_to_next_block = true)
{
    UInt32 size_compressed = 0;
    UInt32 size_decompressed = 0;
    try
    {
        getCompressionCodecForFile(in, size_compressed, size_decompressed, skip_to_next_block);
        FAIL() << "Expected exception with code " << expected_code;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), expected_code);
    }
}

TEST(GetCompressionCodecForFileTest, ThrowsOnCompressedSizeBelowHeader)
{
    /// size_compressed (5) is below the 9-byte block header: must throw CORRUPTED_DATA.
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x82, /// LZ4 method byte
        0x05, 0x00, 0x00, 0x00, /// size_compressed = 5
        0x01, 0x00, 0x00, 0x00, /// size_decompressed = 1
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::CORRUPTED_DATA);
}

TEST(GetCompressionCodecForFileTest, ThrowsOnCorruptSizeEvenWithoutSkip)
{
    /// Pin that the size checks run regardless of the flag.
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x82, /// LZ4 method byte
        0x05, 0x00, 0x00, 0x00, /// size_compressed = 5
        0x01, 0x00, 0x00, 0x00, /// size_decompressed = 1
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::CORRUPTED_DATA, /*skip_to_next_block=*/false);
}

TEST(GetCompressionCodecForFileTest, ThrowsOnCompressedSizeAboveLimit)
{
    /// size_compressed (2 GiB) is above DBMS_MAX_COMPRESSED_SIZE (512 MiB): must throw TOO_LARGE_SIZE_COMPRESSED.
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x82, /// LZ4 method byte
        0x00, 0x00, 0x00, 0x80, /// size_compressed = 2 GiB
        0x01, 0x00, 0x00, 0x00, /// size_decompressed = 1
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::TOO_LARGE_SIZE_COMPRESSED);
}

TEST(GetCompressionCodecForFileTest, ThrowsOnZeroDecompressedSize)
{
    /// Decompression rejects blocks with decompressed size 0, so identification must too.
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x82, /// LZ4 method byte
        0x0D, 0x00, 0x00, 0x00, /// size_compressed = 13 (valid)
        0x00, 0x00, 0x00, 0x00, /// size_decompressed = 0
        0x01, 0x02, 0x03, 0x04, /// payload, so unguarded code would identify the codec successfully
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::CORRUPTED_DATA);
}

TEST(GetCompressionCodecForFileTest, ThrowsOnMultipleSizeBelowConsumed)
{
    /// Multiple block whose declared size_compressed (10) is below the chain bytes consumed (9B header + 1B count + 2 method bytes).
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x91, /// Multiple method byte
        0x0A, 0x00, 0x00, 0x00, /// size_compressed = 10
        0x01, 0x00, 0x00, 0x00, /// size_decompressed = 1
        0x02, /// 2 codecs
        0x82, 0x82, /// two LZ4 method bytes (valid, so codec construction succeeds)
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::CORRUPTED_DATA);
}

TEST(GetCompressionCodecForFileTest, DoesNotOverreadMultipleCountByteWhenSizeEqualsHeader)
{
    constexpr unsigned char block[] = {
        0,    0,    0,    0,    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, /// 16-byte checksum (ignored)
        0x91, /// Multiple method byte
        0x09, 0x00, 0x00, 0x00, /// size_compressed = 9 (== header size, so no payload follows)
        0x01, 0x00, 0x00, 0x00, /// size_decompressed = 1
        0x01, /// count byte: belongs to the next block, must NOT be read
        0x82, /// padding, so an (incorrect) read of the count byte would find real data
    };

    ReadBufferFromMemory in(reinterpret_cast<const char *>(block), std::size(block));
    expectRejectedBlock(in, ErrorCodes::CORRUPTED_DATA);
    /// The count byte at offset 25 must not have been consumed.
    EXPECT_EQ(in.count(), 16u + ICompressionCodec::getHeaderSize());
}

auto ALPSequentialGenerator = []<typename T>(T base = T{0}, T exception = T{0}, double exception_probability = 0, int decimals = 2)
{
    std::default_random_engine random_engine(17); /// NOLINT
    std::uniform_real_distribution<> random_distribution(0.0, 1.0);

    return [=](auto i) mutable
    {
        auto random_value = random_distribution(random_engine);
        if (random_value < exception_probability)
            return exception;

        T trend_k = static_cast<T>(0.1);
        T trend = base + trend_k * static_cast<T>(i);
        T oscillation = std::sin(trend);
        T round_factor = std::pow(T{10}, static_cast<T>(decimals));

        T value = trend + oscillation;
        value = std::ceil(value * round_factor) / round_factor;

        return value;
    };
};

INSTANTIATE_TEST_SUITE_P(ALPSequentialF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.3),
            Codec("ALP(RD)", 0.93),
            Codec("ALP(AUTO)", 0.3)
        ),
        ::testing::Values(
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 1024),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 2048),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 2560),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(-50.0)), 0, 2048),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(-5000.0)), 0, 2048)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPRDSequentialF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(RD)", 0.88),
            Codec("ALP(AUTO)", 0.88) // AUTO will fall back to RD, STD would produce ratio slightly more than 1.0
        ),
        ::testing::Values(
            generateSeq<Float64>(G(RandomGenerator<Float64>(42, std::numbers::e_v<Float64>, 2 * std::numbers::e_v<Float64>)), 0, 1024),
            generateSeq<Float64>(G(RandomGenerator<Float64>(42, std::numbers::e_v<Float64>, 2 * std::numbers::e_v<Float64>)), 0, 2048),
            generateSeq<Float64>(G(RandomGenerator<Float64>(42, std::numbers::e_v<Float64>, 2 * std::numbers::e_v<Float64>)), 0, 2816)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPSequentialF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.8),
            Codec("ALP(RD)", 0.9),
            Codec("ALP(AUTO)", 0.8)
        ),
        ::testing::Values(
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 1024),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 2048),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 2560),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(-50.0)), 0, 2048),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(-5000.0)), 0, 2048)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPRDSequentialF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(RD)", 0.87),
            Codec("ALP(AUTO)", 0.87) // AUTO will fall back to RD, STD would produce ratio slightly more than 1.0
        ),
        ::testing::Values(
            generateSeq<Float32>(G(RandomGenerator<Float32>(42, std::numbers::e_v<Float32>, 2 * std::numbers::e_v<Float32>)), 0, 1024),
            generateSeq<Float32>(G(RandomGenerator<Float32>(42, std::numbers::e_v<Float32>, 2 * std::numbers::e_v<Float32>)), 0, 2048),
            generateSeq<Float32>(G(RandomGenerator<Float32>(42, std::numbers::e_v<Float32>, 2 * std::numbers::e_v<Float32>)), 0, 2816)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPPyramidOfSequences,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)"),
            Codec("ALP(RD)")
        ),
        ::testing::ValuesIn(
              generatePyramidOfSequences<Float64>(2050, G(ALPSequentialGenerator.template operator()<Float64>()))
            + generatePyramidOfSequences<Float32>(2050, G(ALPSequentialGenerator.template operator()<Float32>()))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPLongSequencesF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.3),
            Codec("ALP(RD)", 0.93)
        ),
        ::testing::Values(
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 65536),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 66000),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>()), 0, 150000)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPLongSequencesF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.9),
            Codec("ALP(RD)", 0.9)
        ),
        ::testing::Values(
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 65536),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 66000),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>()), 0, 150000)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPHighPrecissionFloatsF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.5),
            Codec("ALP(RD)", 0.9)
        ),
        ::testing::Values(
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, 0, 0, 4)), 0, 2048),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, 0, 0, 6)), 0, 2048)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPHighPrecissionFloatsF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(
            Codec("ALP(STD)", 0.999),
            Codec("ALP(RD)", 0.86)
        ),
        ::testing::Values(
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, 0, 0, 4)), 0, 2048),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, 0, 0, 6)), 0, 2048)
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPSpecialFloatsF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 0.4)),
        ::testing::Values(
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::infinity(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, -std::numeric_limits<Float64>::infinity(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::quiet_NaN(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::signaling_NaN(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::bit_cast<Float64>(0x8000000000000000ULL), 0.1))), // negative zero
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::max(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::min(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::denorm_min(), 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, 9223372036854773760.0, 0.1))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, -9223372036854773760.0, 0.1)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPSpecialFloatsF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 0.9)),
        ::testing::Values(
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::infinity(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, -std::numeric_limits<Float32>::infinity(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::quiet_NaN(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::signaling_NaN(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::bit_cast<Float32>(0x80000000U), 0.1))), // negative zero
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::max(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::min(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::denorm_min(), 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, 9223371487098961920.0f, 0.1))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, -9223371487098961920.0f, 0.1)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPManyExceptionsF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 0.99)),
        ::testing::Values(
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::quiet_NaN(), 0.4))),
            generateSeq<Float64>(G(ALPSequentialGenerator.template operator()<Float64>(0, std::numeric_limits<Float64>::quiet_NaN(), 0.6)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPManyExceptionsF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 1.01)),
        ::testing::Values(
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::quiet_NaN(), 0.4))),
            generateSeq<Float32>(G(ALPSequentialGenerator.template operator()<Float32>(0, std::numeric_limits<Float32>::quiet_NaN(), 0.6)))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPExceptionsOnly,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 1.01)),
        ::testing::Values(
            generateSeq<Float64>(G([](auto) { return std::numeric_limits<Float64>::quiet_NaN(); })),
            generateSeq<Float32>(G([](auto) { return std::numeric_limits<Float32>::quiet_NaN(); })),
            generateSeq<Float64>(G([](auto) { return std::numbers::pi_v<Float64>; })),
            generateSeq<Float32>(G([](auto) { return std::numbers::pi_v<Float32>; }))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPSameValuesF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 0.1)),
        ::testing::Values(
            generateSeq<Float64>(G([](auto) { return 2.2; })),
            generateSeq<Float64>(G([](auto) { return -2.2; })),
            generateSeq<Float64>(G([](auto) { return 0.0; }))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPSameValuesF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(STD)", 0.1)),
        ::testing::Values(
            generateSeq<Float32>(G([](auto) { return 2.2f; })),
            generateSeq<Float32>(G([](auto) { return -2.2f; })),
            generateSeq<Float32>(G([](auto) { return 0.0f; }))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPRDSameValuesF64,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(RD)", 0.77)),
        ::testing::Values(
            generateSeq<Float64>(G([](auto) { return std::numbers::pi_v<Float64>; }))
        )
    )
);

INSTANTIATE_TEST_SUITE_P(ALPRDSameValuesF32,
    CodecTest,
    ::testing::Combine(
        ::testing::Values(Codec("ALP(RD)", 0.52)),
        ::testing::Values(
            generateSeq<Float32>(G([](auto) { return std::numbers::pi_v<Float32>; }))
        )
    )
);

class ALPTest : public ::testing::Test
{
protected:
    static std::vector<UInt8> constructSourceWithHeader(const std::vector<UInt8> & source, UInt32 dest_size)
    {
        UInt32 source_size = static_cast<UInt32>(source.size());

        std::vector<UInt8> data = {
            // General codec header
            static_cast<UInt8>(CompressionMethodByte::ALP), // method byte
            static_cast<UInt8>(source_size & 0xFF),         // compressed size (byte 0)
            static_cast<UInt8>((source_size >> 8) & 0xFF),  // compressed size (byte 1)
            static_cast<UInt8>((source_size >> 16) & 0xFF), // compressed size (byte 2)
            static_cast<UInt8>((source_size >> 24) & 0xFF), // compressed size (byte 3)
            static_cast<UInt8>(dest_size & 0xFF),           // decompressed size (byte 0)
            static_cast<UInt8>((dest_size >> 8) & 0xFF),    // decompressed size (byte 1)
            static_cast<UInt8>((dest_size >> 16) & 0xFF),   // decompressed size (byte 2)
            static_cast<UInt8>((dest_size >> 24) & 0xFF),   // decompressed size (byte 3)
        };
        data.append_range(source);

        return data;
    }

    template <typename T = DataTypeFloat64>
    static auto verifyDecompressExpectedException(const std::vector<UInt8> & source, const std::string & expectedMessage, UInt32 dest_size = 8192)
    {
        try
        {
            std::vector<UInt8> source_with_header = constructSourceWithHeader(source, dest_size);
            auto codec = makeCodec("ALP(STD)", make_intrusive<T>());
            std::vector<char> dest(dest_size);

            codec->decompress(reinterpret_cast<const char *>(source_with_header.data()), static_cast<UInt32>(source_with_header.size()), dest.data());

            FAIL() << "Expected Exception with message: " << expectedMessage;
        }
        catch (const Exception& e)
        {
            EXPECT_EQ(expectedMessage, e.message());
        }
    }
};

TEST_F(ALPTest, SupportedFloatTypes)
{
    DataTypes supported_types = {
        make_intrusive<DataTypeFloat32>(),
        make_intrusive<DataTypeFloat64>()
    };

    for (const auto & type : supported_types)
        ASSERT_NO_THROW(makeCodec("ALP(STD)", type)) << "ALP codec should accept " << type->getName();
}

TEST_F(ALPTest, UnsupportedFloatTypes)
{
    DataTypes unsupported_types = {
        make_intrusive<DataTypeUInt32>(),
        make_intrusive<DataTypeInt32>(),
        make_intrusive<DataTypeUInt64>(),
        make_intrusive<DataTypeInt64>(),
        make_intrusive<DataTypeBFloat16>()
    };

    for (const auto & type : unsupported_types)
        ASSERT_THROW(makeCodec("ALP(STD)", type), Exception) << "ALP codec should reject " << type->getName();
}

TEST_F(ALPTest, CompressProducesCorrectHeader)
{
    const std::vector<std::tuple<std::string, DataTypePtr, UInt8, UInt8>> test_cases = {
        {"ALP(STD)", make_intrusive<DataTypeFloat64>(), 0x01, 0x08},
        {"ALP(STD)", make_intrusive<DataTypeFloat32>(), 0x01, 0x04},
        {"ALP(RD)", make_intrusive<DataTypeFloat64>(), 0x11, 0x08},
        {"ALP(RD)", make_intrusive<DataTypeFloat32>(), 0x11, 0x04}
    };

    for (const auto & [codec_name, data_type, expected_meta_byte, expected_float_width] : test_cases)
    {
        auto codec = makeCodec(codec_name, data_type);

        Memory<> source_memory;
        source_memory.resize(data_type->getSizeOfValueInMemory());
        for (size_t i = 0; i < source_memory.size(); ++i)
            source_memory.data()[i] = char {0};

        Memory<> compressed_memory;
        UInt32 compressed_size = static_cast<UInt32>(data_type->getSizeOfValueInMemory());
        compressed_memory.resize(ICompressionCodec::getHeaderSize() + codec->getCompressedReserveSize(compressed_size));

        codec->compress(source_memory.data(), static_cast<UInt32>(source_memory.size()), compressed_memory.data());

        ASSERT_EQ(compressed_memory[ICompressionCodec::getHeaderSize()], expected_meta_byte) << "for codec " << codec_name << " and data type " << data_type->getName();
        ASSERT_EQ(compressed_memory[ICompressionCodec::getHeaderSize() + 1], expected_float_width) << "for codec " << codec_name << " and data type " << data_type->getName();
    }
}

UInt8 alpAutoFloat64MetaByte(const std::vector<Float64> & values)
{
    auto codec = makeCodec("ALP(AUTO)", make_intrusive<DataTypeFloat64>());

    const UInt32 source_size = static_cast<UInt32>(values.size() * sizeof(Float64));

    Memory<> compressed_memory;
    compressed_memory.resize(ICompressionCodec::getHeaderSize() + codec->getCompressedReserveSize(source_size));

    codec->compress(reinterpret_cast<const char *>(values.data()), source_size, compressed_memory.data());

    return static_cast<UInt8>(compressed_memory[ICompressionCodec::getHeaderSize()]);
}

TEST_F(ALPTest, AutoVariantGlobalSamplingCoversWholeStream)
{
    /// With 257-511 values the presampling windows used to cluster at the head of the stream.
    /// The head is STD-hostile and the tail decimal-friendly, so STD wins only if the tail is sampled.
    std::vector<Float64> values(300);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = i < 128 ? std::sin(static_cast<Float64>(i + 1)) * 1e6 : static_cast<Float64>(i) * 0.1;

    ASSERT_EQ(alpAutoFloat64MetaByte(values), 0x01); // STD
}

TEST_F(ALPTest, AutoVariantThresholdIsSampleLengthIndependent)
{
    /// All values are STD-hostile, but the unscaled estimate of the 8-value tail sample used to stay below the full-sample threshold and forced STD.
    std::vector<Float64> values(40);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = std::sin(static_cast<Float64>(i + 1)) * 1e6;

    ASSERT_EQ(alpAutoFloat64MetaByte(values), 0x11); // RD
}

TEST_F(ALPTest, DecompressMalformedInputWithTruncatedHeader)
{
    const std::vector<UInt8> source = {
        0x01, // meta byte (version=1, variant=STD)
        0x08  // float width
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, data has wrong header");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidFloatWidth)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x01,       // float width (invalid, should be 4 or 8)
        0x00, 0x04  // block float count
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, unsupported float width 1");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidBlockFloatCount)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x08  // block float count equal to 2048 (invalid, should be 1024)
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, supported block float count is 1024, got 2048");
}

TEST_F(ALPTest, DecompressMalformedInputWithTruncatedBlockHeader)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x02,       // exponent
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, incomplete block header (encoded)");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidExponent)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x7F,       // exponent
        0x00,       // fraction
        0x00, 0x00, // exception count = 0
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, invalid exponent value: 127, max allowed: 18");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidFraction)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x00,       // exponent
        0x7F,       // fraction
        0x00, 0x00, // exception count = 0
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, invalid fraction value: 127, max allowed: 18");
}

TEST_F(ALPTest, DecompressMalformedInputWithTruncatedBlockData)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x02,       // exponent
        0x00,       // fraction
        0x00, 0x00, // exception count = 0
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        // Bitpacked data (incomplete)
        0xFF, 0xFF, 0xFF, 0xFF // only 2 bytes instead of 128 bytes
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, incomplete block payload, available size: 4, bit-width: 1, exceptions: 0");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidExceptionsCount)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x02,       // exponent
        0x00,       // fraction
        0x01, 0x00, // exception count = 1
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        // Bitpacked data (128 bytes for 1024 values with 1 bit each)
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        // No exceptions data, expected 1 exception
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, incomplete block payload, available size: 128, bit-width: 1, exceptions: 1");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidExceptionIndex)
{
    const std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x02,       // exponent
        0x00,       // fraction
        0x01, 0x00, // exception count = 1
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        // Bitpacked data (128 bytes for 1024 values with 1 bit each)
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        // Exception indices (invalid index 1025)
        0x00, 0x04,                                     // exception index (1024 bigger than max allowed index 1023)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00  // exception value
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, invalid exception index, index: 1024, float count: 1024");
}

TEST_F(ALPTest, DecompressMalformedInputWithTrailingBytesAfterValidPayload)
{
    std::vector<UInt8> source = {
        0x01,       // meta byte (version=1, variant=STD)
        0x08,       // float width
        0x00, 0x04, // block float count
        0x02,       // exponent
        0x00,       // fraction
        0x00, 0x00, // exception count = 0
        0x01,       // bits = 1
        // FOR base (8 bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00
    };
    // Bitpacked data (128 bytes for 1024 values with 1 bit each)
    source.resize(source.size() + 128, 0xFF);

    // Append trailing bytes after valid payload
    const std::vector<UInt8> trailing_bytes = {0xDE, 0xAD, 0xBE, 0xEF};
    source.insert(source.end(), trailing_bytes.begin(), trailing_bytes.end());

    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, stream size mismatch");
}

TEST_F(ALPTest, DecompressMalformedInputWithInvalidReservedBitsInMetaByte)
{
    const std::vector<UInt8> source = {
        0x21,       // meta byte with invalid reserved bits
        0x08,       // float width (Float64)
        0x00, 0x04  // block float count = 1024
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP-encoded data, invalid meta byte with reserved bits set: 33");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithTruncatedRDHeader)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04  // block float count = 1024
        // RD header is missing entirely
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, incomplete RD header");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidLeftBitWidthZero)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header
        0x00,       // left_bits = 0 (invalid, must be 1–16)
        0x01        // dict_size = 1
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid left bit-width: 0, allowed: 1-16");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidLeftBitWidthTooLarge)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header
        0x11,       // left_bits = 17 (invalid, max 16)
        0x01        // dict_size = 1
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid left bit-width: 17, allowed: 1-16");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidDictionarySizeZero)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header
        0x01,       // left_bits = 1
        0x00        // dict_size = 0 (invalid, must be 1–8)
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid dictionary size: 0");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidDictionarySizeGreaterThanAllowed)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header
        0x01,       // left_bits = 1
        0x09        // dict_size = 9 (invalid, max 8)
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid dictionary size: 9, max allowed: 8");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidDictionaryEntryGreaterThanAllowed)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header
        0x01,       // left_bits = 1
        0x01,       // dict_size = 1
        0x02, 0x00  // dictionary entry = 2 (invalid, max allowed: 1)
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid dictionary value: 2, limit: 1");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithTruncatedBlockData)
{
    const std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header: left_bits=1, dict_size=1, one dictionary entry
        0x01,       // left_bits = 1
        0x01,       // dict_size = 1
        0x00, 0x00, // dictionary entry
        // Block: exception count = 0, but missing bitpacked data
        0x00, 0x00, // exception count = 0
        // Only 4 bytes of right data (need 8064)
        0xFF, 0xFF, 0xFF, 0xFF
    };
    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, incomplete block payload, available size: 4, left bit-width: 1, dictionary size: 1, exceptions: 0");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidExceptionsCount)
{
    std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header: left_bits=1, dict_size=1, one dictionary entry
        0x01,       // left_bits = 1
        0x01,       // dict_size = 1
        0x00, 0x00, // dictionary entry
        // Block: exception count = 1
        0x01, 0x00  // exception count = 1
    };
    // Append 8064 zero bytes for bitpacked right data (bitpacked left is 0 bytes for dict_size=1)
    source.resize(source.size() + 8064, 0x00);

    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, incomplete block payload, available size: 8064, left bit-width: 1, dictionary size: 1, exceptions: 1");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidDictionaryIndex)
{
    std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header: left_bits=1, dict_size=3, three dictionary entries
        0x02,       // left_bits = 2
        0x03,       // dict_size = 3
        0x00, 0x00, // dict entry 0
        0x01, 0x00, // dict entry 1
        0x02, 0x00, // dict entry 2
        // Block: exception count = 0
        0x00, 0x00  // exception count = 0
    };
    // Append 256 bytes of 0xFF for bitpacked left (all indices decode to 3, invalid for dict_size=3)
    source.resize(source.size() + 256, 0xFF);
    // Append 8064 zero bytes for bitpacked right
    source.resize(source.size() + 8064, 0x00);

    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid dictionary index: 3, dict size: 3");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithInvalidExceptionIndex)
{
    std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header: left_bits=1, dict_size=1, one dictionary entry
        0x01,       // left_bits = 1
        0x01,       // dict_size = 1
        0x00, 0x00, // dictionary entry
        // Block: exception count = 1
        0x01, 0x00  // exception count = 1
    };
    // Append 8064 zero bytes for bitpacked right (bitpacked left is 0 bytes for dict_size=1)
    source.resize(source.size() + 8064, 0x00);
    // Exception: index=1024 (0x0400 LE) + 8 bytes value
    const std::vector<UInt8> exception_data = {
        0x00, 0x04,                                     // exception index 1024 (invalid, >= float_count)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00  // exception value
    };
    source.insert(source.end(), exception_data.begin(), exception_data.end());

    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, invalid exception index, index: 1024, float count: 1024");
}

TEST_F(ALPTest, DecompressMalformedInputRDWithTrailingBytesAfterValidPayload)
{
    std::vector<UInt8> source = {
        0x11,       // meta byte (version=1, variant=RD)
        0x08,       // float width (Float64)
        0x00, 0x04, // block float count = 1024
        // RD header: left_bits=1, dict_size=1, one dictionary entry
        0x01,       // left_bits = 1
        0x01,       // dict_size = 1
        0x00, 0x00, // dictionary entry
        // Block: exception count = 0
        0x00, 0x00  // exception count = 0
    };
    // Append 8064 zero bytes for bitpacked right (bitpacked left is 0 bytes for dict_size=1)
    source.resize(source.size() + 8064, 0x00);

    // Append trailing bytes after valid payload
    const std::vector<UInt8> trailing_bytes = {0xDE, 0xAD, 0xBE, 0xEF};
    source.insert(source.end(), trailing_bytes.begin(), trailing_bytes.end());

    verifyDecompressExpectedException(source, "Cannot decompress ALP(RD)-encoded data, stream size mismatch");
}

class WallabyTest : public ::testing::Test
{
protected:
    static CompressionCodecPtr codecFor(size_t float_width)
    {
        if (float_width == sizeof(Float32))
            return makeCodec("Wallaby", make_intrusive<DataTypeFloat32>());
        return makeCodec("Wallaby", make_intrusive<DataTypeFloat64>());
    }

    /// Compresses the values (plus optional trailing bytes that do not form a whole value) with the codec,
    /// checks the bit-exact round trip and returns the compressed block including the generic header.
    template <typename FloatType>
    static std::vector<char> compressAndCheck(const std::vector<FloatType> & values, size_t trailing_bytes = 0)
    {
        auto codec = codecFor(sizeof(FloatType));
        std::vector<char> source(values.size() * sizeof(FloatType) + trailing_bytes);
        /// The codec works on the serialized little-endian stream on every host.
        for (size_t i = 0; i < values.size(); ++i)
            unalignedStoreLittleEndian<FloatType>(source.data() + i * sizeof(FloatType), values[i]);
        for (size_t i = 0; i < trailing_bytes; ++i)
            source[values.size() * sizeof(FloatType) + i] = static_cast<char>(0xA0 + i);
        const UInt32 source_size = static_cast<UInt32>(source.size());

        std::vector<char> compressed(codec->getCompressedReserveSize(source_size));
        const UInt32 compressed_size = codec->compress(source.data(), source_size, compressed.data());
        EXPECT_LE(compressed_size, compressed.size());
        compressed.resize(compressed_size);

        /// Exactly sized buffers: an access outside of them is visible to the sanitizers.
        std::vector<char> decompressed(source.size());
        const UInt32 decompressed_size = codec->decompress(compressed.data(), compressed_size, decompressed.data());
        EXPECT_EQ(decompressed_size, source_size);
        EXPECT_TRUE(source == decompressed) << "The round trip is not bit-exact for " << values.size() << " values";
        return compressed;
    }

    /// Decompresses a possibly malformed block. Returns true if it throws; any outcome but a crash or
    /// an out-of-bounds access is acceptable for a block that is not truncated.
    static bool decompressThrows(const std::vector<char> & compressed, UInt32 uncompressed_size)
    {
        auto codec = codecFor(sizeof(Float64));
        std::vector<char> decompressed(uncompressed_size);
        try
        {
            codec->decompress(compressed.data(), static_cast<UInt32>(compressed.size()), decompressed.data());
        }
        catch (const Exception &)
        {
            return true;
        }
        return false;
    }

    static UInt32 uncompressedSizeOf(const std::vector<char> & compressed)
    {
        return unalignedLoadLittleEndian<UInt32>(compressed.data() + 5);
    }

    /// The bytes of a series of values made by the generator, plus optional trailing bytes.
    template <typename FloatType, typename Generator>
    static std::vector<char> seriesBytes(size_t count, Generator && generator, size_t trailing_bytes = 0)
    {
        std::vector<char> bytes(count * sizeof(FloatType) + trailing_bytes);
        for (size_t i = 0; i < count; ++i)
        {
            const FloatType value = static_cast<FloatType>(generator(i));
            unalignedStoreLittleEndian<FloatType>(bytes.data() + i * sizeof(FloatType), value);
        }
        for (size_t i = 0; i < trailing_bytes; ++i)
            bytes[count * sizeof(FloatType) + i] = static_cast<char>(0xA0 + i);
        return bytes;
    }

    template <typename FloatType>
    static FloatType fromBits(UInt64 bits)
    {
        if constexpr (sizeof(FloatType) == 4)
            return std::bit_cast<FloatType>(static_cast<UInt32>(bits));
        else
            return std::bit_cast<FloatType>(bits);
    }

    /// Series of different nature: every front-end, predictor and kind of token gets exercised.
    template <typename FloatType>
    static std::vector<std::vector<FloatType>> series(size_t size)
    {
        std::vector<std::vector<FloatType>> res;
        std::mt19937_64 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
        auto add = [&](auto && generator)
        {
            std::vector<FloatType> values(size);
            for (size_t i = 0; i < size; ++i)
                values[i] = static_cast<FloatType>(generator(i));
            res.push_back(std::move(values));
        };
        add([](size_t) { return 42.5; });                                                            /// constant
        add([&](size_t) { return static_cast<Float64>(rng() % 100000) / 100; });                     /// decimals
        add([&](size_t i) { return std::round(5000 + 1000 * std::sin(static_cast<Float64>(i) / 50) + static_cast<Float64>(rng() % 100)) / 100; }); /// smooth decimals
        add([&](size_t) { return static_cast<Float64>(rng() % 60000) / 6000; });                     /// averages: a rational grid
        add([&](size_t) { return static_cast<Float64>(rng() % 100000) * 0.1; });                     /// decimals made by a multiplication
        add([&](size_t i) { return static_cast<Float64>(1700000000000 + i * 1000); });              /// integers with a common factor
        add([&](size_t i) { return std::sin(static_cast<Float64>(i) / 300); });                      /// smooth, full precision
        add([&](size_t) { return std::bit_cast<Float64>(rng()); });                                  /// random bits
        add([&](size_t i) { return static_cast<Float64>((i / 700) % 5); });                          /// long runs
        add([&](size_t) { return rng() % 50 == 0 ? static_cast<Float64>(rng() % 1000) / 10 : 0.0; }); /// sparse
        add([&](size_t) { return static_cast<Float64>(rng() % 300) / 8; });                          /// few distinct binary fractions
        add([&](size_t) { return static_cast<Float64>(static_cast<Int64>(rng() % 2000001) - 1000000) / 1000; }); /// both signs
        return res;
    }
};

TEST_F(WallabyTest, RoundTripOfSeries)
{
    for (size_t size : {1, 2, 3, 100, 1000, 8192, 16384})
    {
        for (const auto & values : series<Float64>(size))
            compressAndCheck(values);
        for (const auto & values : series<Float32>(size))
            compressAndCheck(values);
    }
}

TEST_F(WallabyTest, RoundTripOfSizesAndTails)
{
    /// Around the chunk size, with the trailing bytes of an incomplete value.
    for (size_t size : {0, 1, 5, 16383, 16384, 16385, 32768, 40000})
    {
        for (size_t tail : {0, 1, 3, 7})
        {
            /// An empty block is never written, and the generic part of a codec refuses to decompress it.
            if (size == 0 && tail == 0)
                continue;
            std::vector<Float64> values64(size);
            std::vector<Float32> values32(size);
            for (size_t i = 0; i < size; ++i)
            {
                values64[i] = static_cast<Float64>(i % 1000) / 100;
                values32[i] = static_cast<Float32>(i % 1000) / 100;
            }
            compressAndCheck(values64, tail);
            compressAndCheck(values32, tail % sizeof(Float32));
        }
    }
}

TEST_F(WallabyTest, RoundTripOfSpecialValues)
{
    auto check = [&]<typename FloatType>(FloatType)
    {
        using Limits = std::numeric_limits<FloatType>;
        const std::vector<FloatType> special = {
            FloatType(0), -FloatType(0), Limits::infinity(), -Limits::infinity(), Limits::quiet_NaN(), -Limits::quiet_NaN(),
            Limits::signaling_NaN(), Limits::min(), -Limits::min(), Limits::max(), Limits::lowest(), Limits::denorm_min(),
            -Limits::denorm_min(), Limits::epsilon(), FloatType(1) / FloatType(3), FloatType(1e15), FloatType(-1e15),
            fromBits<FloatType>(0x7FF0000000000001ULL), fromBits<FloatType>(0xFFF8000000001234ULL), fromBits<FloatType>(0x7FC12345ULL),
        };

        /// Only the special values.
        compressAndCheck(special);

        /// Sprinkled over decimals, rare and frequent, at the start and at the end.
        std::mt19937_64 rng(1); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
        for (size_t period : {2, 7, 100, 3000})
        {
            std::vector<FloatType> values(10000);
            for (size_t i = 0; i < values.size(); ++i)
                values[i] = i % period == 0 || i + 3 >= values.size()
                    ? special[rng() % special.size()]
                    : static_cast<FloatType>(static_cast<Float64>(rng() % 10000) / 100);
            compressAndCheck(values);
        }

        /// A value that is not reproduced by the decimal grid of its neighbors, at every distance from it.
        for (int distance : {1, 2, 3, 100, 100000})
        {
            std::vector<FloatType> values(5000);
            for (size_t i = 0; i < values.size(); ++i)
            {
                values[i] = static_cast<FloatType>(static_cast<Float64>(i % 977) / 100);
                if (i % 5 == 0)
                    for (int step = 0; step < distance && step < 200; ++step)
                        values[i] = std::nextafter(values[i], Limits::infinity());
            }
            compressAndCheck(values);
        }
    };
    check(Float64{});
    check(Float32{});
}

TEST_F(WallabyTest, CompressesWhatItIsMadeFor)
{
    std::mt19937_64 rng(7); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    const size_t size = 8192;
    auto bytesOf = [&](auto && generator)
    {
        std::vector<Float64> values(size);
        for (size_t i = 0; i < size; ++i)
            values[i] = generator(i);
        return compressAndCheck(values).size();
    };

    /// A constant block is a few bytes; incompressible data takes its own size plus the headers.
    EXPECT_LT(bytesOf([](size_t) { return 3.14; }), 32u);
    EXPECT_LE(bytesOf([&](size_t) { return std::bit_cast<Float64>(rng()); }), size * sizeof(Float64) + 10);

    /// Uniform decimals with two digits in [0, 1000): log2(100000) = 16.6 bits per value.
    EXPECT_LT(bytesOf([&](size_t) { return static_cast<Float64>(rng() % 100000) / 100; }), size * 17 / 8);
    /// Decimals produced by a multiplication are not correctly rounded decimals, yet they cost the same.
    EXPECT_LT(bytesOf([&](size_t) { return static_cast<Float64>(rng() % 100000) * 0.01; }), size * 17 / 8);
    /// Averages over 60 samples of decimals with two digits: a grid of 1/6000. log2(60000) = 15.9 bits.
    EXPECT_LT(bytesOf([&](size_t) { return static_cast<Float64>(rng() % 60000) / 6000; }), size * 17 / 8);
    /// A few distinct values, whatever they are: a dictionary. 16 values: 4 bits.
    EXPECT_LT(bytesOf([&](size_t) { return std::sqrt(static_cast<Float64>(rng() % 16 + 2)); }), size * 5 / 8);
    /// Long runs take almost nothing.
    EXPECT_LT(bytesOf([](size_t i)
    {
        const size_t step = i / 1000;
        return static_cast<Float64>(step) * 1.5;
    }), 150u);
    /// A linear trend with a small noise: the differences are coded, not the values.
    EXPECT_LT(bytesOf([&](size_t i) { return static_cast<Float64>(i * 1000 + rng() % 8); }), size * 4 / 8);
    /// Rare values among zeros.
    EXPECT_LT(bytesOf([&](size_t) { return rng() % 100 == 0 ? static_cast<Float64>(rng() % 1000) : 0.0; }), size / 8);
}

TEST_F(WallabyTest, TruncatedDataIsRejected)
{
    for (const auto & values : series<Float64>(3000))
    {
        const auto compressed = compressAndCheck(values, 3);
        const UInt32 uncompressed_size = uncompressedSizeOf(compressed);
        const size_t header_size = 9;
        /// Every prefix of a short block, and a sample of the prefixes of a long one.
        const size_t step = compressed.size() > 600 ? compressed.size() / 300 : 1;
        for (size_t size = header_size; size < compressed.size(); size += step)
        {
            std::vector<char> truncated(compressed.begin(), compressed.begin() + size);
            EXPECT_TRUE(decompressThrows(truncated, uncompressed_size)) << "A block truncated to " << size << " bytes of " << compressed.size();
        }
        /// Trailing garbage is not accepted either.
        std::vector<char> extended = compressed;
        extended.push_back('\0');
        EXPECT_TRUE(decompressThrows(extended, uncompressed_size));
    }
}

TEST_F(WallabyTest, CorruptedDataDoesNotCrash)
{
    /// The decoder must survive any input: it either throws or produces some values.
    std::mt19937_64 rng(3); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    size_t thrown = 0;
    size_t total = 0;
    for (const auto & values : series<Float64>(2500))
    {
        const auto compressed = compressAndCheck(values);
        const UInt32 uncompressed_size = uncompressedSizeOf(compressed);
        const size_t header_size = 9;
        if (compressed.size() <= header_size)
            continue;
        for (size_t attempt = 0; attempt < 300; ++attempt)
        {
            std::vector<char> corrupted = compressed;
            const size_t flips = 1 + rng() % 3;
            for (size_t i = 0; i < flips; ++i)
            {
                /// Mostly the beginning, where the headers are.
                const size_t range = attempt % 2 ? corrupted.size() - header_size : std::min<size_t>(corrupted.size() - header_size, 64);
                corrupted[header_size + rng() % range] ^= static_cast<char>(1 << (rng() % 8));
            }
            thrown += decompressThrows(corrupted, uncompressed_size);
            ++total;
        }
    }
    /// Many of the flipped bits are detected: the headers are dense and the final state of the entropy decoder is checked.
    EXPECT_GT(thrown, 0u);
    EXPECT_GT(total, 0u);
}

TEST_F(WallabyTest, MalformedHeaders)
{
    const std::vector<Float64> values(100, 1.5);
    const auto compressed = compressAndCheck(values);
    const UInt32 uncompressed_size = uncompressedSizeOf(compressed);
    const size_t header_size = 9;

    auto with = [&](UInt8 first_byte)
    {
        std::vector<char> changed = compressed;
        changed[header_size] = static_cast<char>(first_byte);
        return changed;
    };
    const UInt8 head = static_cast<UInt8>(compressed[header_size]);
    EXPECT_EQ(head, 0x12);                                           /// version 2, Float64
    EXPECT_TRUE(decompressThrows(with(0x11), uncompressed_size));    /// an unknown version
    EXPECT_TRUE(decompressThrows(with(0x52), uncompressed_size));    /// a reserved bit
    EXPECT_TRUE(decompressThrows(with(0x02), uncompressed_size));    /// Float32 chunks do not match the sizes
    EXPECT_TRUE(decompressThrows(with(0x32), uncompressed_size));    /// a verbatim block of a wrong size

    /// The block without its payload.
    EXPECT_TRUE(decompressThrows(std::vector<char>(compressed.begin(), compressed.begin() + header_size), uncompressed_size));

    /// The float width is stored in the block: an instance for the other width decompresses it.
    std::vector<char> decompressed(uncompressed_size);
    auto codec32 = codecFor(sizeof(Float32));
    EXPECT_EQ(codec32->decompress(compressed.data(), static_cast<UInt32>(compressed.size()), decompressed.data()), uncompressed_size);
    /// The output is the serialized little-endian stream, not native `Float64` objects.
    EXPECT_EQ(decompressed, seriesBytes<Float64>(values.size(), [&](size_t i) { return values[i]; }));
}

/// Blocks that the encoder made when the format (version 2) was fixed. They pin the format independently of the
/// encoder, whose choices are free to change: the decoder has to read these bytes the same way, or the version in
/// the first byte of the block has to change. Every block is also checked to be rejected without its last byte.
TEST_F(WallabyTest, FixedPayloads)
{
    auto check = [](const char * name, std::string_view payload_hex, const std::vector<char> & expected)
    {
        SCOPED_TRACE(name);
        auto codec = codecFor(sizeof(Float64));
        const size_t header_size = ICompressionCodec::getHeaderSize();
        ASSERT_EQ(payload_hex.size() % 2, 0u);
        std::vector<char> block(header_size + payload_hex.size() / 2);
        block[0] = static_cast<char>(codec->getMethodByte());
        unalignedStoreLittleEndian<UInt32>(&block[1], static_cast<UInt32>(block.size()));
        unalignedStoreLittleEndian<UInt32>(&block[5], static_cast<UInt32>(expected.size()));
        for (size_t i = 0; i < payload_hex.size() / 2; ++i)
            block[header_size + i] = static_cast<char>(unhex2(payload_hex.data() + 2 * i));

        std::vector<char> decompressed(expected.size());
        ASSERT_EQ(codec->decompress(block.data(), static_cast<UInt32>(block.size()), decompressed.data()), expected.size());
        EXPECT_TRUE(decompressed == expected);

        std::vector<char> truncated(block.begin(), block.end() - 1);
        unalignedStoreLittleEndian<UInt32>(&truncated[1], static_cast<UInt32>(truncated.size()));
        EXPECT_TRUE(decompressThrows(truncated, static_cast<UInt32>(expected.size())));
    };

    /// One value repeated: a chunk of the constant mode.
    check("constant",
        "12011f85eb51b81e0940",
        seriesBytes<Float64>(16, [](size_t) { return 3.14; }));

    /// Decimals with two digits: the division front-end.
    check("decimals",
        "12262161770ccac4dd0828a20f00040004103d22f5010a00000000b27c4ad800",
        seriesBytes<Float64>(64, [](size_t i) { return static_cast<Float64>((i * 37) % 1000) / 100; }));

    /// Products with 0.01, which are not correctly rounded decimals: the multiplication front-end.
    check("multiplied",
        "122a2161770ccac4dd0828a20f00040004103d22f5010a00000000b27c4ad800",
        seriesBytes<Float64>(64, [](size_t i) { return static_cast<Float64>((i * 37) % 1000) * 0.01; }));

    /// `Float32` decimals, reconstructed in single precision.
    check("decimals32",
        "02b62061770ccac4dd0828a20f00040004103d22f5010a00000000b27c4ad800",
        seriesBytes<Float32>(64, [](size_t i) { return static_cast<Float32>((i * 37) % 1000) / 10.0f; }));

    /// Irrational numbers: bit patterns.
    check("roots",
        "12a6a7067aefd9ffb0431e409b7e9edcfb74d13106a6184012215de7bf53efbeda163717964530b8ba33dca1a5ff95b12586"
        "bc48aad29564aa969b5d05373605000d804208a3a4a8b051c537e81eb0e688e0feb6b56d8b02380054022001000400aa90e1"
        "ca7f011200000000d5efa3929b0d8b7e9e300c011e001617b124fb360e633fb2e57e3107484b4c7ca922c634dab45a8c03c4"
        "4f70d2a02b0c974ea68e5378660018bffb4fa26a71647a63ee276d8b96760e28d2ea934e00cd06031822574682a3b8379e11"
        "610585fb8578f51f0dbc0d4be145c6201cba4103310f5330114908f48dd380970f15f0a1160226a934604622057c287e80c4"
        "d40b30ee110126541740e9c50188fb19000000000091d9cc3d55743cb73e",
        seriesBytes<Float64>(48, [](size_t i) { return std::sqrt(static_cast<Float64>(i + 2)); }));

    /// `Float32` bit patterns of both signs: their differences are taken modulo 2^32.
    check("signs32",
        "020200b1f7be030662981f2b9a008000c0403f524247f9022c00400200d5c154720975f89d511e0035476d000000294c226b"
        "30139a103f26a04b3547ed294c62ebae6c9308ce000080830d89d7d4b21f2b9a294ca2ad5b9edf0faa43c8ad6b30939ff0b4"
        "0c64b8b4d4889a10bf294cc2fd207f0a93c826a0cbe3f8759891d14977d435476d9e1fda51e3dca1fb64294ce227f2e44709"
        "5d2f23eaebaeecc3655563aef1b222f493084ec4f5f80255fba2ea46000000294c02",
        seriesBytes<Float32>(48, [](size_t i)
        {
            const Float32 root = static_cast<Float32>(std::sqrt(static_cast<Float64>(i + 2)));
            return i % 3 == 0 ? -root : root;
        }));

    /// Decimals with a NaN, an infinity and a negative zero among them: exceptions.
    check("specials",
        "122621e1720ccac4cb33000414d1070009000354d2e55b3125d1c95b5d22b2b5b85d8b023000000000000002001ab17b0a50"
        "00000000050007001500170025002700000000000000f87f000000000000f07f000000000000f87f000000000000f07f0000"
        "00000000f87f000000000000f07f36d72c3daf0c49a135aebd074a5f6c442b",
        seriesBytes<Float64>(48, [](size_t i)
        {
            if (i % 16 == 5)
                return std::bit_cast<Float64>(0x7ff8000000000000ULL);
            if (i % 16 == 7)
                return std::bit_cast<Float64>(0x7ff0000000000000ULL);
            if (i % 16 == 9)
                return std::bit_cast<Float64>(0x8000000000000000ULL);
            return static_cast<Float64>((i * 37) % 1000) / 100;
        }));

    /// Plateaus: differences with zero runs.
    check("runs",
        "12a690e00b7c008202000004001474f95e80010000001008e4fa0730",
        seriesBytes<Float64>(96, [](size_t i)
        {
            const size_t step = i / 24;
            return static_cast<Float64>(step) * 1.5;
        }));

    /// A trend of `Float32` integers: differences of a higher order.
    check("trend32",
        "0236608189011c92710000800000111f6000000300000000f4207a103d881e440fa207d183e841f4207a103d881e440f",
        seriesBytes<Float32>(64, [](size_t i) { return static_cast<Float32>(1000 + 3 * i + (i * i) % 5); }));

    /// 16 distinct irrational values: dictionary symbols.
    check("dictionary",
        "1202f0050000000000c0ff8169ed0c316066d8577c0071ed0c316066d8573437447620774557cd9e5e1426794a7fb979377e"
        "214b1c9e45edbbd7c995f1918b0bb1f27ad855e1c71675eeaae01323591a3cd7756b5121b88cd490c0051b7255b941b3afc5"
        "900fe79ff40c97c4c23a85106cd0fe6af6e007000c00289b510e6b6840031ad0804692240f00cb1f9802d30f4ce13f1005a2"
        "40149802c98f0120000000867ad1235d5ba556ed1a618f265e7b499d55246c818b9be6348c0d114bdcde225c7b506878ef71"
        "9c470d3afdbc614bd247b6def65baa191ea9cd9b97ade79229a1798c93d05830702e9b6334234bfd257cf2ae0d1cb99b6f6c"
        "5743bb8724dc212f50a6bffa5409733231dacbeea47a994b5cd7264fad5dc1de57c1ce509b1200",
        seriesBytes<Float64>(400, [](size_t i) { return std::sqrt(static_cast<Float64>((i * 7) % 16 + 2)); }));

    /// A walk with small steps on a grid of tenths: many tokens, with contexts.
    {
        std::vector<Float32> walk(512);
        UInt32 state = 12345;
        Int32 position = 1000;
        for (Float32 & value : walk)
        {
            state = common::addIgnoreOverflow(common::mulIgnoreOverflow(state, 1103515245U), 12345U);
            position += static_cast<Int32>((state >> 16) % 7) - 3;
            value = static_cast<Float32>(position) / 10.0f;
        }
        check("walk32",
            "02b64001f6000c6a00004001803a78898fad22f8079400240000b22bf9fc05b99f53669e5036a622364bb5d69e71af5e98ee"
            "a797d86a5725e457e9cbca440620ac79267f0addd2af895d02ef8e53f7d97fb09a2b3e8db3f96b794a2fb5d4acc46a24d5ab"
            "a18d81ea41a2e2d95a3ae659680038c5913f4b8fa1dadfc2399190e317ac84d8b6471e54d2116cd0d2e1e26599fb58009648"
            "6741e82192a57a6169037367e44db9cd3264493067c32a0018e4bd3a8875efe60c6493f662dbd119368998a22401882caf73"
            "e3e3efeae1feea6d9b10",
            seriesBytes<Float32>(walk.size(), [&](size_t i) { return walk[i]; }));
    }

    /// Random bit patterns: the block is stored verbatim.
    check("noise",
        "32157c4a7fb979379e2af894fe72f36e3c3f74df7d2c6da6da54f029fde5e6dd78696c747c9f6015177ee8befb58da4cb593"
        "64097b12548453a8e053facbcdbbf1",
        seriesBytes<Float64>(8, [](size_t i) { return std::bit_cast<Float64>(common::mulIgnoreOverflow(static_cast<UInt64>(0x9E3779B97F4A7C15ULL), static_cast<UInt64>(i + 1))); }));

    /// Three bytes that do not make a whole value after the values.
    check("tail",
        "1226b1201bc8c041500010002040000c000800000000008846a0a1a2",
        seriesBytes<Float64>(5, [](size_t i) { return static_cast<Float64>(i) / 4; }, 3));
}

}
