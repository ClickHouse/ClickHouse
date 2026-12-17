#include <Storages/TimeSeries/PrometheusRemoteWriteRequest.h>

#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Exception.h>
#include <Common/isValidUTF8.h>
#include <base/unaligned.h>

#include <google/protobuf/io/coded_stream.h>

#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
    /// How the value of a field of a protobuf message is written.
    enum WireType : UInt32
    {
        VARINT = 0,
        FIXED64 = 1,
        LENGTH_DELIMITED = 2,
        START_GROUP = 3,
        END_GROUP = 4,
        FIXED32 = 5,
    };

    /// The tag of a field is its number and its wire type.
    constexpr UInt32 makeTag(UInt32 field_number, WireType wire_type)
    {
        return (field_number << 3) | wire_type;
    }

    /// The generated parsers allow this many levels of nested messages and groups.
    constexpr int RECURSION_LIMIT = 100;

    /// The generated parsers reject a string or a nested message of this size or more (see `ReadSizeFallback`).
    constexpr UInt32 MAX_SIZE = std::numeric_limits<Int32>::max() - 16;

    [[noreturn]] void throwCannotParse()
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse WriteRequest");
    }

    /// The names and the values of labels are short and almost always ASCII.
    bool isValidUTF8(std::string_view str)
    {
        const char * pos = str.data();
        const char * const end = pos + str.size();
        UInt64 bits = 0;
        for (; end - pos >= 8; pos += 8)
            bits |= unalignedLoad<UInt64>(pos);
        for (; pos != end; ++pos)
            bits |= static_cast<UInt8>(*pos);
        if (!(bits & 0x8080808080808080ULL))
            return true;
        return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(str.data()), str.size());
    }

    /// Reads a serialized protobuf message field by field. It accepts a message if and only if the generated parsers
    /// accept it, so it repeats their rules for the fields it doesn't know and their limits
    /// (see `ReadTagFallback`, `ReadSizeFallback`, `VarintParseSlow64` and `FieldParser` in google/protobuf/parse_context.*).
    class MessageReader
    {
    public:
        /// `depth_` is how many more levels of nested messages and groups this message can have.
        MessageReader(std::string_view message, int depth_) : pos(message.data()), end(pos + message.size()), depth(depth_) { }

        bool eof() const { return pos == end; }
        int getDepth() const { return depth; }

        /// Reads the tag of the next field. A tag takes up to 5 bytes.
        UInt32 readTag() { return readVarint<UInt32>(5); }

        /// Reads a value written as a varint. It takes up to 10 bytes.
        UInt64 readVarint64() { return readVarint<UInt64>(10); }

        Float64 readDouble()
        {
            if (end - pos < 8)
                throwCannotParse();
            const auto res = unalignedLoadLittleEndian<Float64>(pos);
            pos += 8;
            return res;
        }

        /// Reads a value written with its length: a string or a nested message.
        std::string_view readLengthDelimited()
        {
            const size_t size = readSize();
            if (size > static_cast<size_t>(end - pos))
                throwCannotParse();
            const std::string_view res{pos, size};
            pos += size;
            return res;
        }

        /// Reads a field of the type `string`: it must be valid UTF-8.
        std::string_view readString()
        {
            const auto res = readLengthDelimited();
            if (!isValidUTF8(res))
                throwCannotParse();
            return res;
        }

        /// Reads a nested message.
        MessageReader readMessage()
        {
            const auto message = readLengthDelimited();
            if (depth <= 0)
                throwCannotParse();
            return MessageReader{message, depth - 1};
        }

        /// Reads a nested message with its generated parser and adds what is read to `message`.
        void readMessage(google::protobuf::MessageLite & message)
        {
            const auto data = readLengthDelimited();
            if (depth <= 0)
                throwCannotParse();
            google::protobuf::io::CodedInputStream input{reinterpret_cast<const uint8_t *>(data.data()), static_cast<int>(data.size())};
            input.SetRecursionLimit(depth - 1);
            if (!message.MergePartialFromCodedStream(&input) || !input.ConsumedEntireMessage())
                throwCannotParse();
        }

        /// Skips the value of a field which the caller doesn't read: a field with an unknown number,
        /// or a known field written with another wire type, which the generated parsers treat as unknown too.
        void skipField(UInt32 tag)
        {
            if (!(tag >> 3))
                throwCannotParse();

            switch (tag & 7)
            {
                case VARINT:
                    readVarint64();
                    break;
                case FIXED64:
                    skipBytes(8);
                    break;
                case LENGTH_DELIMITED:
                    readLengthDelimited();
                    break;
                case START_GROUP:
                    skipGroup(tag);
                    break;
                case FIXED32:
                    skipBytes(4);
                    break;
                default:
                    /// The end of a group which hasn't been started, or a wire type which doesn't exist.
                    throwCannotParse();
            }
        }

    private:
        /// Reads a varint of up to `max_bytes` bytes. The bits which don't fit in `T` are dropped.
        template <typename T>
        T readVarint(size_t max_bytes)
        {
            T res = 0;
            for (size_t i = 0; i != max_bytes; ++i)
            {
                if (pos == end)
                    throwCannotParse();
                const UInt8 byte = static_cast<UInt8>(*pos);
                ++pos;
                res |= static_cast<T>(byte & 0x7F) << (7 * i);
                if (byte < 0x80)
                    return res;
            }
            throwCannotParse();
        }

        /// Reads the size of a string or of a nested message. It takes up to 5 bytes.
        size_t readSize()
        {
            UInt32 res = 0;
            for (size_t i = 0; i != 5; ++i)
            {
                if (pos == end)
                    throwCannotParse();
                const UInt8 byte = static_cast<UInt8>(*pos);
                ++pos;
                if ((i == 4) && (byte >= 8))
                    throwCannotParse();
                res |= static_cast<UInt32>(byte & 0x7F) << (7 * i);
                if (byte < 0x80)
                {
                    if (res > MAX_SIZE)
                        throwCannotParse();
                    return res;
                }
            }
            throwCannotParse();
        }

        void skipBytes(size_t size)
        {
            if (static_cast<size_t>(end - pos) < size)
                throwCannotParse();
            pos += size;
        }

        /// Skips the fields of a group up to the tag which ends it: a tag with the same number and the wire type `END_GROUP`.
        void skipGroup(UInt32 start_tag)
        {
            if (depth <= 0)
                throwCannotParse();
            --depth;
            for (;;)
            {
                const UInt32 tag = readTag();
                if (tag == start_tag + 1)
                    break;
                skipField(tag);
            }
            ++depth;
        }

        const char * pos;
        const char * end;
        int depth;
    };

    /// message Label { string name = 1; string value = 2; }
    PrometheusRemoteWriteRequest::Label parseLabel(MessageReader reader)
    {
        PrometheusRemoteWriteRequest::Label label;
        while (!reader.eof())
        {
            const UInt32 tag = reader.readTag();
            if (tag == makeTag(prometheus::Label::kNameFieldNumber, LENGTH_DELIMITED))
                label.name = reader.readString();
            else if (tag == makeTag(prometheus::Label::kValueFieldNumber, LENGTH_DELIMITED))
                label.value = reader.readString();
            else
                reader.skipField(tag);
        }
        return label;
    }

    /// message Sample { double value = 1; int64 timestamp = 2; }
    PrometheusRemoteWriteRequest::Sample parseSample(MessageReader reader)
    {
        PrometheusRemoteWriteRequest::Sample sample;
        while (!reader.eof())
        {
            const UInt32 tag = reader.readTag();
            if (tag == makeTag(prometheus::Sample::kValueFieldNumber, FIXED64))
                sample.value = reader.readDouble();
            else if (tag == makeTag(prometheus::Sample::kTimestampFieldNumber, VARINT))
                sample.timestamp = static_cast<Int64>(reader.readVarint64());
            else
                reader.skipField(tag);
        }
        return sample;
    }
}


/// message WriteRequest { repeated TimeSeries timeseries = 1; repeated MetricMetadata metadata = 3; }
PrometheusRemoteWriteRequest::PrometheusRemoteWriteRequest(std::string_view body)
    : metadata(google::protobuf::Arena::Create<prometheus::WriteRequest>(&arena))
    , exemplar(google::protobuf::Arena::Create<prometheus::Exemplar>(&arena))
{
    MessageReader reader{body, RECURSION_LIMIT};
    while (!reader.eof())
    {
        const UInt32 tag = reader.readTag();
        if (tag == makeTag(prometheus::WriteRequest::kTimeseriesFieldNumber, LENGTH_DELIMITED))
        {
            const auto message = reader.readLengthDelimited();
            parseTimeSeries(message, reader.getDepth());
        }
        else if (tag == makeTag(prometheus::WriteRequest::kMetadataFieldNumber, LENGTH_DELIMITED))
            reader.readMessage(*metadata->add_metadata());
        else
            reader.skipField(tag);
    }
}

/// message TimeSeries { repeated Label labels = 1; repeated Sample samples = 2; repeated Exemplar exemplars = 3; repeated Histogram histograms = 4; }
void PrometheusRemoteWriteRequest::parseTimeSeries(std::string_view message, int depth)
{
    if (depth <= 0)
        throwCannotParse();
    MessageReader reader{message, depth - 1};

    TimeSeriesInfo info;
    prometheus::TimeSeries * histograms = nullptr;

    while (!reader.eof())
    {
        const UInt32 tag = reader.readTag();
        switch (tag)
        {
            case makeTag(prometheus::TimeSeries::kLabelsFieldNumber, LENGTH_DELIMITED):
                labels.push_back(parseLabel(reader.readMessage()));
                break;
            case makeTag(prometheus::TimeSeries::kSamplesFieldNumber, LENGTH_DELIMITED):
                samples.push_back(parseSample(reader.readMessage()));
                break;
            case makeTag(prometheus::TimeSeries::kExemplarsFieldNumber, LENGTH_DELIMITED):
                exemplar->Clear();
                reader.readMessage(*exemplar);
                ++info.num_exemplars;
                break;
            case makeTag(prometheus::TimeSeries::kHistogramsFieldNumber, LENGTH_DELIMITED):
                if (!histograms)
                    histograms = google::protobuf::Arena::Create<prometheus::TimeSeries>(&arena);
                reader.readMessage(*histograms->add_histograms());
                break;
            default:
                reader.skipField(tag);
        }
    }

    info.labels_end = labels.size();
    info.samples_end = samples.size();
    info.histograms = histograms ? histograms : &prometheus::TimeSeries::default_instance();
    time_series.push_back(info);

    num_histograms += info.histograms->histograms_size();
    num_exemplars += info.num_exemplars;
}

PrometheusRemoteWriteRequest::TimeSeries PrometheusRemoteWriteRequest::getTimeSeries(size_t index) const
{
    const auto & info = time_series[index];
    const size_t labels_begin = index ? time_series[index - 1].labels_end : 0;
    const size_t samples_begin = index ? time_series[index - 1].samples_end : 0;
    return TimeSeries{
        .labels = {labels.data() + labels_begin, info.labels_end - labels_begin},
        .samples = {samples.data() + samples_begin, info.samples_end - samples_begin},
        .histograms = info.histograms,
        .num_exemplars = info.num_exemplars};
}

}

#endif
