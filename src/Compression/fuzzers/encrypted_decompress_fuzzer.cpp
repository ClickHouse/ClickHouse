#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include <base/unaligned.h>
#include <Common/Arena.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressionCodecEncrypted.h>
#include <Compression/ICompressionCodec.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/Context.h>
#include <Poco/DOM/AutoPtr.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/Text.h>
#include <Poco/NumericString.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/XMLConfiguration.h>

inline DB::CompressionCodecPtr getCompressionCodecEncrypted(DB::EncryptionMethod Method)
{
    return std::make_shared<DB::CompressionCodecEncrypted>(Method);
}

using namespace DB;
static ContextMutablePtr context;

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

    return 0;
}

namespace
{

using namespace Poco;
using namespace Poco::XML;

/*
Fuzzing data consists of:
    first byte:
        1) length of nonce is in data (for correct work with wrong data from user)
        2) length of key is in data (for correct work with wrong data from user)
        3) is 128 turn on
        4) multiple keys for 128
        5) is 256 turn on
        6) multiple keys for 256
        7) nonce is set
        8) current_key is set

    read_key() will cosist of following steps:
        if (2):
            read 8 byte to know size
        else:
            size is chosen correctly according to algorithm
        if multiple_keys:
            read id

        read size_bytes as a key

    next bytes will have information in this order:
        if (3):
            if (4):
                read count
                for i in range(count):
                    read_key()
            else:
                read_key()
            if (7):
                read_nonce (similar to read_key)
            if (8):
                set current_key

        same for AES_256_GCM_SIV with (5) and (6) instead of (3) and (4)

    the rest of the input: a 2-byte decompressed size, then the compressed block, which both codecs decrypt

    This class read data and generate xml documentation.
*/
class XMLGenerator
{
public:
    XMLGenerator(const uint8_t * data, size_t& size);

    /// Try to generate config from input data using algorithm, which is described before class declaration
    void generate();

    /// Size of part, which was used on generating config
    size_t keySize() const;

    /// Get config
    const Poco::AutoPtr<Poco::Util::XMLConfiguration>& getResult() const;

    /// If something happened in generator, it will be true
    bool hasError() const;
private:
    /// generate algorithm section with key and nonce
    bool generateAlgorithmKeys(AutoPtr<Poco::XML::Element>& document_root, std::string name,
                               uint8_t mask_for_algo, uint8_t mask_for_multiple_keys);

    /// Take the next count bytes and step over them.
    /// Returns false and sets the error if they would not leave at least one byte of the input.
    bool take(size_t count, std::string_view & bytes);

    /// Read the next 8 bytes as an integer, as take() does.
    bool readUInt64(uint64_t & value);

    /// Create a key from data
    bool generateKey(const std::string & name, bool multiple);

    const uint8_t * data;

    size_t start_size;
    size_t keys_size;

    AutoPtr<Poco::XML::Document> xml_document;
    AutoPtr<Poco::XML::Element> algo;
    AutoPtr<Poco::Util::XMLConfiguration> conf;

    uint8_t first_byte;

    bool error;
};

XMLGenerator::XMLGenerator(const uint8_t * Data, size_t& Size): data(Data), start_size(Size), keys_size(0),
                          xml_document(new Poco::XML::Document), conf(new Poco::Util::XMLConfiguration()),
                          first_byte(0), error(false) {}

size_t XMLGenerator::keySize() const { return keys_size; }

const Poco::AutoPtr<Poco::Util::XMLConfiguration>& XMLGenerator::getResult() const { return conf; }

bool XMLGenerator::hasError() const { return error; }

bool XMLGenerator::take(size_t count, std::string_view & bytes)
{
    if (count >= start_size - keys_size)
    {
        error = true;
        return false;
    }

    bytes = {reinterpret_cast<const char *>(data), count};
    data += count;
    keys_size += count;
    return true;
}

bool XMLGenerator::readUInt64(uint64_t & value)
{
    std::string_view bytes;
    if (!take(sizeof(value), bytes))
        return false;

    value = unalignedLoad<uint64_t>(bytes.data());
    return true;
}

/*
<Key>key</key>
or
<key id=..>key</key>
*/
bool XMLGenerator::generateKey(const std::string & name, bool multiple)
{
    /// set traditional key size for algorithms
    uint64_t size = 0;
    if (name == "aes_128_gcm_siv")
        size = 16;
    if (name == "aes_256_gcm_siv")
        size = 32;

    /// try to read size from data
    if (first_byte & 0x40)
    {
        if (!readUInt64(size))
            return false;
    }
    /// if it is not defined, leave
    if (!size)
    {
        error = true;
        return false;
    }

    AutoPtr<Poco::XML::Element> key_holder(xml_document->createElement("key"));
    if (multiple)
    {
        /// multiple keys have ids.
        uint64_t id = 0;
        if (!readUInt64(id))
            return false;

        key_holder->setAttribute("id", Poco::XML::toXMLString(std::to_string(id)));
    }

    std::string_view key_bytes;
    if (!take(size, key_bytes))
        return false;

    AutoPtr<Text> key(xml_document->createTextNode(Poco::XML::toXMLString(std::string(key_bytes))));
    key_holder->appendChild(key);
    algo->appendChild(key_holder);
    return true;
}

bool XMLGenerator::generateAlgorithmKeys(
    AutoPtr<Poco::XML::Element>& document_root, std::string name, uint8_t mask_for_algo, uint8_t mask_for_multiple_keys)
{
    /// check if algorithm is enabled, then add multiple keys or single key
    if (!(first_byte & mask_for_algo))
        return true;

    algo = xml_document->createElement(Poco::XML::toXMLString(name));
    document_root->appendChild(algo);

    if (first_byte & mask_for_multiple_keys)
    {
        uint64_t count = 0;
        if (!readUInt64(count))
            return false;

        for (size_t i = 0; i < count; ++i)
        {
            if (!generateKey(name, true))
                return false;
        }
    }
    else
    {
        if (!generateKey(name, false))
            return false;
    }

    /// add nonce
    if (first_byte & 0x02)
    {
        uint64_t nonce_size = 12;
        if (first_byte & 0x80)
        {
            if (!readUInt64(nonce_size))
                return false;
        }

        std::string_view nonce_bytes;
        if (!take(nonce_size, nonce_bytes))
            return false;

        AutoPtr<Poco::XML::Element> nonce_holder(xml_document->createElement("nonce"));
        AutoPtr<Text> nonce(xml_document->createTextNode(Poco::XML::toXMLString(std::string(nonce_bytes))));
        nonce_holder->appendChild(nonce);
        algo->appendChild(nonce_holder);
    }

    /// add current key id
    if (first_byte & 0x01)
    {
        uint64_t current_key = 0;
        if (!readUInt64(current_key))
            return false;

        AutoPtr<Poco::XML::Element> cur_key_holder(xml_document->createElement("current_key_id"));
        AutoPtr<Text> cur_key(xml_document->createTextNode(Poco::XML::toXMLString(std::to_string(current_key))));
        cur_key_holder->appendChild(cur_key);
        algo->appendChild(cur_key_holder);
    }

    return true;
}

void XMLGenerator::generate()
{
    AutoPtr<Poco::XML::Element> document_root(xml_document->createElement("encryption_codecs"));
    xml_document->appendChild(document_root);

    /// read first byte for parsing
    std::string_view byte;
    if (!take(1, byte))
        return;
    first_byte = static_cast<uint8_t>(byte[0]);

    /// Without an algorithm section, Configuration::load keeps the keys of the previous input.
    if (!(first_byte & (0x20 | 0x08)))
    {
        error = true;
        return;
    }

    if (!generateAlgorithmKeys(document_root, "aes_128_gcm_siv", 0x20, 0x10))
        return;
    if (!generateAlgorithmKeys(document_root, "aes_256_gcm_siv", 0x08, 0x04))
        return;

    conf->load(xml_document);
}

}


extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1_GiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

        XMLGenerator generator(data, size);

        generator.generate();
        if (generator.hasError())
            return 0;

        /// Not tryLoad: a rejected config would leave the keys of the previous input in this singleton.
        DB::CompressionCodecEncrypted::Configuration::instance().load(*generator.getResult(), "");

        data += generator.keySize();
        size -= generator.keySize();

        if (size < sizeof(UInt16))
            return 0;
        const UInt16 decompressed_size = unalignedLoad<UInt16>(data);
        /// `ICompressionCodec::decompress` rejects a zero decompressed size before it reaches the codec.
        if (decompressed_size == 0)
            return 0;
        data += sizeof(UInt16);
        size -= sizeof(UInt16);

        for (const auto method : {DB::AES_128_GCM_SIV, DB::AES_256_GCM_SIV})
        {
            auto codec = getCompressionCodecEncrypted(method);
            DB::Memory<> memory(decompressed_size + codec->getAdditionalSizeAtTheEndOfBuffer());
            try
            {
                codec->doDecompressData(reinterpret_cast<const char *>(data), static_cast<UInt32>(size), memory.data(), decompressed_size);
            }
            catch (...)
            {
                // Ok
            }
        }
    }
    catch (...)
    {
        // Ok
    }

    return 0;
}
