#include <Common/DynamicLoader/LoadedLibrary.h>
#include <Common/DynamicLoader/ThreadLocalStorage.h>

#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <vector>

#include <fcntl.h>
#include <sys/auxv.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

extern "C" char ** environ;


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_ELF;
    extern const int CANNOT_DLOPEN;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_MPROTECT;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int NOT_IMPLEMENTED;
}

namespace DynamicLinker
{

namespace
{
    /// Limits for the `PT_TLS` segment of an object. Real objects are far below them.
    constexpr uint64_t MAX_THREAD_LOCAL_BLOCK_SIZE = 1ULL << 30;
    constexpr uint64_t MAX_THREAD_LOCAL_ALIGNMENT = 1ULL << 20;

    /// Add a signed relocation addend to an address with the modular arithmetic of the ELF specification.
    /// A negative addend is common (e.g. `end - 1`), and the plain sum of `uint64_t` and a converted negative
    /// `int64_t` wraps around, which the `unsigned-integer-overflow` sanitizer reports as a fatal error.
    uint64_t addAddend(uint64_t address, int64_t addend)
    {
        uint64_t result = 0;
        /// The builtin computes the exact sum and stores it modulo 2^64; wrapping is the intended result here.
        (void)__builtin_add_overflow(address, addend, &result);
        return result;
    }

    /// Read and write the word that a relocation patches. The ELF specification does not require it to be aligned:
    /// a pointer field of a packed structure gets an ordinary relocation at an unaligned offset, so access it with
    /// `memcpy` rather than through a `uint64_t *`, which would be undefined behavior there.
    uint64_t loadWord(uint64_t address)
    {
        uint64_t value = 0;
        std::memcpy(&value, reinterpret_cast<const void *>(address), sizeof(value));
        return value;
    }

    void storeWord(uint64_t address, uint64_t value)
    {
        std::memcpy(reinterpret_cast<void *>(address), &value, sizeof(value));
    }

    /// The arguments of the process, which glibc passes to the initializers of shared objects as
    /// `(argc, argv, envp)`. A statically linked binary has no portable way to reach the `argv` of `main`,
    /// so they are read from `/proc/self/cmdline` once.
    struct ProcessArguments
    {
        std::string data;
        std::vector<char *> argv;

        ProcessArguments()
        {
            int file_descriptor = ::open("/proc/self/cmdline", O_RDONLY | O_CLOEXEC);
            if (file_descriptor < 0)
                throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open /proc/self/cmdline");
            SCOPE_EXIT({
                /// Opened read-only right above: a failing `close` can only mean a bug in this scope.
                [[maybe_unused]] int err = ::close(file_descriptor);
                chassert(!err);
            });

            char buffer[4096];
            while (true)
            {
                ssize_t bytes_read = ::read(file_descriptor, buffer, sizeof(buffer));
                if (bytes_read < 0)
                {
                    if (errno == EINTR)
                        continue;
                    throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read /proc/self/cmdline");
                }
                if (bytes_read == 0)
                    break;
                data.append(buffer, static_cast<size_t>(bytes_read));
            }

            /// Every argument is terminated by a zero byte; make sure the last one is too.
            if (!data.empty() && data.back() != '\0')
                data.push_back('\0');
            for (size_t position = 0; position < data.size(); position = data.find('\0', position) + 1)
                argv.push_back(data.data() + position);
            argv.push_back(nullptr);
        }

        [[nodiscard]] int argc() const { return static_cast<int>(argv.size() - 1); }
    };

    ProcessArguments & processArguments()
    {
        static ProcessArguments arguments;
        return arguments;
    }

    size_t pageSize()
    {
        static const size_t page_size = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
        return page_size;
    }

    uint64_t roundDownToPage(uint64_t value)
    {
        return value & ~(pageSize() - 1);
    }

    uint64_t roundUpToPage(uint64_t value)
    {
        return roundDownToPage(value + pageSize() - 1);
    }

    /// The largest alignment of a loadable segment we honor. Real objects use at most 64 KiB (the largest page
    /// size of AArch64), sometimes 2 MiB for huge pages.
    constexpr uint64_t MAX_SEGMENT_ALIGNMENT = 1ULL << 30;

#if defined(__aarch64__)
    /// Branch target identification (BTI) on AArch64: the protection bit marking guarded pages, the hardware
    /// capability bit, and the GNU property that marks an object compiled with BTI landing pads.
    constexpr int PROTECTION_BRANCH_TARGET_IDENTIFICATION = 0x10;   /// PROT_BTI
    constexpr uint64_t HARDWARE_CAPABILITY_2_BTI = 1ULL << 17;      /// HWCAP2_BTI
    constexpr uint32_t NOTE_GNU_PROPERTY_TYPE = 5;                  /// NT_GNU_PROPERTY_TYPE_0
    constexpr uint32_t GNU_PROPERTY_AARCH64_FEATURE_1_AND = 0xc0000000;
    constexpr uint32_t GNU_PROPERTY_AARCH64_FEATURE_1_BTI = 1U << 0;
    constexpr uint64_t MAX_GNU_PROPERTY_NOTE_SIZE = 1ULL << 16;

    bool systemSupportsBranchTargetIdentification()
    {
        static const bool supported = (::getauxval(AT_HWCAP2) & HARDWARE_CAPABILITY_2_BTI) != 0;
        return supported;
    }

    template <typename T>
    T readUnaligned(const std::byte * data)
    {
        T value;
        std::memcpy(&value, data, sizeof(value));
        return value;
    }

    /// Whether the `PT_GNU_PROPERTY` note (read from the file into `note`) marks the object as BTI-compatible.
    bool noteHasBranchTargetIdentification(std::span<const std::byte> note)
    {
        size_t position = 0;
        while (note.size() - position >= 12)
        {
            uint32_t name_size = readUnaligned<uint32_t>(note.data() + position);
            uint32_t descriptor_size = readUnaligned<uint32_t>(note.data() + position + 4);
            uint32_t note_type = readUnaligned<uint32_t>(note.data() + position + 8);
            position += 12;

            /// In a `PT_GNU_PROPERTY` note, the descriptor and the next note start at offsets aligned to 8 bytes.
            uint64_t name_end = (position + uint64_t{name_size} + 7) & ~uint64_t{7};
            uint64_t descriptor_end = (name_end + uint64_t{descriptor_size} + 7) & ~uint64_t{7};
            if (descriptor_end > note.size())
                return false;

            bool is_gnu = name_size == 4 && std::memcmp(note.data() + position, "GNU", 4) == 0;
            if (is_gnu && note_type == NOTE_GNU_PROPERTY_TYPE)
            {
                /// A sequence of properties: type, data size, data padded to 8 bytes.
                size_t property_position = name_end;
                size_t properties_end = name_end + descriptor_size;
                while (properties_end - property_position >= 8)
                {
                    uint32_t property_type = readUnaligned<uint32_t>(note.data() + property_position);
                    uint32_t property_size = readUnaligned<uint32_t>(note.data() + property_position + 4);
                    property_position += 8;
                    /// The data is padded to 8 bytes, and the padding must fit as well: otherwise the position
                    /// would go past the end of the properties, and the loop condition would wrap around.
                    uint64_t padded_property_size = (uint64_t{property_size} + 7) & ~uint64_t{7};
                    if (padded_property_size > properties_end - property_position)
                        return false;
                    if (property_type == GNU_PROPERTY_AARCH64_FEATURE_1_AND && property_size >= 4)
                        return (readUnaligned<uint32_t>(note.data() + property_position) & GNU_PROPERTY_AARCH64_FEATURE_1_BTI) != 0;
                    property_position += padded_property_size;
                }
            }
            position = descriptor_end;
        }
        return false;
    }
#endif

    /// Translate ELF segment permission flags into the mmap/mprotect protection bits. `guard_branches` adds the
    /// branch target identification protection to executable pages (AArch64 only).
    int segmentProtection(uint32_t segment_flags, [[maybe_unused]] bool guard_branches)
    {
        int protection = 0;
        if (segment_flags & SEGMENT_READABLE)
            protection |= PROT_READ;
        if (segment_flags & SEGMENT_WRITABLE)
            protection |= PROT_WRITE;
        if (segment_flags & SEGMENT_EXECUTABLE)
        {
            protection |= PROT_EXEC;
#if defined(__aarch64__)
            if (guard_branches)
                protection |= PROTECTION_BRANCH_TARGET_IDENTIFICATION;
#endif
        }
        return protection;
    }

    /// The GNU hash of a symbol name (the "djb2" hash: h = h * 33 + c, modulo 2^32).
    /// The wrap-around is part of the definition, so compute in 64 bits and truncate explicitly
    /// instead of relying on (well-defined, but sanitizer-reported) unsigned 32-bit overflow.
    uint32_t computeGNUHash(const char * name)
    {
        uint32_t hash = 5381;
        for (const auto * pointer = reinterpret_cast<const unsigned char *>(name); *pointer; ++pointer)
            hash = static_cast<uint32_t>(static_cast<uint64_t>(hash) * 33 + *pointer);
        return hash;
    }

    /// The classic System-V ELF hash of a symbol name.
    uint32_t computeSystemVHash(const char * name)
    {
        uint32_t hash = 0;
        for (const auto * pointer = reinterpret_cast<const unsigned char *>(name); *pointer; ++pointer)
        {
            hash = (hash << 4) + *pointer;
            uint32_t high_bits = hash & 0xf0000000u;
            if (high_bits)
                hash ^= high_bits >> 24;
            hash &= ~high_bits;
        }
        return hash;
    }

#if defined(__aarch64__)
    /// The second argument of an IFUNC resolver on AArch64, as `__ifunc_arg_t` in `<sys/ifunc.h>`.
    struct IndirectFunctionArgument
    {
        uint64_t size;
        uint64_t hardware_capabilities;
        uint64_t hardware_capabilities2;
    };

    /// `_IFUNC_ARG_HWCAP`: tells the resolver that its second argument points to `IndirectFunctionArgument`.
    constexpr uint64_t INDIRECT_FUNCTION_ARGUMENT_FLAG = 1ULL << 62;
#endif

    /// Call the resolver of an indirect function (IFUNC) and return the real address it selects.
    /// The arguments follow the ABI of the system dynamic linker: on x86-64 the resolver gets the hardware
    /// capability bitmask (which resolvers usually ignore); on AArch64 it gets the bitmask tagged with
    /// `_IFUNC_ARG_HWCAP` and a pointer to a populated `__ifunc_arg_t`.
    void * callIndirectFunctionResolver(uint64_t resolver_address)
    {
#if defined(__aarch64__)
        using ResolverFunction = void * (*)(uint64_t hardware_capabilities, const IndirectFunctionArgument * argument);
        auto resolver = reinterpret_cast<ResolverFunction>(resolver_address);
        uint64_t hardware_capabilities = ::getauxval(AT_HWCAP);
        const IndirectFunctionArgument argument{sizeof(IndirectFunctionArgument), hardware_capabilities, ::getauxval(AT_HWCAP2)};
        return callLoadedFunction(resolver, hardware_capabilities | INDIRECT_FUNCTION_ARGUMENT_FLAG, &argument);
#else
        using ResolverFunction = void * (*)(uint64_t hardware_capabilities, void * unused);
        auto resolver = reinterpret_cast<ResolverFunction>(resolver_address);
        return callLoadedFunction(resolver, ::getauxval(AT_HWCAP), nullptr);
#endif
    }

    /// The signed offset of `address` from `base` for an error message. A malformed address may be below the base,
    /// and a plain subtraction would wrap around, which is fatal under UBSan.
    std::string signedOffset(uint64_t address, uint64_t base)
    {
        return address >= base ? std::to_string(address - base) : "-" + std::to_string(base - address);
    }
}


LoadedLibrary::LoadedLibrary(std::string path_, std::string requested_name_)
    : file_path(std::move(path_)), requested_name(std::move(requested_name_))
{
}

LoadedLibrary::~LoadedLibrary()
{
    /// Best effort teardown: run finalizers, drop the TLS module, and return the address space.
    try
    {
        runFinalizers();
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }

    if (tls_module_id != 0)
        unregisterThreadLocalModule(tls_module_id);

    if (load_address != nullptr)
        ::munmap(load_address, mapped_size);
}


void LoadedLibrary::mapAndParse()
{
    int file_descriptor = ::open(file_path.c_str(), O_RDONLY | O_CLOEXEC);
    if (file_descriptor < 0)
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open shared library '{}'", file_path);

    /// Everything below must close the descriptor; use a tiny scope guard.
    struct DescriptorCloser
    {
        int descriptor;
        ~DescriptorCloser()
        {
            /// The descriptor is opened read-only right above and nothing writes through it, so
            /// `close` has no buffered data left to report on: a failure here can only mean the
            /// descriptor was already closed or reused, which is a bug in this scope.
            [[maybe_unused]] int err = ::close(descriptor);
            chassert(!err);
        }
    } descriptor_closer{file_descriptor};

    struct stat file_status{};
    if (::fstat(file_descriptor, &file_status) != 0)
        throw Exception(ErrorCodes::CANNOT_FSTAT, "Cannot fstat shared library '{}'", file_path);

    /// Read and validate the ELF header.
    ElfHeader header{};
    if (::pread(file_descriptor, &header, sizeof(header), 0) != static_cast<ssize_t>(sizeof(header)))
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Cannot read ELF header of '{}'", file_path);

    if (std::memcmp(header.identification, "\x7F""ELF", 4) != 0)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "File '{}' is not an ELF object", file_path);
    if (header.identification[ELF_CLASS_INDEX] != ELFCLASS64 || header.identification[ELF_DATA_INDEX] != ELFDATA2LSB)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Only little-endian 64-bit ELF is supported ('{}')", file_path);
    if (header.type != ET_DYN)
        throw Exception(ErrorCodes::CANNOT_DLOPEN, "'{}' is not a shared object (ELF type is not ET_DYN)", file_path);
    if (header.machine != HOST_ELF_MACHINE)
        throw Exception(ErrorCodes::CANNOT_DLOPEN,
            "'{}' was built for a different architecture (ELF machine {}, host expects {})",
            file_path, header.machine, HOST_ELF_MACHINE);

    /// Read the program header table.
    if (header.program_header_entry_size != sizeof(ProgramHeader))
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Unexpected program header entry size in '{}'", file_path);

    std::vector<ProgramHeader> program_headers(header.program_header_count);
    size_t program_headers_bytes = program_headers.size() * sizeof(ProgramHeader);
    if (::pread(file_descriptor, program_headers.data(), program_headers_bytes, header.program_header_offset)
        != static_cast<ssize_t>(program_headers_bytes))
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Cannot read program headers of '{}'", file_path);

    /// On AArch64, executable pages of an object built with branch target identification landing pads are
    /// mapped as guarded pages, as the system dynamic linker does, so that the protection is not lost.
    bool guard_branches = false;
#if defined(__aarch64__)
    if (systemSupportsBranchTargetIdentification())
    {
        for (const auto & segment : program_headers)
        {
            if (segment.type != static_cast<uint32_t>(SegmentType::GNUProperty))
                continue;
            if (segment.file_size > MAX_GNU_PROPERTY_NOTE_SIZE)
                throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                    "Shared object '{}' has a GNU property note of {} bytes, the maximum is {}",
                    file_path, segment.file_size, MAX_GNU_PROPERTY_NOTE_SIZE);
            std::vector<std::byte> note(segment.file_size);
            if (::pread(file_descriptor, note.data(), note.size(), segment.file_offset) != static_cast<ssize_t>(note.size()))
                throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Cannot read the GNU property note of '{}'", file_path);
            guard_branches = noteHasBranchTargetIdentification(note);
            break;
        }
    }
#endif

    /// Map the loadable segments into memory.
    mapSegments(guard_branches, file_descriptor, static_cast<uint64_t>(file_status.st_size), program_headers.data(), program_headers.size());

    /// Locate the dynamic section, the thread-local template, and the read-only-relocations region.
    const DynamicEntry * dynamic_section = nullptr;
    size_t dynamic_entries_count = 0;
    for (const auto & segment : program_headers)
    {
        switch (segment.type)
        {
            case static_cast<uint32_t>(SegmentType::Dynamic):
                dynamic_section = reinterpret_cast<const DynamicEntry *>(load_bias + segment.virtual_address);
                dynamic_entries_count = segment.memory_size / sizeof(DynamicEntry);
                checkMapped(dynamic_section, dynamic_entries_count * sizeof(DynamicEntry), false, "the dynamic section");
                break;
            case static_cast<uint32_t>(SegmentType::ThreadLocalStorage):
                if (segment.file_size > segment.memory_size)
                    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                        "Shared object '{}' has a thread-local template larger in the file than in memory", file_path);
                checkMapped(load_bias + segment.virtual_address, segment.file_size, false, "the thread-local template");
                tls_template = std::span<const std::byte>(
                    reinterpret_cast<const std::byte *>(load_bias + segment.virtual_address), segment.file_size);
                /// The block of each thread is allocated with this size and alignment, so they must be sane:
                /// a huge size would wrap around when rounded up to the alignment.
                if (segment.memory_size > MAX_THREAD_LOCAL_BLOCK_SIZE)
                    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                        "Shared object '{}' has a thread-local block of {} bytes, the maximum is {}",
                        file_path, segment.memory_size, MAX_THREAD_LOCAL_BLOCK_SIZE);
                if (segment.alignment > MAX_THREAD_LOCAL_ALIGNMENT || (segment.alignment & (segment.alignment - 1)) != 0)
                    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                        "Shared object '{}' has an invalid thread-local alignment {}", file_path, segment.alignment);
                tls_memory_size = segment.memory_size;
                tls_alignment = segment.alignment ? segment.alignment : 1;
                break;
            case static_cast<uint32_t>(SegmentType::GNURelocationsReadOnly):
                relro_start = reinterpret_cast<std::byte *>(roundDownToPage(load_bias + segment.virtual_address));
                checkMapped(load_bias + segment.virtual_address, segment.memory_size, true, "the RELRO region");
                relro_size = roundDownToPage(load_bias + segment.virtual_address + segment.memory_size)
                    - reinterpret_cast<uint64_t>(relro_start);
                break;
            default:
                break;
        }
    }

    if (dynamic_section == nullptr)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Shared object '{}' has no dynamic section", file_path);

    parseDynamicSection(dynamic_section, dynamic_entries_count);

    if (shared_object_name.empty())
        shared_object_name = requested_name;

    /// Register the thread-local template so our __tls_get_addr can serve this module's variables.
    if (hasThreadLocalStorage())
        tls_module_id = registerThreadLocalModule(tls_template, tls_memory_size, tls_alignment);
}


void LoadedLibrary::mapSegments(
    bool guard_branches, int file_descriptor, uint64_t file_size, const ProgramHeader * program_headers, size_t program_header_count)
{
    /// Find the address span covered by all PT_LOAD segments.
    bool any_load = false;
    uint64_t lowest_address = 0;
    uint64_t highest_address = 0;
    uint64_t max_alignment = pageSize();
    for (size_t i = 0; i < program_header_count; ++i)
    {
        const ProgramHeader & segment = program_headers[i];
        if (segment.type != static_cast<uint32_t>(SegmentType::Load))
            continue;

        /// The headers come from an untrusted file. Reject every impossible layout before the first mapping:
        /// the file-backed part of each segment is mapped with `MAP_FIXED`, which silently replaces whatever
        /// is mapped there, so it must stay within the reservation computed from the memory sizes below.
        if (segment.file_size > segment.memory_size)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Shared object '{}' has a loadable segment larger in the file ({} bytes) than in memory ({} bytes)",
                file_path, segment.file_size, segment.memory_size);
        if (segment.file_offset % pageSize() != segment.virtual_address % pageSize())
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Shared object '{}' has a loadable segment whose file offset {} and address {} are not congruent modulo the page size",
                file_path, segment.file_offset, segment.virtual_address);
        /// Leave room for rounding up to a page and for adding the load bias.
        constexpr uint64_t max_address = 1ULL << 48;
        if (segment.virtual_address > max_address || segment.memory_size > max_address - segment.virtual_address)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Shared object '{}' has a loadable segment with an out-of-range address {} or size {}",
                file_path, segment.virtual_address, segment.memory_size);
        if (segment.file_offset > file_size || segment.file_size > file_size - segment.file_offset)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Shared object '{}' has a loadable segment at offset {} of {} bytes, past the end of the file ({} bytes)",
                file_path, segment.file_offset, segment.file_size, file_size);

        /// The object may require its segments to be aligned stricter than a page (e.g. a variable declared
        /// with a large alignment, or an object linked for 64 KiB pages and loaded on a 4 KiB system).
        if (segment.alignment > MAX_SEGMENT_ALIGNMENT || (segment.alignment & (segment.alignment - 1)) != 0)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Shared object '{}' has a loadable segment with an invalid alignment {}", file_path, segment.alignment);
        max_alignment = std::max(max_alignment, segment.alignment);

        uint64_t segment_begin = roundDownToPage(segment.virtual_address);
        uint64_t segment_end = roundUpToPage(segment.virtual_address + segment.memory_size);
        if (!any_load)
        {
            lowest_address = segment_begin;
            highest_address = segment_end;
            any_load = true;
        }
        else
        {
            lowest_address = std::min(lowest_address, segment_begin);
            highest_address = std::max(highest_address, segment_end);
        }
    }

    if (!any_load)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "Shared object '{}' has no loadable segments", file_path);

    /// Reserve one contiguous region for the whole object, so segment offsets stay consistent.
    /// The link-time addresses are congruent to the run-time ones modulo the segment alignment only if the load
    /// bias is a multiple of it. `mmap` aligns to a page only, so for a stricter alignment, reserve more and trim
    /// the excess on both sides, as the system dynamic linker does.
    mapped_size = highest_address - lowest_address;
    size_t reservation_size = mapped_size + (max_alignment - pageSize());
    void * reservation = ::mmap(nullptr, reservation_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (reservation == MAP_FAILED)
        throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY,
            "Cannot reserve {} bytes of address space for '{}'", reservation_size, file_path);

    uint64_t reservation_begin = reinterpret_cast<uint64_t>(reservation);
    /// The smallest address within the reservation that makes the load bias a multiple of the alignment.
    /// It is computed from the residues so that nothing wraps around (an unsigned overflow is fatal under UBSan):
    /// the result is `(lowest_address - reservation_begin) mod max_alignment`.
    uint64_t alignment_mask = max_alignment - 1;
    uint64_t misalignment = (max_alignment + (lowest_address & alignment_mask) - (reservation_begin & alignment_mask)) & alignment_mask;
    uint64_t aligned_begin = reservation_begin + misalignment;
    uint64_t reservation_end = reservation_begin + reservation_size;
    uint64_t aligned_end = aligned_begin + mapped_size;
    /// Unmapping a part of our own fresh anonymous reservation cannot fail.
    if (aligned_begin > reservation_begin)
        ::munmap(reservation, aligned_begin - reservation_begin);
    if (reservation_end > aligned_end)
        ::munmap(reinterpret_cast<void *>(aligned_end), reservation_end - aligned_end);

    load_address = reinterpret_cast<std::byte *>(aligned_begin);
    /// The load bias turns link-time (relative) addresses into run-time addresses.
    load_bias = reinterpret_cast<uint64_t>(load_address) - lowest_address;

    /// Map each loadable segment over the reservation.
    for (size_t i = 0; i < program_header_count; ++i)
    {
        const ProgramHeader & segment = program_headers[i];
        if (segment.type != static_cast<uint32_t>(SegmentType::Load))
            continue;

        int protection = segmentProtection(segment.flags, guard_branches);

        /// Memory that is writable and executable at once is how an attacker turns a memory corruption into
        /// code execution. No sane toolchain emits such segments, so refuse them instead of mapping them.
        if ((protection & PROT_WRITE) && (protection & PROT_EXEC))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Shared object '{}' has a segment that is both writable and executable, which is not supported", file_path);

        uint64_t segment_address = load_bias + segment.virtual_address;
        uint64_t mapping_address = roundDownToPage(segment_address);
        uint64_t page_offset = segment_address - mapping_address;
        uint64_t file_mapping_length = segment.file_size + page_offset;

        /// Recorded before mapping, in the order of mapping: a segment replaces the pages it shares with the
        /// segments mapped before it, see `isAccessible`.
        mapped_ranges.push_back(MappedRange{
            .begin = segment_address,
            .end = segment_address + segment.memory_size,
            .page_begin = mapping_address,
            .page_end = roundUpToPage(std::max(segment_address + segment.memory_size, mapping_address + file_mapping_length)),
            .readable = (protection & PROT_READ) != 0,
            .writable = (protection & PROT_WRITE) != 0,
            .executable = (protection & PROT_EXEC) != 0});

        if (file_mapping_length != 0)
        {
            void * mapped = ::mmap(
                reinterpret_cast<void *>(mapping_address), file_mapping_length, protection,
                MAP_PRIVATE | MAP_FIXED, file_descriptor, segment.file_offset - page_offset);
            if (mapped == MAP_FAILED)
                throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                    "Cannot map a segment of '{}' at offset {}", file_path, segment.file_offset);
        }

        /// If the segment is larger in memory than in the file, the extra tail is zero-filled (".bss").
        if (segment.memory_size > segment.file_size)
        {
            uint64_t zero_begin = segment_address + segment.file_size;
            uint64_t zero_end = segment_address + segment.memory_size;

            /// Zero the remainder of the last file-backed page.
            uint64_t last_file_page_end = roundUpToPage(zero_begin);
            if (last_file_page_end > zero_begin)
            {
                uint64_t partial_end = std::min(last_file_page_end, zero_end);
                if (protection & PROT_WRITE)
                {
                    std::memset(reinterpret_cast<void *>(zero_begin), 0, partial_end - zero_begin);
                }
                else
                {
                    /// A read-only segment with a .bss tail is unusual; make it writable (and, meanwhile, not
                    /// executable) just for the memset.
                    uint64_t page_begin = roundDownToPage(zero_begin);
                    if (::mprotect(reinterpret_cast<void *>(page_begin), partial_end - page_begin, PROT_READ | PROT_WRITE) != 0)
                        throw Exception(ErrorCodes::CANNOT_MPROTECT, "Cannot zero the .bss tail of '{}'", file_path);
                    std::memset(reinterpret_cast<void *>(zero_begin), 0, partial_end - zero_begin);
                    if (::mprotect(reinterpret_cast<void *>(page_begin), partial_end - page_begin, protection) != 0)
                        throw Exception(ErrorCodes::CANNOT_MPROTECT, "Cannot restore the protection of the .bss tail of '{}'", file_path);
                }
            }

            /// Map fresh anonymous (already-zeroed) pages for the rest of the .bss.
            if (zero_end > last_file_page_end)
            {
                void * mapped = ::mmap(
                    reinterpret_cast<void *>(last_file_page_end), zero_end - last_file_page_end, protection,
                    MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0);
                if (mapped == MAP_FAILED)
                    throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot map the .bss of '{}'", file_path);
            }
        }
    }
}


bool LoadedLibrary::isAccessible(uint64_t address, uint64_t size, Access access) const
{
    if (size == 0)
        return true;

    auto allows = [access](const MappedRange & range)
    {
        switch (access)
        {
            case Access::Read: return range.readable;
            case Access::Write: return range.readable && range.writable;
            case Access::Execute: return range.executable;
        }
    };

    for (size_t i = 0; i < mapped_ranges.size(); ++i)
    {
        const MappedRange & range = mapped_ranges[i];
        if (address >= range.begin && address < range.end && size <= range.end - address)
        {
            if (!allows(range))
                return false;

            /// A segment mapped later replaces the pages it shares with this one, together with their protection
            /// (segments of an object linked for a smaller page size than the one of the system share pages).
            /// The access is only safe if every such page is accessible in the final mapping.
            uint64_t first_page = roundDownToPage(address);
            uint64_t last_page_end = roundUpToPage(address + size);
            for (size_t j = i + 1; j < mapped_ranges.size(); ++j)
            {
                const MappedRange & later = mapped_ranges[j];
                if (later.page_begin < last_page_end && first_page < later.page_end && !allows(later))
                    return false;
            }
            return true;
        }
    }
    return false;
}


void LoadedLibrary::checkMapped(uint64_t address, uint64_t size, bool writable, const char * what) const
{
    if (isAccessible(address, size, writable ? Access::Write : Access::Read))
        return;
    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
        "Shared object '{}' is malformed: {} ({} bytes at offset {} from the load address) is not within a {} loadable segment",
        file_path, what, size, signedOffset(address, reinterpret_cast<uint64_t>(load_address)), writable ? "writable" : "readable");
}


void LoadedLibrary::checkExecutable(uint64_t address, const char * what) const
{
    if (isAccessible(address, 1, Access::Execute))
        return;
    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
        "Shared object '{}' is malformed: {} (at offset {} from the load address) is not within an executable loadable segment",
        file_path, what, signedOffset(address, reinterpret_cast<uint64_t>(load_address)));
}


const char * LoadedLibrary::stringAt(uint64_t offset) const
{
    /// The string table is checked to end with a zero byte, so every string within it is terminated.
    if (offset >= string_table_size)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
            "String offset {} is out of bounds of the string table ({} bytes) in '{}'", offset, string_table_size, file_path);
    return string_table + offset;
}


const Symbol & LoadedLibrary::symbolAt(uint32_t index) const
{
    if (index >= symbol_count)
    {
        /// Without a System-V hash table, the number of symbols is only known from the GNU hash table, which
        /// does not have to cover the symbols that are not exported: GNU ld writes an empty table with the symbol
        /// offset 1 for an object that exports nothing, even if it has imports. Such an index is accepted as long
        /// as its entries are mapped.
        bool mapped = sysv_hash_table == nullptr
            && isAccessible(reinterpret_cast<uint64_t>(symbol_table + index), sizeof(Symbol), Access::Read)
            && (version_symbols == nullptr
                || isAccessible(reinterpret_cast<uint64_t>(version_symbols + index), sizeof(uint16_t), Access::Read));
        if (!mapped)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "Symbol index {} is out of bounds of the symbol table ({} symbols) in '{}'", index, symbol_count, file_path);
    }
    return symbol_table[index];
}


void LoadedLibrary::parseDynamicSection(const DynamicEntry * dynamic_section, size_t dynamic_entries_count)
{
    /// Addresses that need collecting before the string table is known.
    std::vector<uint64_t> needed_name_offsets;
    std::vector<uint64_t> run_path_offsets;
    std::vector<uint64_t> legacy_run_path_offsets;
    uint64_t shared_object_name_offset = 0;
    bool has_shared_object_name = false;

    const void * version_definitions = nullptr;
    const void * version_needs = nullptr;
    uint16_t version_definitions_count = 0;
    uint16_t version_needs_count = 0;

    uint64_t init_array_size = 0;
    uint64_t fini_array_size = 0;
    const Initializer * init_array_data = nullptr;
    const Finalizer * fini_array_data = nullptr;

    uint64_t plt_relocations_bytes = 0;

    /// The dynamic section is bounded by its `PT_DYNAMIC` segment, and must be terminated with `DT_NULL` within it.
    const DynamicEntry * dynamic_section_end = dynamic_section + dynamic_entries_count;
    const DynamicEntry * entry = dynamic_section;
    for (; entry != dynamic_section_end && entry->tag != static_cast<int64_t>(DynamicTag::Null); ++entry)
    {
        /// Table addresses are link-time addresses and need the load bias; sizes and offsets do not.
        uint64_t biased = load_bias + entry->value;
        switch (static_cast<DynamicTag>(entry->tag))
        {
            case DynamicTag::StringTable:       string_table = reinterpret_cast<const char *>(biased); break;
            case DynamicTag::StringTableSize:   string_table_size = entry->value; break;
            case DynamicTag::SymbolTable:       symbol_table = reinterpret_cast<const Symbol *>(biased); break;
            case DynamicTag::Hash:              sysv_hash_table = reinterpret_cast<const uint32_t *>(biased); break;
            case DynamicTag::GNUHash:           gnu_hash_table = reinterpret_cast<const uint32_t *>(biased); break;

            case DynamicTag::RelocationsWithAddend:     rela_relocations = reinterpret_cast<const RelocationWithAddend *>(biased); break;
            case DynamicTag::RelocationsWithAddendSize: rela_relocations_count = entry->value / sizeof(RelocationWithAddend); break;
            case DynamicTag::PLTRelocations:            plt_relocations = reinterpret_cast<const RelocationWithAddend *>(biased); break;
            case DynamicTag::PLTRelocationsSize:        plt_relocations_bytes = entry->value; break;
            case DynamicTag::PLTRelocationType:
                if (entry->value != DT_RELA)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Shared object '{}' uses REL (not RELA) PLT relocations, which are not supported", file_path);
                break;
            case DynamicTag::RelativeRelocations:       relr_relocations = reinterpret_cast<const uint64_t *>(biased); break;
            case DynamicTag::RelativeRelocationsSize:   relr_relocations_count = entry->value / sizeof(uint64_t); break;

            case DynamicTag::Relocations:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Shared object '{}' uses REL (not RELA) relocations, which are not supported", file_path);

            case DynamicTag::Init:      init_function = reinterpret_cast<Initializer>(biased); break;
            case DynamicTag::Fini:      fini_function = reinterpret_cast<Finalizer>(biased); break;
            case DynamicTag::InitArray: init_array_data = reinterpret_cast<const Initializer *>(biased); break;
            case DynamicTag::FiniArray: fini_array_data = reinterpret_cast<const Finalizer *>(biased); break;
            case DynamicTag::InitArraySize: init_array_size = entry->value; break;
            case DynamicTag::FiniArraySize: fini_array_size = entry->value; break;

            case DynamicTag::Needed:            needed_name_offsets.push_back(entry->value); break;
            case DynamicTag::RunPath:           run_path_offsets.push_back(entry->value); break;
            case DynamicTag::RunPathDeprecated: legacy_run_path_offsets.push_back(entry->value); break;
            case DynamicTag::SharedObjectName:  shared_object_name_offset = entry->value; has_shared_object_name = true; break;

            case DynamicTag::VersionSymbol:          version_symbols = reinterpret_cast<const uint16_t *>(biased); break;
            case DynamicTag::VersionDefinitions:     version_definitions = reinterpret_cast<const void *>(biased); break;
            case DynamicTag::VersionDefinitionsCount: version_definitions_count = static_cast<uint16_t>(entry->value); break;
            case DynamicTag::VersionNeeded:          version_needs = reinterpret_cast<const void *>(biased); break;
            case DynamicTag::VersionNeededCount:     version_needs_count = static_cast<uint16_t>(entry->value); break;

            case DynamicTag::TextRelocations:
                text_relocations = true;
                break;

            case DynamicTag::Symbolic:
                symbolic_binding = true;
                break;
            case DynamicTag::Flags:
                if (entry->value & DF_SYMBOLIC)
                    symbolic_binding = true;
                break;

            default:
                break;
        }
    }

    if (entry == dynamic_section_end)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The dynamic section of '{}' is not terminated by DT_NULL", file_path);

    if (string_table == nullptr || symbol_table == nullptr)
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
            "Shared object '{}' has no string table or symbol table", file_path);

    /// Every table named by the dynamic section must lie within the mapped segments. The string table must
    /// end with a zero byte, so that no string within it runs past its end.
    checkMapped(string_table, string_table_size, false, "the string table");
    if (string_table_size == 0 || string_table[string_table_size - 1] != '\0')
        throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The string table of '{}' is empty or not terminated", file_path);

    if (text_relocations)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Shared object '{}' needs writable-text relocations (DT_TEXTREL), which are not supported", file_path);

    plt_relocations_count = plt_relocations_bytes / sizeof(RelocationWithAddend);
    if (rela_relocations_count != 0)
        checkMapped(rela_relocations, rela_relocations_count * sizeof(RelocationWithAddend), false, "the relocation table");
    if (plt_relocations_count != 0)
        checkMapped(plt_relocations, plt_relocations_count * sizeof(RelocationWithAddend), false, "the PLT relocation table");
    if (relr_relocations_count != 0)
        checkMapped(relr_relocations, relr_relocations_count * sizeof(uint64_t), false, "the RELR relocation table");

    /// These are called directly, so they must be code of this object.
    if (init_function != nullptr)
        checkExecutable(reinterpret_cast<uint64_t>(init_function), "the initialization function (DT_INIT)");
    if (fini_function != nullptr)
        checkExecutable(reinterpret_cast<uint64_t>(fini_function), "the finalization function (DT_FINI)");

    if (init_array_data)
    {
        init_array = std::span<const Initializer>(init_array_data, init_array_size / sizeof(Initializer));
        checkMapped(init_array.data(), init_array.size_bytes(), false, "the initializer array");
    }
    if (fini_array_data)
    {
        fini_array = std::span<const Finalizer>(fini_array_data, fini_array_size / sizeof(Finalizer));
        checkMapped(fini_array.data(), fini_array.size_bytes(), false, "the finalizer array");
    }

    symbol_count = countSymbols();
    checkMapped(symbol_table, symbol_count * sizeof(Symbol), false, "the symbol table");
    if (version_symbols != nullptr)
        checkMapped(version_symbols, symbol_count * sizeof(uint16_t), false, "the symbol version table");

    /// Resolve the collected string-table offsets now that we know where the string table is.

    for (uint64_t offset : needed_name_offsets)
        needed_libraries.push_back(stringAt(offset));
    /// Each `DT_RUNPATH` / `DT_RPATH` entry is a colon-separated list of directories.
    /// Empty components are skipped rather than treated as the current directory.
    auto split_run_paths = [this](const std::vector<uint64_t> & offsets, std::vector<std::string> & directories)
    {
        for (uint64_t offset : offsets)
        {
            const std::string list = stringAt(offset);
            size_t begin = 0;
            while (begin <= list.size())
            {
                size_t end = list.find(':', begin);
                if (end == std::string::npos)
                    end = list.size();
                if (end > begin)
                    directories.push_back(list.substr(begin, end - begin));
                begin = end + 1;
            }
        }
    };
    has_run_path = !run_path_offsets.empty();
    split_run_paths(run_path_offsets, run_paths);
    /// As with the system dynamic linker, `DT_RPATH` is ignored if `DT_RUNPATH` is present.
    if (!has_run_path)
        split_run_paths(legacy_run_path_offsets, legacy_run_paths);
    if (has_shared_object_name)
        shared_object_name = stringAt(shared_object_name_offset);

    buildVersionIndex(version_definitions, version_definitions_count, version_needs, version_needs_count);
}


size_t LoadedLibrary::countSymbols() const
{
    /// The hash tables are validated here, once: their bucket and Bloom filter sizes must be nonzero and the
    /// whole of each table must lie within the mapped segments, so that lookups can use them unchecked.
    uint64_t count = 0;

    /// The System-V hash table records the symbol count directly (its second word is "nchain"). It is used even
    /// when lookups go through the GNU hash table, because the latter does not have to cover every symbol.
    if (sysv_hash_table != nullptr)
    {
        checkMapped(sysv_hash_table, 2 * sizeof(uint32_t), false, "the hash table");
        uint64_t bucket_count = sysv_hash_table[0];
        uint64_t chain_count = sysv_hash_table[1];
        if (bucket_count == 0)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The hash table of '{}' has no buckets", file_path);
        checkMapped(sysv_hash_table, (2 + bucket_count + chain_count) * sizeof(uint32_t), false, "the hash table");
        count = chain_count;
    }

    /// The GNU hash table does not; the highest symbol index is found by walking to the end of the longest chain.
    if (gnu_hash_table != nullptr)
    {
        checkMapped(gnu_hash_table, 4 * sizeof(uint32_t), false, "the GNU hash table");
        uint32_t bucket_count = gnu_hash_table[0];
        uint32_t symbol_offset = gnu_hash_table[1];
        uint32_t bloom_word_count = gnu_hash_table[2];
        uint32_t bloom_shift = gnu_hash_table[3];
        if (bucket_count == 0 || bloom_word_count == 0 || bloom_shift >= 32)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "The GNU hash table of '{}' has no buckets, no Bloom filter, or an invalid Bloom filter shift", file_path);
        checkMapped(gnu_hash_table,
            4 * sizeof(uint32_t) + uint64_t{bloom_word_count} * sizeof(uint64_t) + uint64_t{bucket_count} * sizeof(uint32_t),
            false, "the GNU hash table");

        const uint32_t * buckets = gnu_hash_table + 4 + bloom_word_count * (sizeof(uint64_t) / sizeof(uint32_t));
        const uint32_t * chain = buckets + bucket_count;

        uint32_t highest = 0;
        for (uint32_t i = 0; i < bucket_count; ++i)
            highest = std::max(highest, buckets[i]);

        /// A table with no populated bucket has no chain at all.
        uint64_t gnu_count = symbol_offset;
        if (highest >= symbol_offset)
        {
            /// Every chain ends with an entry that has the low bit set. Since all chains are walked forward from a
            /// bucket not past `highest`, every walk in `findDefinedSymbol` ends at or before the end of the chain
            /// that starts at `highest`.
            for (;;)
            {
                const uint32_t * chain_entry = chain + (uint64_t{highest} - symbol_offset);
                checkMapped(chain_entry, sizeof(uint32_t), false, "the GNU hash chain");
                if (*chain_entry & 1)
                    break;
                if (highest == std::numeric_limits<uint32_t>::max())
                    throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The GNU hash chain of '{}' is not terminated", file_path);
                ++highest;
            }
            gnu_count = uint64_t{highest} + 1;
            /// A chain that starts at a lower bucket may begin anywhere before, so the whole range of chain entries
            /// must be mapped, not only the ones walked above.
            checkMapped(chain, (gnu_count - symbol_offset) * sizeof(uint32_t), false, "the GNU hash chain");
        }
        count = std::max(count, gnu_count);
    }

    return count;
}


void LoadedLibrary::buildVersionIndex(
    const void * version_definitions, uint16_t definitions_count,
    const void * version_needs, uint16_t needs_count)
{
    if (version_symbols == nullptr)
        return;

    /// Both the definitions this object provides and the versions it requires are numbered in one index space;
    /// build a single "version index -> version name" table covering both.
    auto ensureSize = [this](size_t index)
    {
        if (index >= version_names_by_index.size())
            version_names_by_index.resize(index + 1);
    };

    if (version_definitions != nullptr)
    {
        const auto * definition = static_cast<const VersionDefinition *>(version_definitions);
        for (uint16_t i = 0; i < definitions_count; ++i)
        {
            checkMapped(definition, sizeof(VersionDefinition), false, "a version definition");
            /// The first auxiliary entry holds the version's own name.
            const auto * aux = reinterpret_cast<const VersionDefinitionAux *>(
                reinterpret_cast<const char *>(definition) + definition->vd_aux);
            checkMapped(aux, sizeof(VersionDefinitionAux), false, "a version definition");
            uint16_t index = definition->vd_ndx & VERSION_INDEX_MASK;
            ensureSize(index);
            version_names_by_index[index] = stringAt(aux->vda_name);

            if (definition->vd_next == 0)
                break;
            definition = reinterpret_cast<const VersionDefinition *>(
                reinterpret_cast<const char *>(definition) + definition->vd_next);
        }
    }

    if (version_needs != nullptr)
    {
        const auto * need = static_cast<const VersionNeed *>(version_needs);
        for (uint16_t i = 0; i < needs_count; ++i)
        {
            checkMapped(need, sizeof(VersionNeed), false, "a version requirement");
            const auto * aux = reinterpret_cast<const VersionNeedAux *>(
                reinterpret_cast<const char *>(need) + need->vn_aux);
            /// The auxiliary entries form a list of `vn_cnt` elements; bounding the walk by it also stops a cycle.
            for (uint16_t j = 0; j < need->vn_cnt; ++j)
            {
                checkMapped(aux, sizeof(VersionNeedAux), false, "a version requirement");
                uint16_t index = aux->vna_other & VERSION_INDEX_MASK;
                ensureSize(index);
                version_names_by_index[index] = stringAt(aux->vna_name);
                if (aux->vna_next == 0)
                    break;
                aux = reinterpret_cast<const VersionNeedAux *>(reinterpret_cast<const char *>(aux) + aux->vna_next);
            }

            if (need->vn_next == 0)
                break;
            need = reinterpret_cast<const VersionNeed *>(reinterpret_cast<const char *>(need) + need->vn_next);
        }
    }
}


const char * LoadedLibrary::versionNameOfSymbol(uint32_t symbol_index) const
{
    if (version_symbols == nullptr)
        return nullptr;
    uint16_t index = version_symbols[symbol_index] & VERSION_INDEX_MASK;
    /// Indices 0 (local) and 1 (global base) mean "no explicit version".
    if (index <= VERSION_GLOBAL || index >= version_names_by_index.size())
        return nullptr;
    const std::string & name = version_names_by_index[index];
    return name.empty() ? nullptr : name.c_str();
}


const Symbol * LoadedLibrary::findDefinedSymbol(const char * name, const VersionRequirement & version) const
{
    const Symbol * best_default = nullptr;

    /// A single lambda checks one candidate index and updates the running best match.
    /// Returns true when an exact version match is found and the search can stop.
    const Symbol * exact_match = nullptr;
    auto consider = [&](uint32_t index) -> bool
    {
        const Symbol & symbol = symbol_table[index];
        /// Local symbols, as well as hidden and internal ones, are not visible to other objects.
        if (!symbol.isDefined() || symbol.binding() == STB_LOCAL || !symbol.isVisibleOutside())
            return false;
        if (std::strcmp(name, symbolName(symbol)) != 0)
            return false;

        bool is_hidden = version_symbols != nullptr && (version_symbols[index] & VERSION_HIDDEN_FLAG);
        const char * candidate_version = versionNameOfSymbol(index);

        if (version.name != nullptr)
        {
            if (candidate_version != nullptr && std::strcmp(candidate_version, version.name) == 0)
            {
                exact_match = &symbol;
                return true;
            }
            /// Like the system dynamic linker, a versioned reference may only fall back to a non-hidden
            /// definition that carries no version name at all. A definition with a different version name
            /// is a different ABI and must not be bound (the system linker reports "version not found").
            if (candidate_version == nullptr && !is_hidden && best_default == nullptr)
                best_default = &symbol;
        }
        else
        {
            /// An unversioned reference binds only to a default definition. A hidden (non-default) version, as
            /// `foo@V1` in contrast to `foo@@V1`, satisfies only a reference to exactly that version.
            if (!is_hidden)
            {
                exact_match = &symbol;
                return true;
            }
        }
        return false;
    };

    if (gnu_hash_table != nullptr)
    {
        uint32_t bucket_count = gnu_hash_table[0];
        uint32_t symbol_offset = gnu_hash_table[1];
        uint32_t bloom_word_count = gnu_hash_table[2];
        uint32_t bloom_shift = gnu_hash_table[3];
        const auto * bloom = reinterpret_cast<const uint64_t *>(gnu_hash_table + 4);
        const uint32_t * buckets = reinterpret_cast<const uint32_t *>(bloom + bloom_word_count);
        const uint32_t * chain = buckets + bucket_count;

        uint32_t name_hash = computeGNUHash(name);

        /// The Bloom filter cheaply rules out names that are certainly absent.
        uint64_t bloom_word = bloom[(name_hash / 64) % bloom_word_count];
        uint64_t bloom_mask = (1ull << (name_hash % 64)) | (1ull << ((name_hash >> bloom_shift) % 64));
        if ((bloom_word & bloom_mask) != bloom_mask)
            return nullptr;

        uint32_t index = buckets[name_hash % bucket_count];
        if (index < symbol_offset)
            return nullptr;
        for (;;)
        {
            /// `symbol_count` was derived from this table, so a well-formed chain always ends before it.
            if (index >= symbol_count)
                throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The GNU hash table of '{}' is malformed", file_path);
            uint32_t chain_hash = chain[index - symbol_offset];
            /// The chain stores hashes with the low bit reserved as an end-of-chain flag.
            if (((chain_hash ^ name_hash) >> 1) == 0 && consider(index))
                return exact_match;
            if (chain_hash & 1)
                break;
            ++index;
        }
    }
    else if (sysv_hash_table != nullptr)
    {
        uint32_t bucket_count = sysv_hash_table[0];
        const uint32_t * buckets = sysv_hash_table + 2;
        const uint32_t * chain = buckets + bucket_count;
        uint32_t name_hash = computeSystemVHash(name);
        /// Bounding the walk by the number of symbols stops a malformed chain that forms a cycle.
        size_t steps = 0;
        for (uint32_t index = buckets[name_hash % bucket_count]; index != STN_UNDEF; index = chain[index])
        {
            ++steps;
            if (index >= symbol_count || steps > symbol_count)
                throw Exception(ErrorCodes::CANNOT_PARSE_ELF, "The hash table of '{}' is malformed", file_path);
            if (consider(index))
                return exact_match;
        }
    }

    return exact_match ? exact_match : best_default;
}


ResolvedSymbol LoadedLibrary::lookup(const char * name, const VersionRequirement & version) const
{
    const Symbol * symbol = findDefinedSymbol(name, version);
    if (symbol == nullptr)
        return {};
    return ResolvedSymbol{this, symbol, reinterpret_cast<void *>(runtimeValueOfSymbol(*symbol)), true};
}


void * LoadedLibrary::addressOfSymbol(const Symbol & symbol) const
{
    uint64_t address = runtimeValueOfSymbol(symbol);
    if (symbol.isIndirectFunction() && symbol.isDefined())
    {
        checkExecutable(address, "the resolver of an indirect function");
        return callIndirectFunctionResolver(address);
    }
    return reinterpret_cast<void *>(address);
}


void * ResolvedSymbol::finalAddress() const
{
    if (isIndirectFunction())
        return library->addressOfSymbol(*symbol);
    return address;
}


VersionRequirement LoadedLibrary::importedSymbolVersion(uint32_t symbol_index) const
{
    VersionRequirement requirement;
    requirement.weak = symbolAt(symbol_index).isWeak();
    requirement.name = versionNameOfSymbol(symbol_index);
    return requirement;
}


ResolvedSymbol LoadedLibrary::resolveForRelocation(uint32_t symbol_index, const SymbolResolver & resolver, bool is_copy)
{
    const Symbol & symbol = symbolAt(symbol_index);
    const char * name = symbolName(symbol);

    ResolvedSymbol own_definition{this, &symbol, reinterpret_cast<void *>(runtimeValueOfSymbol(symbol)), true};

    /// A local definition is bound directly; it is not visible to (and need not be searched for in) the scope.
    /// The same holds for a definition with protected, hidden or internal visibility: the ELF rules require
    /// that references from the defining object bind to its own symbol, so a definition of the same name in an
    /// object that comes earlier in the scope must not preempt it.
    if (symbol.isDefined() && symbol.bindsLocally())
        return own_definition;

    /// An object linked with `-Bsymbolic` (DT_SYMBOLIC or DF_SYMBOLIC) binds its references to its own
    /// definitions first, before the scope, like the system dynamic linker does. A copy relocation is the
    /// exception: it copies the data from another object, never from the object itself.
    if (symbolic_binding && !is_copy && symbol.isDefined())
        return own_definition;

    ResolvedSymbol resolved = resolver(name, importedSymbolVersion(symbol_index));
    if (resolved)
    {
        /// The binding stays in this object (in its GOT, or as copied data), so the defining object must outlive it.
        if (resolved.library != nullptr && resolved.library != this)
            relocation_dependencies.insert(resolved.library);
        return resolved;
    }

    /// A definition present here but absent from the scope resolves to itself.
    if (symbol.isDefined())
        return own_definition;

    /// An unresolved weak reference is allowed and evaluates to the null address.
    if (symbol.isWeak())
        return ResolvedSymbol{nullptr, nullptr, nullptr, true};

    const char * version = versionNameOfSymbol(symbol_index);
    throw Exception(ErrorCodes::CANNOT_DLOPEN,
        "Undefined symbol '{}'{}{} required by '{}'",
        name, version ? " version " : "", version ? version : "", file_path);
}


bool LoadedLibrary::applyOneRelocation(
    const RelocationWithAddend & relocation, const SymbolResolver & resolver, bool allow_indirect,
    const std::function<void(const LoadedLibrary *)> & before_indirect_function_resolver)
{
    uint32_t type = relocation.type();
    uint64_t target = load_bias + relocation.offset;
    /// Every relocation writes into the object itself, and never into its read-only segments (DT_TEXTREL is
    /// rejected). A copy relocation writes the size of its symbol, checked below; every other one writes a word.
    if (type != RelocationType::Copy)
        checkMapped(target, sizeof(uint64_t), true, "the target of a relocation");

    if (type == RelocationType::Relative)
    {
        storeWord(target, addAddend(load_bias, relocation.addend));
    }
    else if (type == RelocationType::IndirectRelative)
    {
        if (!allow_indirect)
            return false;
        uint64_t resolver_address = addAddend(load_bias, relocation.addend);
        checkExecutable(resolver_address, "the resolver of an indirect function");
        if (before_indirect_function_resolver)
            before_indirect_function_resolver(this);
        storeWord(target, reinterpret_cast<uint64_t>(callIndirectFunctionResolver(resolver_address)));
    }
    else if (type == RelocationType::GlobalData || type == RelocationType::JumpSlot || type == RelocationType::Direct64)
    {
        ResolvedSymbol resolved = resolveForRelocation(relocation.symbolIndex(), resolver);
        /// The address of an indirect function is whatever its resolver returns, and the resolver belongs to
        /// a library that may not be relocated yet.
        if (resolved.isIndirectFunction())
        {
            if (!allow_indirect)
                return false;
            if (before_indirect_function_resolver)
                before_indirect_function_resolver(resolved.library);
        }
        storeWord(target, addAddend(reinterpret_cast<uint64_t>(resolved.finalAddress()), relocation.addend));
    }
    else if (type == RelocationType::Copy)
    {
        ResolvedSymbol resolved = resolveForRelocation(relocation.symbolIndex(), resolver, true);
        const Symbol & symbol = symbolAt(relocation.symbolIndex());
        /// An unresolved weak reference has no data to copy.
        if (resolved.address == nullptr)
            throw Exception(ErrorCodes::CANNOT_DLOPEN,
                "Cannot apply a copy relocation against the undefined symbol '{}' in '{}'",
                symbolName(symbol), file_path);
        /// The size of the data is known only for a definition in a loaded object, not for a provided symbol.
        if (resolved.library == nullptr || resolved.symbol == nullptr)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot apply a copy relocation against the symbol '{}' in '{}': it is provided by the host",
                symbolName(symbol), file_path);
        checkMapped(target, symbol.size, true, "the target of a copy relocation");
        /// Like the system dynamic linker, copy no more than both definitions have, and only from the mapped
        /// segments of the defining object.
        uint64_t copy_size = std::min(symbol.size, resolved.symbol->size);
        resolved.library->checkMapped(resolved.address, copy_size, false, "the source of a copy relocation");
        std::memcpy(reinterpret_cast<void *>(target), resolved.address, copy_size);
    }
    else if (type == RelocationType::TLSModuleID)
    {
        /// Symbol index 0 means "this module" (the local-dynamic model).
        if (relocation.symbolIndex() == 0)
            storeWord(target, tls_module_id);
        else
        {
            ResolvedSymbol resolved = resolveForRelocation(relocation.symbolIndex(), resolver);
            /// An unresolved weak thread-local reference gets the module id 0, for which the accessor
            /// returns the null address, as for any other unresolved weak reference.
            storeWord(target, resolved.library ? resolved.library->tls_module_id : 0);
        }
    }
    else if (type == RelocationType::TLSModuleOffset)
    {
        /// The module whose per-thread block the offset points into, and the offset itself.
        const LoadedLibrary * module = this;
        /// A negative offset becomes a huge one, which the check against the size of the block below rejects.
        uint64_t offset = static_cast<uint64_t>(relocation.addend);
        if (relocation.symbolIndex() != 0)
        {
            ResolvedSymbol resolved = resolveForRelocation(relocation.symbolIndex(), resolver);
            module = resolved.library;
            if (resolved.symbol)
            {
                /// The whole object the symbol describes must be inside the block, not only its first byte.
                if (module != nullptr && !resolved.symbol->fitsInThreadLocalBlock(module->tls_memory_size))
                    throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                        "A thread-local symbol of {} bytes at offset {} referenced from '{}' does not fit into "
                        "the thread-local block of {} bytes of '{}'",
                        resolved.symbol->size, resolved.symbol->value, file_path, module->tls_memory_size, module->file_path);
                offset = addAddend(resolved.symbol->value, relocation.addend);
            }
        }

        /// The accessor returns the start of the block plus this offset, so it must not point past the block.
        /// The offset may be equal to the size of the block: the addend can form a pointer one past the end of
        /// the last object, which is valid as long as it is not dereferenced.
        /// An unresolved weak reference has no module: the accessor returns the null address for it.
        if (module != nullptr && offset > module->tls_memory_size)
            throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                "A thread-local offset relocation in '{}' points to offset {}, outside of the thread-local block "
                "of {} bytes of '{}'", file_path, offset, module->tls_memory_size, module->file_path);

        storeWord(target, offset);
    }
    else if (type == RelocationType::TLSThreadPointerOffset || type == RelocationType::TLSDescriptor)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "'{}' uses initial-exec or descriptor-based thread-local storage, which this loader does not support "
            "(only the general-dynamic model is available)", file_path);
    }
    else
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Unsupported relocation type {} in '{}'", type, file_path);
    }

    return true;
}


void LoadedLibrary::applyCompactRelativeRelocations()
{
    /// The RELR table is a compact encoding of a long run of R_*_RELATIVE relocations. Each entry is either an
    /// address (low bit clear) that starts a new run, or a bitmap (low bit set) whose bits mark the next 63
    /// pointer-sized slots to be rebased.
    /// The addend of a RELR relocation is stored in the target word itself, and it may be negative (e.g. a pointer
    /// to `__ehdr_start - 1`), so it is added with the same modular arithmetic as the addend of a RELA relocation.
    auto rebase = [&](uint64_t address)
    {
        checkMapped(address, sizeof(uint64_t), true, "the target of a RELR relocation");
        storeWord(address, addAddend(load_bias, static_cast<int64_t>(loadWord(address))));
    };

    /// The address of the slot after the last address entry or bitmap: valid once `has_address` is set.
    uint64_t where = 0;
    bool has_address = false;
    for (size_t i = 0; i < relr_relocations_count; ++i)
    {
        uint64_t entry = relr_relocations[i];
        if ((entry & 1) == 0)
        {
            where = load_bias + entry;
            rebase(where);
            where += sizeof(uint64_t);
            has_address = true;
        }
        else
        {
            if (!has_address)
                throw Exception(ErrorCodes::CANNOT_PARSE_ELF,
                    "The RELR table of '{}' starts with a bitmap instead of an address", file_path);

            uint64_t bitmap = entry >> 1;
            for (uint64_t bit = 0; bitmap != 0; bitmap >>= 1, ++bit)
            {
                if (bitmap & 1)
                    rebase(where + bit * sizeof(uint64_t));
            }
            where += 63 * sizeof(uint64_t);
        }
    }
}


void LoadedLibrary::applyRelocations(const SymbolResolver & resolver)
{
    applyCompactRelativeRelocations();

    /// An indirect function (IFUNC) resolver is code, and it may depend on its object being otherwise fully
    /// relocated. Moreover, the resolver may belong to another object: a `JUMP_SLOT` or `GLOB_DAT` relocation
    /// against an indirect function imported from a dependency runs the resolver of that dependency. So all
    /// such relocations are set aside until every object of the scope has its ordinary relocations applied.
    deferred_indirect_relocations.clear();
    auto apply_table = [&](const RelocationWithAddend * table, size_t count)
    {
        for (size_t i = 0; i < count; ++i)
            if (!applyOneRelocation(table[i], resolver, /* allow_indirect = */ false, {}))
                deferred_indirect_relocations.push_back(&table[i]);
    };

    apply_table(rela_relocations, rela_relocations_count);
    apply_table(plt_relocations, plt_relocations_count);
}


void LoadedLibrary::applyIndirectRelocations(
    const SymbolResolver & resolver, const std::function<void(const LoadedLibrary *)> & before_indirect_function_resolver)
{
    for (const RelocationWithAddend * relocation : deferred_indirect_relocations)
        applyOneRelocation(*relocation, resolver, /* allow_indirect = */ true, before_indirect_function_resolver);

    deferred_indirect_relocations.clear();
    deferred_indirect_relocations.shrink_to_fit();
}


void LoadedLibrary::protectReadOnlyRelocations()
{
    if (relro_start == nullptr || relro_size == 0)
        return;
    if (::mprotect(relro_start, relro_size, PROT_READ) != 0)
        throw Exception(ErrorCodes::CANNOT_MPROTECT, "Cannot protect the RELRO region of '{}'", file_path);
}


void LoadedLibrary::runInitializers(const std::function<bool(uint64_t)> & is_code_in_scope)
{
    if (initializers_ran)
        return;

    /// The arrays hold relocated pointers, which are known only now. Every entry, including those of the finalizers
    /// that run on `close`, must point into code, so that a malformed object is rejected by `open` rather than
    /// called into. Unlike `DT_INIT` and `DT_FINI`, an entry is not necessarily code of this object: a symbolic
    /// relocation binds it to the first definition in the scope, which may be in another object (interposition).
    /// Such an object stays loaded as long as this one, because the relocations of this one are bound to it.
    auto check_entry = [&](uint64_t address, const char * what)
    {
        if (!isAccessible(address, 1, Access::Execute) && !is_code_in_scope(address))
            checkExecutable(address, what);
    };
    for (Initializer function : init_array)
        if (function != nullptr)
            check_entry(reinterpret_cast<uint64_t>(function), "an initializer (DT_INIT_ARRAY)");
    for (Finalizer function : fini_array)
        if (function != nullptr)
            check_entry(reinterpret_cast<uint64_t>(function), "a finalizer (DT_FINI_ARRAY)");

    bool has_initializers = init_function != nullptr
        || std::ranges::any_of(init_array, [](Initializer function) { return function != nullptr; });

    if (has_initializers)
    {
        /// Pass the same arguments as glibc does: the arguments and the environment of the process.
        /// They are read from `/proc` only when there is an initializer to receive them, so that an object
        /// without initializers can be loaded where `/proc` is not mounted.
        ProcessArguments & arguments = processArguments();
        int argc = arguments.argc();
        char ** argv = arguments.argv.data();

        if (init_function != nullptr)
            callLoadedFunction(init_function, argc, argv, environ);

        for (Initializer function : init_array)
            if (function != nullptr)
                callLoadedFunction(function, argc, argv, environ);
    }

    /// Set only now: an object whose initializers did not complete must not have its finalizers run.
    initializers_ran = true;
}


void LoadedLibrary::runFinalizers()
{
    if (finalizers_ran || !initializers_ran)
        return;
    finalizers_ran = true;

    /// Finalizers run in the reverse of initialization order. A finalizer that throws (through a host function it
    /// calls) does not stop the others: the object is unmapped next, so they would never get another chance.
    /// The first exception is rethrown when all of them are done.
    std::exception_ptr first_exception;
    auto run = [&](Finalizer function)
    {
        try
        {
            callLoadedFunction(function);
        }
        catch (...)
        {
            if (!first_exception)
                first_exception = std::current_exception();
        }
    };

    for (auto iterator = fini_array.rbegin(); iterator != fini_array.rend(); ++iterator)
        if (*iterator != nullptr)
            run(*iterator);

    if (fini_function != nullptr)
        run(fini_function);

    if (first_exception)
        std::rethrow_exception(first_exception);
}

}

}
