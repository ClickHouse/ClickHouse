/// The program that a self-extracting executable for Windows begins with: the counterpart of decompressor.cpp.
/// See types.h for the layout of the file. On the first run it decompresses the program it carries, puts it
/// in its own place and runs it, so the program is started the same way before and after that.
///
/// It differs from decompressor.cpp in what Windows does not allow:
///
/// - There is no `exec`. The decompressed program is started as a child process with the same command
///   line and standard handles, and this process waits for it and returns its exit code.
///
/// - A running executable can be renamed, but neither deleted nor overwritten. So this file is renamed to
///   `<name>.compressed`, the decompressed program gets the name, and `<name>.compressed` remains at least
///   until this process exits, which is when the program has finished. Nothing is left to delete it then,
///   so the program deletes it the next time it starts: see `removeSelfExtractingExecutable` in
///   programs/main.cpp. Deleting it from a process that waits for this one to exit was tried, and it does
///   not work on Windows on ARM64: the file stays in use for a moment after the exit there, apparently by
///   the service of the x86-64 emulation.
///
/// All of it happens on the first run only. After that the file is the program itself.

#include <windows.h>

#include <zstd.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cwchar>
#include <string>
#include <vector>

#include <types.h>

namespace
{

/// The fields of FileData and MetaData are little-endian in the file, as is every Windows target.
uint64_t fromLittleEndian(uint64_t x)
{
    return x;
}

/// Messages go to the standard error. As UTF-16 if it is a console, otherwise as UTF-8.
void print(const std::wstring & message)
{
    HANDLE out = GetStdHandle(STD_ERROR_HANDLE);
    if (!out || out == INVALID_HANDLE_VALUE)
        return;

    DWORD written = 0;
    DWORD console_mode = 0;
    if (GetConsoleMode(out, &console_mode))
    {
        WriteConsoleW(out, message.data(), static_cast<DWORD>(message.size()), &written, nullptr);
        return;
    }

    int size = WideCharToMultiByte(CP_UTF8, 0, message.data(), static_cast<int>(message.size()), nullptr, 0, nullptr, nullptr);
    if (size <= 0)
        return;
    std::string utf8(size, '\0');
    WideCharToMultiByte(CP_UTF8, 0, message.data(), static_cast<int>(message.size()), utf8.data(), size, nullptr, nullptr);
    WriteFile(out, utf8.data(), static_cast<DWORD>(utf8.size()), &written, nullptr);
}

std::wstring systemMessage(DWORD code)
{
    wchar_t * text = nullptr;
    DWORD length = FormatMessageW(
        FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
        nullptr, code, 0, reinterpret_cast<wchar_t *>(&text), 0, nullptr);

    std::wstring res = L"error " + std::to_wstring(code);
    if (length && text)
    {
        while (length && (text[length - 1] == L'\r' || text[length - 1] == L'\n' || text[length - 1] == L' '))
            --length;
        res += L": " + std::wstring(text, length);
    }
    if (text)
        LocalFree(text);
    return res;
}

/// Reports the failure of the last system call. Returns false, for `return fail(...)`.
bool fail(const std::wstring & what, DWORD code = GetLastError())
{
    print(L"\nCannot " + what + L": " + systemMessage(code) + L"\n");
    return false;
}

bool failZSTD(size_t code)
{
    std::string name = ZSTD_getErrorName(code);
    print(L"\nCannot decompress: " + std::wstring(name.begin(), name.end()) + L"\n");
    return false;
}

/// The path that this process was started with.
bool getOwnPath(std::wstring & path)
{
    path.resize(MAX_PATH);
    while (true)
    {
        DWORD size = GetModuleFileNameW(nullptr, path.data(), static_cast<DWORD>(path.size()));
        if (size == 0)
            return fail(L"get the path of the executable");
        if (size < path.size())
        {
            path.resize(size);
            return true;
        }
        path.resize(path.size() * 2);
    }
}

/// A file opened for reading and mapped into memory.
struct MappedFile
{
    HANDLE file = INVALID_HANDLE_VALUE;
    HANDLE mapping = nullptr;
    const char * data = nullptr;
    uint64_t size = 0;

    MappedFile() = default;
    MappedFile(const MappedFile &) = delete;
    MappedFile & operator=(const MappedFile &) = delete;

    bool open(const std::wstring & path)
    {
        /// The sharing mode has to allow everything that the file of a running program is already opened for.
        file = CreateFileW(path.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (file == INVALID_HANDLE_VALUE)
            return fail(L"open '" + path + L"'");

        LARGE_INTEGER file_size{};
        if (!GetFileSizeEx(file, &file_size))
            return fail(L"get the size of '" + path + L"'");
        size = static_cast<uint64_t>(file_size.QuadPart);

        mapping = CreateFileMappingW(file, nullptr, PAGE_READONLY, 0, 0, nullptr);
        if (!mapping)
            return fail(L"map '" + path + L"'");

        data = static_cast<const char *>(MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, 0));
        if (!data)
            return fail(L"map '" + path + L"'");

        return true;
    }

    void close()
    {
        if (data)
            UnmapViewOfFile(data);
        if (mapping)
            CloseHandle(mapping);
        if (file != INVALID_HANDLE_VALUE)
            CloseHandle(file);
        data = nullptr;
        mapping = nullptr;
        file = INVALID_HANDLE_VALUE;
    }

    ~MappedFile()
    {
        close();
    }
};

/// Reads the headers of a PE image. Returns false if these bytes do not begin with them.
bool getImageHeaders(const char * data, uint64_t size, IMAGE_NT_HEADERS64 & headers)
{
    if (size < sizeof(IMAGE_DOS_HEADER))
        return false;

    IMAGE_DOS_HEADER dos_header;
    memcpy(&dos_header, data, sizeof(dos_header));
    if (dos_header.e_magic != IMAGE_DOS_SIGNATURE || dos_header.e_lfanew < 0
        || static_cast<uint64_t>(dos_header.e_lfanew) + sizeof(headers) > size)
        return false;

    memcpy(&headers, data + dos_header.e_lfanew, sizeof(headers));
    return headers.Signature == IMAGE_NT_SIGNATURE;
}

/// Whether the file begins with the image of this very program, that is, whether it is still the
/// self-extracting executable and not the program that another process has already put in its place.
/// The loader keeps the headers in memory as they are in the file, apart from the address of the image.
bool isOwnImage(const MappedFile & file)
{
    IMAGE_NT_HEADERS64 in_file;
    if (!getImageHeaders(file.data, file.size, in_file))
        return false;

    /// The headers of a loaded image are within its first page.
    IMAGE_NT_HEADERS64 in_memory;
    if (!getImageHeaders(reinterpret_cast<const char *>(GetModuleHandleW(nullptr)), 4096, in_memory))
        return false;

    return 0 == memcmp(&in_file.FileHeader, &in_memory.FileHeader, sizeof(IMAGE_FILE_HEADER))
        && in_file.OptionalHeader.SizeOfCode == in_memory.OptionalHeader.SizeOfCode
        && in_file.OptionalHeader.SizeOfInitializedData == in_memory.OptionalHeader.SizeOfInitializedData
        && in_file.OptionalHeader.AddressOfEntryPoint == in_memory.OptionalHeader.AddressOfEntryPoint
        && in_file.OptionalHeader.SizeOfImage == in_memory.OptionalHeader.SizeOfImage
        && in_file.OptionalHeader.SizeOfHeaders == in_memory.OptionalHeader.SizeOfHeaders
        && in_file.OptionalHeader.CheckSum == in_memory.OptionalHeader.CheckSum;
}

bool writeAll(HANDLE file, const char * data, uint64_t size, const std::wstring & path)
{
    while (size)
    {
        DWORD to_write = static_cast<DWORD>(size < (1U << 30) ? size : (1U << 30));
        DWORD written = 0;
        if (!WriteFile(file, data, to_write, &written, nullptr))
            return fail(L"write to '" + path + L"'");
        data += written;
        size -= written;
    }
    return true;
}

/// Decompresses the frames in [begin, end) of the input into a new file of `size` bytes.
bool decompressFile(const MappedFile & input, uint64_t begin, uint64_t end, uint64_t size, const std::wstring & path)
{
    HANDLE output = CreateFileW(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (output == INVALID_HANDLE_VALUE)
        return fail(L"create '" + path + L"'");

    ZSTD_DCtx * context = ZSTD_createDCtx();
    std::vector<char> block;
    bool ok = context != nullptr;
    if (!ok)
        print(L"\nCannot decompress: no memory\n");

    uint64_t position = begin;
    uint64_t remaining_size = size;
    while (ok && position < end)
    {
        size_t compressed_size = ZSTD_findFrameCompressedSize(input.data + position, end - position);
        if (ZSTD_isError(compressed_size))
        {
            ok = failZSTD(compressed_size);
            break;
        }

        unsigned long long decompressed_size = ZSTD_getFrameContentSize(input.data + position, compressed_size);
        if (decompressed_size == ZSTD_CONTENTSIZE_ERROR || decompressed_size == ZSTD_CONTENTSIZE_UNKNOWN
            || decompressed_size > remaining_size)
        {
            print(L"\nCannot decompress: the size of a block is wrong\n");
            ok = false;
            break;
        }

        block.resize(decompressed_size);
        size_t res = ZSTD_decompressDCtx(context, block.data(), block.size(), input.data + position, compressed_size);
        if (ZSTD_isError(res))
        {
            ok = failZSTD(res);
            break;
        }

        ok = writeAll(output, block.data(), res, path);
        position += compressed_size;
        remaining_size -= res;
        print(L".");
    }

    if (ok && remaining_size)
    {
        print(L"\nCannot decompress: the data is shorter than the file\n");
        ok = false;
    }

    if (context)
        ZSTD_freeDCtx(context);

    /// The program is going to replace the compressed file, so it has to be on disk before that.
    if (ok && !FlushFileBuffers(output))
        ok = fail(L"write '" + path + L"' to disk");

    CloseHandle(output);
    if (!ok)
        DeleteFileW(path.c_str());
    return ok;
}

std::wstring fromUTF8(const char * data, size_t size)
{
    int length = MultiByteToWideChar(CP_UTF8, 0, data, static_cast<int>(size), nullptr, 0);
    if (length <= 0)
        return {};
    std::wstring res(length, L'\0');
    MultiByteToWideChar(CP_UTF8, 0, data, static_cast<int>(size), res.data(), length);
    return res;
}

/// If the file at `path` is still the self-extracting executable, decompresses what it carries and
/// replaces it with the program: the self-extracting executable is at `<path>.compressed` then.
/// Sets `has_program` to whether there is a program at `path` to run.
bool decompress(const std::wstring & path, bool & has_program)
{
    const std::wstring compressed_path = path + L".compressed";
    const std::wstring decompressed_path = path + L".decompressed";

    size_t name_position = path.find_last_of(L"\\/");
    const std::wstring directory = name_position == std::wstring::npos ? L"." : path.substr(0, name_position);
    const std::wstring name = name_position == std::wstring::npos ? path : path.substr(name_position + 1);

    MappedFile input;
    if (!input.open(path))
        return false;

    if (!isOwnImage(input))
    {
        /// Another process, started from the same file at the same time, has done it already.
        has_program = true;
        return true;
    }

    print(L"Decompressing the binary");

    /// The description of the files is at the end, see types.h
    MetaData metadata;
    if (input.size < sizeof(metadata))
    {
        print(L"\nThere is no compressed data in '" + path + L"'\n");
        return false;
    }
    memcpy(&metadata, input.data + input.size - sizeof(metadata), sizeof(metadata));

    const uint64_t number_of_files = fromLittleEndian(metadata.number_of_files);
    const uint64_t description_end = input.size - sizeof(metadata);
    uint64_t position = fromLittleEndian(metadata.start_of_files_data);

    struct File
    {
        FileData info;
        std::wstring name;
    };
    std::vector<File> files;
    uint64_t decompressed_size = 0;

    for (uint64_t i = 0; i < number_of_files; ++i)
    {
        File file;
        if (position > description_end || description_end - position < sizeof(FileData))
        {
            print(L"\nThere is no compressed data in '" + path + L"'\n");
            return false;
        }
        memcpy(&file.info, input.data + position, sizeof(FileData));
        position += sizeof(FileData);

        const uint64_t name_length = fromLittleEndian(file.info.name_length);
        if (description_end - position < name_length
            || fromLittleEndian(file.info.start) > fromLittleEndian(file.info.end)
            || fromLittleEndian(file.info.end) > description_end)
        {
            print(L"\nThere is no compressed data in '" + path + L"'\n");
            return false;
        }
        /// The name is stored with its terminating zero byte.
        file.name = fromUTF8(input.data + position, strnlen(input.data + position, name_length));
        position += name_length;

        decompressed_size += fromLittleEndian(file.info.uncompressed_size);
        files.push_back(std::move(file));
    }

    ULARGE_INTEGER available{};
    if (!GetDiskFreeSpaceExW(directory.c_str(), &available, nullptr, nullptr))
        return fail(L"get the free space in '" + directory + L"'");
    if (available.QuadPart < decompressed_size)
    {
        print(L"\nNot enough space for decompression. Have " + std::to_wstring(available.QuadPart)
            + L", need " + std::to_wstring(decompressed_size) + L"\n");
        return false;
    }

    for (const auto & file : files)
    {
        /// The program to run takes the name of this file, whatever name it had when it was compressed.
        const bool is_program = file.info.exec || 0 == _wcsicmp(file.name.c_str(), name.c_str());
        if (is_program && has_program)
        {
            print(L"\nThere is more than one program in '" + path + L"'\n");
            return false;
        }
        has_program = has_program || is_program;

        const std::wstring output_path = is_program ? decompressed_path : directory + L"\\" + file.name;
        if (!decompressFile(input, fromLittleEndian(file.info.start), fromLittleEndian(file.info.end),
                fromLittleEndian(file.info.uncompressed_size), output_path))
            return false;
    }

    print(L"\n");
    input.close();

    if (!has_program)
        return true;

    if (!MoveFileExW(path.c_str(), compressed_path.c_str(), MOVEFILE_REPLACE_EXISTING))
    {
        fail(L"rename '" + path + L"' to '" + compressed_path + L"'");
        DeleteFileW(decompressed_path.c_str());
        return false;
    }

    if (!MoveFileExW(decompressed_path.c_str(), path.c_str(), 0))
    {
        fail(L"rename '" + decompressed_path + L"' to '" + path + L"'");
        MoveFileExW(compressed_path.c_str(), path.c_str(), 0);
        DeleteFileW(decompressed_path.c_str());
        return false;
    }

    return true;
}

/// Only one of the processes started from the same file at the same time decompresses it.
HANDLE lock(const std::wstring & path)
{
    std::wstring upper_path = path;
    CharUpperBuffW(upper_path.data(), static_cast<DWORD>(upper_path.size()));

    /// The name of a mutex cannot contain a path, so it contains a hash of it (FNV-1a).
    uint64_t hash = 0xcbf29ce484222325ULL;
    for (wchar_t c : upper_path)
    {
        hash ^= static_cast<uint16_t>(c);
        hash *= 0x100000001b3ULL;
    }

    const std::wstring name = L"Local\\ClickHouseSelfExtractingExecutable-" + std::to_wstring(hash);
    HANDLE mutex = CreateMutexW(nullptr, FALSE, name.c_str());
    if (!mutex)
    {
        fail(L"create a mutex");
        return nullptr;
    }

    /// If the previous owner did not release it, it did not finish, and the state on disk is as it left it:
    /// either nothing has been renamed yet, or everything has.
    DWORD res = WaitForSingleObject(mutex, INFINITE);
    if (res != WAIT_OBJECT_0 && res != WAIT_ABANDONED)
    {
        fail(L"wait for a mutex");
        CloseHandle(mutex);
        return nullptr;
    }
    return mutex;
}

/// The program that this process runs, for `handleConsoleEvent`.
std::atomic<HANDLE> program_process{nullptr};

/// The events of the console are for the program, which receives them as well, being in the same console.
/// This process only has to live as long as the program does. So it ignores Ctrl+C and Ctrl+Break. After
/// the other events (the console is closed, the user logs off, the system shuts down) Windows terminates
/// a process as soon as its handler returns, so the handler waits for the program to finish: the program
/// has as much time for it as when it is run directly.
BOOL WINAPI handleConsoleEvent(DWORD event)
{
    HANDLE process = program_process.load();
    if (event != CTRL_C_EVENT && event != CTRL_BREAK_EVENT && process)
        WaitForSingleObject(process, INFINITE);
    return TRUE;
}

/// A copy of the handle that a child process can inherit. The handle itself may be not inheritable.
HANDLE makeInheritable(HANDLE handle)
{
    HANDLE res = nullptr;
    if (!handle || handle == INVALID_HANDLE_VALUE
        || !DuplicateHandle(GetCurrentProcess(), handle, GetCurrentProcess(), &res, 0, TRUE, DUPLICATE_SAME_ACCESS))
        return nullptr;
    return res;
}

/// Creates the job that the program runs in.
///
/// If this process is terminated, the job is closed, and the program is terminated as well, as if it were
/// the same process.
///
/// The program takes its memory limit from the job that it is in (see `getWindowsJobObjectMemoryLimit` in
/// base/base/getMemoryAmount.cpp), and it can only ask about the innermost one, which is this new job. So
/// if this process is in a job with a memory limit, e.g. the job of a container, the new job repeats that
/// limit: the program sees what it sees when it is run directly. It does not change what is allowed,
/// because the outer job applies its limit to the processes of the new one as well.
///
/// A process that the program starts outside of the job on purpose, with `CREATE_BREAKAWAY_FROM_JOB`, is
/// allowed to leave it: this is the daemon of `clickhouse server --daemon`, which has to stay after the
/// process that has started it, and so after this one. It leaves only this job and not an outer one that
/// does not allow it.
HANDLE createJob()
{
    HANDLE job = CreateJobObjectW(nullptr, nullptr);
    if (!job)
    {
        fail(L"create a job object");
        return nullptr;
    }

    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK;

    /// It fails if this process is not in a job, which is the usual case.
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION outer_limits{};
    if (QueryInformationJobObject(nullptr, JobObjectExtendedLimitInformation, &outer_limits, sizeof(outer_limits), nullptr))
    {
        if (outer_limits.BasicLimitInformation.LimitFlags & JOB_OBJECT_LIMIT_JOB_MEMORY)
        {
            limits.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
            limits.JobMemoryLimit = outer_limits.JobMemoryLimit;
        }
        if (outer_limits.BasicLimitInformation.LimitFlags & JOB_OBJECT_LIMIT_PROCESS_MEMORY)
        {
            limits.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_PROCESS_MEMORY;
            limits.ProcessMemoryLimit = outer_limits.ProcessMemoryLimit;
        }
    }

    if (!SetInformationJobObject(job, JobObjectExtendedLimitInformation, &limits, sizeof(limits)))
    {
        fail(L"set the limits of a job object");
        CloseHandle(job);
        return nullptr;
    }

    return job;
}

/// Runs the program with the command line of this process and waits for it.
bool run(const std::wstring & path, DWORD & exit_code)
{
    /// It is never closed: the program is terminated when it is.
    HANDLE job = createJob();
    if (!job)
        return false;

    SetConsoleCtrlHandler(handleConsoleEvent, TRUE);

    STARTUPINFOW startup_info{};
    startup_info.cb = sizeof(startup_info);
    startup_info.dwFlags = STARTF_USESTDHANDLES;
    startup_info.hStdInput = makeInheritable(GetStdHandle(STD_INPUT_HANDLE));
    startup_info.hStdOutput = makeInheritable(GetStdHandle(STD_OUTPUT_HANDLE));
    startup_info.hStdError = makeInheritable(GetStdHandle(STD_ERROR_HANDLE));

    /// CreateProcessW may modify the command line.
    std::wstring command_line = GetCommandLineW();

    PROCESS_INFORMATION process{};
    if (!CreateProcessW(path.c_str(), command_line.data(), nullptr, nullptr, TRUE, CREATE_SUSPENDED, nullptr, nullptr, &startup_info, &process))
        return fail(L"run '" + path + L"'");

    if (!AssignProcessToJobObject(job, process.hProcess))
    {
        fail(L"put '" + path + L"' into a job object");
        TerminateProcess(process.hProcess, 1);
        return false;
    }
    program_process.store(process.hProcess);
    ResumeThread(process.hThread);
    CloseHandle(process.hThread);

    /// The program reads and writes them from now on, not this process.
    for (HANDLE handle : {startup_info.hStdInput, startup_info.hStdOutput, startup_info.hStdError})
        if (handle)
            CloseHandle(handle);

    /// The handle is not closed: `handleConsoleEvent` may be waiting for it, and this process exits anyway.
    WaitForSingleObject(process.hProcess, INFINITE);
    if (!GetExitCodeProcess(process.hProcess, &exit_code))
        return fail(L"get the exit code of '" + path + L"'");
    return true;
}

}

int main()
{
    std::wstring path;
    if (!getOwnPath(path))
        return 1;

    HANDLE mutex = lock(path);
    if (!mutex)
        return 1;

    bool has_program = false;
    bool decompressed = decompress(path, has_program);

    ReleaseMutex(mutex);
    CloseHandle(mutex);

    if (!decompressed)
    {
        print(L"Error happened during decompression.\n");
        return 1;
    }

    if (!has_program)
    {
        print(L"No target executable - decompression only was performed.\n");
        return 0;
    }

    DWORD exit_code = 1;
    if (!run(path, exit_code))
        return 1;
    return static_cast<int>(exit_code);
}
