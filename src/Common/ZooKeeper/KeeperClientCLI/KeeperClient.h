#pragma once

#include <array>

#include <Common/ZooKeeper/KeeperClientCLI/Commands.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/Names.h>
#include <future>
#include <unordered_map>


namespace DB
{

class WriteBuffer;

/// `constexpr` so that including this header costs no static initializer.
constexpr std::array<const char *, 31> four_letter_word_commands
    {
        "ruok", "mntr", "srvr", "stat", "srst", "conf",
        "cons", "crst", "envi", "dirs", "isro", "wchs",
        "wchc", "wchp", "dump", "csnp", "lgif", "rqld",
        "rclc", "clrs", "ftfl", "ydld", "pfev", "lgrq",
        "rcfg", "rcvr", "apiv", "jmst", "jmfp", "jmep",
        "jmdp",
    };

/// Format a ZooKeeper node name for display and round-tripping through the parser.
/// Returns the name bare when it contains no special characters, or wrapped in
/// single quotes with \' and \\ escaping otherwise. The result is always parseable
/// by parseKeeperArg (either as a bare token or as an inline quoted segment).
/// Used by both `ls` output and tab completion.
String formatKeeperNodeName(const String & name);

class KeeperClientBase
{
public:
    /// The results of the commands are written to `cout_` and the error messages to `cerr_`; both can be the same buffer.
    /// Every message is flushed (with `next`) as soon as it is complete, so the caller does not have to flush
    /// and the output to both buffers appears in the order in which it was written.
    KeeperClientBase(WriteBuffer & cout_, WriteBuffer & cerr_);

    String getAbsolutePath(const String & relative) const;

    void askConfirmation(const String & prompt, std::function<void()> && callback);

    virtual String executeFourLetterCommand(const String & command);

    zkutil::ZooKeeperPtr zookeeper;
    String cwd = "/";
    std::function<void()> confirmation_callback;
    bool ask_confirmation = true;

    /// Defined out of line: a definition in the header gives every shared object its own copy.
    static std::map<String, Command> commands;

    std::unordered_map<String, std::future<Coordination::WatchResponse>> watches;

    WriteBuffer & cout;
    WriteBuffer & cerr;

    void processQueryText(const String & text);

    virtual ~KeeperClientBase() = default;

protected:

    void loadCommands(std::vector<Command> && new_commands);

    bool waiting_confirmation = false;

    std::vector<String> registered_commands_and_four_letter_words;
};

}
