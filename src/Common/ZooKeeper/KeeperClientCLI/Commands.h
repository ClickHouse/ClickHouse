#pragma once

#include <Common/ZooKeeper/KeeperClientCLI/Parser.h>

namespace DB
{

class KeeperClientBase;

class IKeeperClientCommand
{
public:
    static const String name;

    virtual bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const = 0;

    virtual void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const = 0;

    [[nodiscard]] virtual String getHelpMessage() const = 0;

    [[nodiscard]] virtual String getName() const = 0;

    virtual ~IKeeperClientCommand() = default;

    [[nodiscard]] String generateHelpString() const
    {
        String n = getName();
        return fmt::vformat(getHelpMessage(), fmt::make_format_args(n));
    }

};

using Command = std::shared_ptr<IKeeperClientCommand>;


class LSCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "ls"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} [path] [watch_id] -- Lists the nodes for the given path (default: cwd). Optionally sets a watch"; }
};

static constexpr uint32_t LSR_DEFAULT_LIMIT = 1000000;

class LSRCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "lsr"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return fmt::format("{{}} [path] [limit] -- Recursively lists descendant paths. Default path: cwd, default limit: {}", LSR_DEFAULT_LIMIT);
    }
};

class CDCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "cd"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} [path] -- Changes the working path (default `.`)"; }
};

class SetCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "set"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <path> <value> [version] -- Updates the node's value. Only updates if version matches (default: -1)";
    }
};

class CreateCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "create"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> <value> [mode] -- Creates new node with the set value"; }
};

class TouchCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "touch"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> -- Creates new node with an empty string as value. Doesn't throw an exception if the node already exists"; }
};

class IncrementCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "increment"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <path> [delta] [<placeholder> <path to create> [value]] -- Increments the number in the node by delta (default: 1) "
               "and prints the new value. Creates the node with the value delta - 1 if it does not exist. "
               "With a placeholder, creates another node in the same transaction, with the new value instead of the placeholder in its path and value";
    }
};

class GetCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "get"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> [watch_id] -- Returns the node's value. Optionally sets a watch"; }
};

class ExistsCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "exists"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> [watch_id] -- Returns `1` if node exists, `0` otherwise. Optionally sets a watch"; }
};

class GetStatCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "get_stat"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} [path] -- Returns the node's stat (default `.`)"; }
};

class FindSuperNodes : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "find_super_nodes"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <threshold> [path] -- Finds nodes with number of children larger than some threshold for the given path (default `.`)";
    }
};

class DeleteStaleBackups : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "delete_stale_backups"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} -- Deletes ClickHouse nodes used for backups that are now inactive";
    }
};

class FindBigFamily : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "find_big_family"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} [path] [n] -- Returns the top n nodes with the biggest family in the subtree (default path = `.` and n = 10)";
    }
};

class RMCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "rm"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> [version] -- Removes the node only if version matches (default: -1)"; }
};

class RMRCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "rmr"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> [limit] -- Recursively deletes path if the subtree size is smaller than the limit. Confirmation required (default limit = 100)"; }
};

class ReconfigCommand : public IKeeperClientCommand
{
    enum class Operation : UInt8
    {
        ADD = 0,
        REMOVE = 1,
        SET = 2,
    };

    [[nodiscard]] String getName() const override { return "reconfig"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <add|remove|set> \"<arg>\" [version] -- Reconfigure Keeper cluster. See https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper#reconfiguration"; }
};

class SyncCommand: public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "sync"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <path> -- Synchronizes node between processes and leader"; }
};

class HelpCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "help"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} [command] -- Prints this message, or the help for the given command"; }
};

class FourLetterWordCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "flwc"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <command> -- Executes four-letter-word command"; }
};

class GetDirectChildrenNumberCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "get_direct_children_number"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} [path] -- Get numbers of direct children nodes under a specific path";
    }
};

class GetAllChildrenNumberCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "get_all_children_number"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} [path] -- Get all numbers of children nodes under a specific path";
    }
};

class CPCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "cp"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <src> <dest> -- Copies 'src' node to 'dest' path.";
    }
};

class CPRCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "cpr"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <src> <dest> -- Copies 'src' node subtree to 'dest' path.";
    }
};

class MVCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "mv"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <src> <dest> -- Moves 'src' node to the 'dest' path.";
    }
};

class MVRCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "mvr"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} <src> <dest> -- Moves 'src' node subtree to 'dest' path.";
    }
};

class WaitWatchCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "watch"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override { return "{} <watch_id> [timeout_seconds] -- Waits for watch event and prints the response"; }
};

class GetAclCommand : public IKeeperClientCommand
{
    [[nodiscard]] String getName() const override { return "get_acl"; }

    bool parse(IParser::Pos & pos, boost::intrusive_ptr<ASTKeeperQuery> & node, Expected & expected) const override;

    void execute(const ASTKeeperQuery * query, KeeperClientBase * client) const override;

    [[nodiscard]] String getHelpMessage() const override
    {
        return "{} [path] -- Get ACL for specified path.";
    }
};

}
