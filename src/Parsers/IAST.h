#pragma once

#include <Common/Exception.h>
#include <Common/TypePromotion.h>

#include <Parsers/IASTFormatState.h>
#include <Parsers/IASTHash.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Parsers/LiteralEscapingStyle.h>
#include <base/scope_guard.h>
#include <base/types.h>

#include <atomic>
#include <bit>
#include <set>
#include <string_view>
#include <utility>
#include <Common/SetWithMemoryTracking.h>

class SipHash;

namespace Poco::JSON { class Object; }

namespace DB
{

class HiddenSecretsCollector;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

using IdentifierNameSet = SetWithMemoryTracking<String>;

class WriteBuffer;

/** Element of the syntax tree (hereinafter - directed acyclic graph with elements of semantics)
  */
class IAST : public TypePromotion<IAST>
{
public:
    ASTs children;
private:
    /// We implement intrusive reference counting (based on boost::intrusive_ref_counter) to avoid the padding added by the ref_counter
    /// And we use the extra bytes to store flags_storage which can be used in derived classes.
    mutable std::atomic<UInt32> ref_counter{0};
    UInt32 flags_storage = 0;

    /// Helper to detect if a type has _parent_reserved member
    template <typename T>
    static consteval bool hasParentReserved()
    {
        if constexpr (requires { T::_parent_reserved; })
            return true;
        else
            return false;
    }

public:

    /// Bit 31 (bit 0 on big endian) of `flags_storage` is reserved for the `parenthesized` flag — see accessors below.
    /// Derived `BitfieldStruct` definitions must keep `RESERVED_BITS <= 31`.
    static constexpr UInt32 PARENTHESIZED_BIT_NUM = std::endian::native == std::endian::big ? 0 : 31;
    static constexpr UInt32 PARENTHESIZED_BIT_MASK = UInt32{1} << PARENTHESIZED_BIT_NUM;

    /// If the element has extra parentheses around it, e.g., in "a + (b)", b has extra parentheses.
    bool isParenthesized() const { return (flags_storage & PARENTHESIZED_BIT_MASK) != 0; }
    void setParenthesized(bool value)
    {
        flags_storage = (flags_storage & ~PARENTHESIZED_BIT_MASK) | (value ? PARENTHESIZED_BIT_MASK : 0);
    }

    virtual ~IAST();
    IAST() = default;
    IAST(const IAST & other);
    IAST & operator=(const IAST & other);

    /// Accessors for flags_storage.
    /// BitfieldStruct must declare:
    ///   - using ParentFlags = <parent's flags struct or void for root>;
    ///   - static constexpr UInt32 RESERVED_BITS = <total bits used including parent>;
    ///   - UInt32 _parent_reserved : ParentFlags::RESERVED_BITS; (if ParentFlags is not void)
    /// The high bit (31) is reserved for IAST's `parenthesized` flag, so RESERVED_BITS must be <= 31.
    template <typename BitfieldStruct>
    BitfieldStruct & flags()
    {
        static_assert(std::is_standard_layout_v<BitfieldStruct>);
        static_assert(sizeof(BitfieldStruct) == sizeof(flags_storage), "Bitfield struct must be the same size as flags_storage");
        static_assert(BitfieldStruct::RESERVED_BITS <= 31, "RESERVED_BITS exceeds 31 (bit 31 is reserved for parenthesized)");

        if constexpr (!std::is_void_v<typename BitfieldStruct::ParentFlags>)
        {
            static_assert(hasParentReserved<BitfieldStruct>(), "Derived flags struct must have _parent_reserved field");
            static_assert(
                BitfieldStruct::ParentFlags::RESERVED_BITS < BitfieldStruct::RESERVED_BITS,
                "Derived RESERVED_BITS must be greater than parent's");
        }

        return *reinterpret_cast<BitfieldStruct *>(&flags_storage);
    }

    template <typename BitfieldStruct>
    const BitfieldStruct & flags() const
    {
        static_assert(std::is_standard_layout_v<BitfieldStruct>);
        static_assert(sizeof(BitfieldStruct) == sizeof(flags_storage), "Bitfield struct must be the same size as flags_storage");
        static_assert(BitfieldStruct::RESERVED_BITS <= 31, "RESERVED_BITS exceeds 31 (bit 31 is reserved for parenthesized)");

        if constexpr (!std::is_void_v<typename BitfieldStruct::ParentFlags>)
        {
            static_assert(hasParentReserved<BitfieldStruct>(), "Derived flags struct must have _parent_reserved field");
            static_assert(
                BitfieldStruct::ParentFlags::RESERVED_BITS < BitfieldStruct::RESERVED_BITS,
                "Derived RESERVED_BITS must be greater than parent's");
        }

        return *reinterpret_cast<const BitfieldStruct *>(&flags_storage);
    }

    UInt32 use_count() const noexcept { return ref_counter.load(std::memory_order_relaxed); }

    /** Get the canonical name of the column if the element is a column */
    String getColumnName() const;

    /** Same as the above but ensure no alias names are used. This is for index analysis */
    String getColumnNameWithoutAlias() const;

    virtual void appendColumnName(WriteBuffer &) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to get name of not a column: {}", getID());
    }

    virtual void appendColumnNameWithoutAlias(WriteBuffer &) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to get name of not a column: {}", getID());
    }

    /** Get the alias, if any, or the canonical name of the column, if it is not. */
    virtual String getAliasOrColumnName() const { return getColumnName(); }

    /** Get the alias, if any, or an empty string if it does not exist, or if the element does not support aliases. */
    virtual String tryGetAlias() const { return String(); }

    /// Whether the node carries an alias in any form, including one given as a query parameter
    /// (`AS {name:Identifier}`), which `tryGetAlias` cannot report until the parameter is resolved.
    virtual bool hasAlias() const { return !tryGetAlias().empty(); }

    /** Set the alias. */
    virtual void setAlias(const String & to)
    {
        /// Deliberately not `getColumnName()` and `getID()`. Both are virtual, and this throw is
        /// the only thing that names them in the parser - so it alone keeps an override of each
        /// alive in every one of the ~150 AST classes, which a build of the parser on its own
        /// pays for. `formatForErrorMessage` is on the formatting path, which is needed anyway,
        /// and shows the offending node rather than just its kind.
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't set alias '{}' of {}", to, formatForErrorMessage());
    }

    /** Get the text that identifies this element. */
    virtual String getID(char delimiter = '_') const = 0; /// NOLINT

    ASTPtr ptr() const { return ASTPtr(this); }
    MutableASTPtr ptr() { return MutableASTPtr(this); }

    /** Get a deep copy of the tree. Cloned object must have the same range. */
    virtual MutableASTPtr clone() const = 0;

    /** Copy-on-write, see the comment in `IAST_fwd.h`.
      *
      * Returns a pointer to a node that can be modified: the node itself if `ptr` is the only reference to it,
      * and a copy of the node otherwise. The pointer is passed with `std::move`:
      *
      *     MutableASTPtr query = IAST::mutate(std::move(ast));
      *     query->as<ASTSelectQuery &>().setExpression(...);
      *     ast = std::move(query);
      *
      * The children of the returned node are immutable as before, see `mutableChild`.
      */
    static MutableASTPtr mutate(ASTPtr && ptr);

    /** The same in place: after the call, `ptr` is the only reference to its node, and the node is returned for modification.
      *
      * It is for the pointers that are not the members of another node, such as local variables.
      * If `ptr` is a member of a node, or an element of its `children`, use `mutableChild` of that node instead,
      * because a child is often referenced from its parent twice: from `children` and from a member.
      */
    static IAST & mutateInPlace(ASTPtr & ptr);

    /** Copy-on-write for a child of a node that is being modified.
      *
      * Returns the child for modification. If the child is referenced from somewhere else (it is shared with another tree),
      * it is replaced by its copy first, in `children` as well as in the members of this node that point to it.
      *
      * The child is identified by its index in `children`, or by the member of this node that points to it:
      *
      *     function.mutableChild(function.arguments).children.push_back(argument);
      *     create.mutableChild(create.storage).set(create.storage->engine, engine);
      *
      * The member does not have to be present in `children`.
      */
    IAST & mutableChild(size_t index);

    template <typename T = IAST>
    T & mutableChild(ASTPtr & member)
    {
        return castMutableChild<T>(mutableChildImpl(member));
    }

    template <typename T>
    requires (!std::is_same_v<T, IAST>)
    T & mutableChild(boost::intrusive_ptr<const T> & member)
    {
        /// Hold the child in a pointer of the common type during the replacement.
        ASTPtr slot = std::exchange(member, nullptr);
        SCOPE_EXIT({ member = boost::static_pointer_cast<const T>(std::move(slot)); });
        return castMutableChild<T>(mutableChildImpl(slot));
    }

    template <typename T>
    std::remove_const_t<T> & mutableChild(T * & member)
    {
        if (!member)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to modify AST subtree which is nullptr");

        auto & res = castMutableChild<std::remove_const_t<T>>(mutableChildImpl(static_cast<const IAST *>(member)));
        member = &res;
        return res;
    }

    /** No copy-on-write: the node is modified in place even if it is shared.
      *
      * It is for the code that modifies a tree that it owns as a whole, and that keeps the pointers
      * to the nodes of this tree aside, so the nodes cannot be replaced by copies. This is how the old analyzer works:
      * it makes a copy of the query (`clone`) and rewrites it in place with many visitors.
      *
      * Do not use it in new code. If the tree is not owned exclusively, this is a data race.
      */
    IAST & assumeMutableRef() const { return const_cast<IAST &>(*this); }
    MutableASTPtr assumeMutable() const { return MutableASTPtr(const_cast<IAST *>(this)); }

    /** Get hash code, identifying this element and its subtree.
     *  Hashing by default ignores aliases (e.g. identifier aliases, function aliases, literal aliases) which is
     *  useful for common subexpression elimination. Set 'ignore_aliases = false' if you don't want that behavior.
     *
     *  The default implementation only hashes `getID` and `children`. When adding a member that is
     *  not a child and is part of the element's meaning, hash it here as well, otherwise two
     *  elements that differ only in that member get the same hash, and the callers that use the
     *  hash as an identity of the expression treat them as the same expression.
     */
    IASTHash getTreeHash(bool ignore_aliases) const;
    void updateTreeHash(SipHash & hash_state, bool ignore_aliases) const;
    virtual void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const;

    void dumpTree(WriteBuffer & ostr, size_t indent = 0) const;
    std::string dumpTree(size_t indent = 0) const;

    /** Serialize the AST node and its subtree to JSON.
      * The default implementation writes: {"type":"<type>", "children":[...]}
      * Subclasses override to include their specific properties.
      */
    virtual void writeJSON(WriteBuffer & out) const;

    /** Deserialize the AST node from a JSON object.
      * Called by the factory after creating the correct node type.
      * The default implementation reads the "children" array.
      * Subclasses override to read their specific properties (symmetric with writeJSON).
      */
    virtual void readJSON(const Poco::JSON::Object & json);

    /** Factory: deserialize an AST tree from a JSON string with depth/element limits enforced during construction.
      * This is the only public string entry point: callers MUST go through it so the thread-local depth/element
      * limits are always set before parsing (the limit-less internal worker is private below). */
    static MutableASTPtr createFromJSON(const String & json, size_t max_depth, size_t max_elements);

    /** Factory: deserialize an AST node from a parsed JSON object. */
    static MutableASTPtr createFromJSON(const Poco::JSON::Object & json);

    /** Check the depth of the tree.
      * If max_depth is specified and the depth is greater - throw an exception.
      * Returns the depth of the tree.
      */
    size_t checkDepth(size_t max_depth) const
    {
        return checkDepthImpl(max_depth);
    }

    /** Get total number of tree elements
     */
    size_t size() const;

    /** Same for the total number of tree elements.
      */
    size_t checkSize(size_t max_size) const;

    /** Get `set` from the names of the identifiers
     */
    virtual void collectIdentifierNames(IdentifierNameSet & set) const
    {
        for (const auto & child : children)
            child->collectIdentifierNames(set);
    }

    template <typename T>
    void set(T * & field, const ASTPtr & child)
    {
        if (!child)
            return;

        T * cast = dynamic_cast<T *>(child.get());
        if (!cast)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST subtree");

        children.push_back(child);
        field = cast;
    }

    template <typename T>
    void replace(T * & field, const ASTPtr & child)
    {
        if (!child)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to replace AST subtree with nullptr");

        T * cast = dynamic_cast<T *>(child.get());
        if (!cast)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST subtree");

        for (ASTPtr & current_child : children)
        {
            if (current_child.get() == static_cast<const IAST *>(field))
            {
                current_child = child;
                field = cast;
                return;
            }
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");
    }

    template <typename T>
    void setOrReplace(T * & field, const ASTPtr & child)
    {
        if (field)
            replace(field, child);
        else
            set(field, child);
    }

    template <typename T>
    void reset(T * & field)
    {
        if (field == nullptr)
            return;

        auto child = children.begin();
        while (child != children.end())
        {
            if (child->get() == static_cast<const IAST *>(field))
                break;

            child++;
        }

        if (child == children.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");

        children.erase(child);
        field = nullptr;
    }

    void reset(ASTPtr & field)
    {
        if (!field)
            return;

        auto child = children.begin();
        while (child != children.end())
        {
            if (child->get() == field.get())
                break;

            child++;
        }

        if (child == children.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");

        children.erase(child);
        field.reset();
    }

    void set(ASTPtr & field, ASTPtr child)
    {
        if (!child)
            return;

        children.push_back(child);
        field = std::move(child);
    }

    void replace(ASTPtr & field, ASTPtr child)
    {
        if (!child)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to replace AST subtree with nullptr");

        for (ASTPtr & current_child : children)
        {
            if (current_child.get() == field.get())
            {
                current_child = child;
                field = std::move(child);
                return;
            }
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");
    }

    void setOrReplace(ASTPtr & field, ASTPtr child)
    {
        if (field)
            replace(field, std::move(child));
        else
            set(field, std::move(child));
    }

    /// After changing one of `children` elements, update the corresponding member pointer if needed.
    void updatePointerToChild(const IAST * old_ptr, const ASTPtr & new_ptr)
    {
        std::function<void(const IAST **, ASTPtr *)> f = [old_ptr, new_ptr](const IAST ** raw, ASTPtr * smart)
        {
            if (raw && *raw == old_ptr)
                *raw = new_ptr.get();
            else if (smart && smart->get() == old_ptr)
                *smart = new_ptr;
        };
        forEachPointerToChild(f);
    }

    /// Convert to a string.

    /// Format settings.
    struct FormatSettings
    {
        bool one_line;
        IdentifierQuotingRule identifier_quoting_rule;
        IdentifierQuotingStyle identifier_quoting_style;
        bool show_secrets; /// Show secret parts of the AST (e.g. passwords, encryption keys).
        char nl_or_ws; /// Newline or whitespace.
        LiteralEscapingStyle literal_escaping_style;
        bool print_pretty_type_names;
        bool enforce_strict_identifier_format;
        /// This is needed for distributed queries with the old analyzer. Remove it after removing the old analyzer.
        bool collapse_identical_nodes_to_aliases;
        /// Align type declarations in CREATE TABLE column lists so all type tokens start at the same column.
        bool align_column_types;
        /// Do not print the redundant parentheses that the user has written around an expression
        /// (the `parenthesized` flag), so that `(a)` and `a` produce the same text. Used to store
        /// and to compare table definition expressions - see `formatIgnoringRedundantParentheses`.
        bool ignore_redundant_parentheses = false;
        /// With `show_secrets` off, the values that are hidden are recorded there.
        HiddenSecretsCollector * hidden_secrets = nullptr;

        explicit FormatSettings(
            bool one_line_,
            IdentifierQuotingRule identifier_quoting_rule_ = IdentifierQuotingRule::WhenNecessary,
            IdentifierQuotingStyle identifier_quoting_style_ = IdentifierQuotingStyle::Backticks,
            bool show_secrets_ = true,
            LiteralEscapingStyle literal_escaping_style_ = LiteralEscapingStyle::Regular,
            bool print_pretty_type_names_ = false,
            bool enforce_strict_identifier_format_ = false,
            bool collapse_identical_nodes_to_aliases_ = false,
            bool align_column_types_ = false)
            : one_line(one_line_)
            , identifier_quoting_rule(identifier_quoting_rule_)
            , identifier_quoting_style(identifier_quoting_style_)
            , show_secrets(show_secrets_)
            , nl_or_ws(one_line ? ' ' : '\n')
            , literal_escaping_style(literal_escaping_style_)
            , print_pretty_type_names(print_pretty_type_names_)
            , enforce_strict_identifier_format(enforce_strict_identifier_format_)
            , collapse_identical_nodes_to_aliases(collapse_identical_nodes_to_aliases_)
            , align_column_types(align_column_types_)
        {
        }

        void writeIdentifier(WriteBuffer & ostr, const String & name, bool ambiguous) const;
        void checkIdentifier(const String & name) const;
    };

    using FormatState = IASTFormatState;

    /// The state that is copied when each node is formatted. For example, nesting level.
    struct FormatStateStacked
    {
        UInt16 indent = 0;
        bool need_parens = false;
        bool expression_list_always_start_on_new_line = false;  /// Line feed and indent before expression list even if it's of single element.
        bool expression_list_prepend_whitespace = false; /// Prepend whitespace (if it is required)
        bool surround_each_list_element_with_parens = false;
        bool allow_operators = true; /// Format some functions, such as "plus", "in", etc. as operators.
        bool allow_moving_operators_before_parens = true; /// Allow moving operators like "-" before parens: (-...) -> -(...)
        size_t list_element_index = 0;
        std::string create_engine_name;
        const IAST * current_select = nullptr;
        const IAST * current_function = nullptr;  /// Pointer to the function whose arguments are being formatted
        bool parent_has_trailing_settings = false; /// A parent ASTQueryWithOutput will append SETTINGS after this node's output.
        bool has_trailing_output_options = false; /// A parent ASTQueryWithOutput has trailing output options (SETTINGS, FORMAT, INTO OUTFILE).
        /// Set by `MODIFY TTL` for its TTL list: `ParserAlterCommand` rejects a first TTL expression starting with
        /// the bare word MATERIALIZE, REMOVE or MODIFY, so `ASTTTLElement` encloses such an expression in parentheses.
        bool modify_ttl_list = false;
        /// Set by a parent formatter that has explicitly emitted `(` around this child to indicate
        /// that the child should not emit its own `parenthesized` parens (which would duplicate the parent's).
        /// Consumed (cleared) by `IAST::format` so it only applies one level deep.
        bool wrapped_in_parens = false;
        /// Set by `IAST::format` when the node has both `isParenthesized()` and a non-empty alias,
        /// to tell `ASTWithAlias::formatImpl` to emit `(expr) AS alias` instead of `(expr AS alias)`.
        /// This keeps the format-parse-format round-trip stable: `(expr) AS alias` re-parses with
        /// `parenthesized=true` on the aliased node, which formats back to `(expr) AS alias`.
        bool parenthesize_alias_inner_only = false;
        /// Set by ASTColumns::formatImpl when align_column_types is enabled.
        /// Holds the maximum quoted column-name width across all columns in the current CREATE TABLE,
        /// so ASTColumnDeclaration can pad the gap between name and type to align all types.
        size_t column_name_max_width = 0;
    };

    void format(WriteBuffer & ostr, const FormatSettings & settings) const;
    void format(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const;

    /// TODO: Move more logic into this class (see https://github.com/ClickHouse/ClickHouse/pull/45649).
    struct FormattingBuffer
    {
        WriteBuffer & ostr;
        const FormatSettings & settings;
        FormatState & state;
        FormatStateStacked frame;
    };

    void format(FormattingBuffer out) const;

    /// Secrets are displayed regarding show_secrets, then SensitiveDataMasker is applied.
    /// You can use Interpreters/formatWithPossiblyHidingSecrets.h for convenience.
    String formatWithPossiblyHidingSensitiveData(
        size_t max_length,
        bool one_line,
        bool show_secrets,
        bool print_pretty_type_names,
        IdentifierQuotingRule identifier_quoting_rule,
        IdentifierQuotingStyle identifier_quoting_style,
        bool ignore_redundant_parentheses = false) const;

    /** formatForLogging and formatForErrorMessage always hide secrets. This inconsistent
      * behaviour is due to the fact such functions are called from Client which knows nothing about
      * access rights and settings. Moreover, the only use case for displaying secrets are backups,
      * and backup tools use only direct input and ignore logs and error messages.
      */
    String formatForLogging(size_t max_length = 0) const;
    String formatForErrorMessage() const;
    template <typename StringType = String>
    StringType formatWithSecretsOneLine() const;
    String formatWithSecretsMultiLine() const;

    /** Same as `formatWithSecretsOneLine`, but the redundant parentheses that the user has written
      * around an expression are not printed, so `(a)` and `a` give the same text.
      *
      * Use it for the definition expressions of a table (keys, `TTL`, indices, projections,
      * constraints, column defaults) that are stored in ZooKeeper or in a part, and for comparing
      * two such definitions: whether the parentheses were written is not a property of the table,
      * and the servers that did not remember them (before the parentheses became a part of the AST)
      * stored the same text this method produces.
      */
    String formatIgnoringRedundantParentheses() const;

    virtual bool hasSecretParts() const { return childrenHaveSecretParts(); }

    void cloneChildren();

    /** Checks the invariant that `mutableChild` relies on: every reference to a node of this tree is held
      * either by `children` of its parent or by a member that the parent lists in `forEachPointerToChild`.
      * A member that is not listed makes its child look shared with another tree, and then the member
      * is not updated when the child is replaced by its copy.
      *
      * The tree must not be shared: nothing but the tree itself refers to its nodes (the root aside),
      * as it is right after parsing or cloning. Returns the description of a violation, or an empty string
      * if there is none. For tests and debug builds, and to check that a tree can be modified in place as a whole.
      */
    String validatePointersToChildren() const;

    enum class QueryKind : uint8_t
    {
        None = 0,
        Select,
        Insert,
        Delete,
        Update,
        Create,
        Drop,
        Undrop,
        Rename,
        Optimize,
        Check,
        Alter,
        Grant,
        Revoke,
        Move,
        System,
        Set,
        Use,
        Show,
        Exists,
        Describe,
        Explain,
        Backup,
        Restore,
        KillQuery,
        ExternalDDL,
        Begin,
        Commit,
        Rollback,
        SetTransactionSnapshot,
        AsyncInsertFlush,
        ParallelWithQuery,
        Copy,
        Snapshot,
    };

    /// Return QueryKind of this AST query.
    virtual QueryKind getQueryKind() const { return QueryKind::None; }

protected:
    virtual void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const;
    virtual void formatImpl(FormattingBuffer /*out*/) const;

    bool childrenHaveSecretParts() const;

    /// Some AST classes have pointers to children elements as members, naked or smart.
    /// This method allows to iterate over them. Every class that has such members has to implement it:
    /// when a child is replaced by its copy (see `mutableChild`), these members are updated through it.
    virtual void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)>) {}

    /// To report a member of type `boost::intrusive_ptr<const T>` from `forEachPointerToChild`.
    template <typename T>
    static void forTypedPointerToChild(const std::function<void(const IAST **, ASTPtr *)> & f, boost::intrusive_ptr<const T> & member)
    {
        if (!member)
            return;

        /// The callback takes a pointer of the common type. The reference is moved to it and back,
        /// so the number of references to the child is the same while the callback looks at it.
        ASTPtr common = std::exchange(member, nullptr);
        SCOPE_EXIT({ member = boost::intrusive_ptr<const T>(dynamic_cast<const T *>(common.get())); });

        f(nullptr, &common);

        if (common && !dynamic_cast<const T *>(common.get()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST subtree");
    }

private:
    size_t checkDepthImpl(size_t max_depth) const;

    IAST & mutableChildImpl(ASTPtr & slot);
    IAST & mutableChildImpl(const IAST * child);

    template <typename T>
    static T & castMutableChild(IAST & child)
    {
        if constexpr (std::is_same_v<T, IAST>)
            return child;
        else
        {
            T * cast = dynamic_cast<T *>(&child);
            if (!cast)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST subtree");
            return *cast;
        }
    }

    /** Internal worker: parse a JSON string into an AST using the *currently set* thread-local
      * depth/element limits. It does NOT set those limits itself, so it must only be reached through
      * the public `createFromJSON(json, max_depth, max_elements)` overload (which sets them first).
      * Keeping it private prevents an external caller from deserializing untrusted JSON with no
      * depth/element protection. */
    static MutableASTPtr createFromJSON(const String & json);

    friend void intrusive_ptr_add_ref(const IAST * p) noexcept;
    friend void intrusive_ptr_release(const IAST * p) noexcept;
};

/** The SQL text of `ast`, for the few places where the parser has to keep a fragment of the query
  * as a string rather than as a subtree: the type in `CAST(x, 'T')` and in
  * `defaultValueOfTypeName('T')`, the settings in `viewExplain('<kind>', '<settings>', ...)`.
  *
  * This is the formatted node. It is the canonical spelling - the one that ends up in table
  * metadata and in `SHOW CREATE TABLE` - so it cannot be replaced by the text the user wrote, which
  * carries their line breaks and comments into places that then have to store them.
  *
  * `source_text` is that query text, and it is what a `CLICKHOUSE_PARSER_NO_FORMATTING` build uses,
  * having no formatter to ask. The two differ only in whitespace, and both parse back to the same
  * thing.
  */
String astText(const IAST & ast, std::string_view source_text);

}
