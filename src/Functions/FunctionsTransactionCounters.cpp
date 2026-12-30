#include <mutex>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionConstantBase.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/TransactionManager.h>
#include <Core/UUID.h>


namespace DB
{

namespace
{

class FunctionTransactionID final : public FunctionConstantBase<FunctionTransactionID, Tuple, DataTypeNothing>
{
public:
    static constexpr auto name = "transactionID";
    static Tuple getValue(const MergeTreeTransactionPtr & txn)
    {
        Tuple res;
        if (txn)
            res = {txn->tid.start_csn, txn->tid.local_tid, txn->tid.host_id, txn->tid.session_node_version};
        else
            res = {static_cast<UInt64>(0), static_cast<UInt64>(0), UUIDHelpers::Nil, static_cast<Int64>(0)};
        return res;
    }

    /// Derive the return type from getTransactionIDDataType instead of hardcoding it:
    /// downstream forks may extend TransactionID with extra components, and a hardcoded
    /// 3-element tuple would then reject the constant value produced by getValue
    /// (CANNOT_INSERT_VALUE_OF_DIFFERENT_SIZE_INTO_TUPLE).
    [[nodiscard]] String getSignatureString() const override { return "() -> " + getTransactionIDDataType()->getName(); }

    /// Reads the executing node's transaction state.
    [[nodiscard]] bool isServerConstant() const override { return true; }

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTransactionID>(context); }
    explicit FunctionTransactionID(ContextPtr context) : FunctionConstantBase(getValue(context->getCurrentTransaction()), context->isDistributed()) {}
};

/// Defers `TransactionManager::instance()` lookup to `executeImpl` so the function
/// can be instantiated without a configured transaction log (e.g. by
/// `system.functions`, which only reads `getSignatureString`).
template <bool latest>
class FunctionTransactionSnapshot : public IFunction, public WithContext
{
public:
    static constexpr auto name = latest ? "transactionLatestSnapshot" : "transactionOldestSnapshot";
    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionTransactionSnapshot>(context_); }
    explicit FunctionTransactionSnapshot(ContextPtr context_) : WithContext(context_) {}

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 0; }
    String getSignatureString() const override { return "() -> UInt64"; }

    bool isDeterministic() const override { return false; }
    bool isSuitableForConstantFolding() const override { return !getContext()->isDistributed(); }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    /// Reads the executing node's transaction state.
    [[nodiscard]] bool isServerConstant() const override { return true; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName &) const override
    {
        return make_intrusive<DataTypeUInt64>();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        getContext()->checkTransactionsAreAllowed(/* explicit_tcl_query */ true);
        /// Capture the snapshot once per function instance (i.e. once per query) so that every block
        /// produced by a single query observes the same value, even when the function is not
        /// constant-folded (e.g. a distributed query) and the transaction log advances while the
        /// query is running. The lookup is still deferred out of the constructor so the function can
        /// be instantiated without a configured transaction log (e.g. by `system.functions`).
        std::call_once(snapshot_initialized, [this]
        {
            snapshot = latest
                ? TransactionManager::instance().getLatestSnapshot()
                : TransactionManager::instance().getOldestSnapshot();
        });
        return result_type->createColumnConst(input_rows_count, snapshot);
    }

private:
    mutable std::once_flag snapshot_initialized;
    mutable UInt64 snapshot = 0;
};

using FunctionTransactionLatestSnapshot = FunctionTransactionSnapshot<true>;
using FunctionTransactionOldestSnapshot = FunctionTransactionSnapshot<false>;

class FunctionTransactionCurrentSnapshot final : public FunctionConstantBase<FunctionTransactionCurrentSnapshot, UInt64, DataTypeUInt64>
{
    static UInt64 getSnapshot(const MergeTreeTransactionPtr & txn)
    {
        return txn ? txn->getSnapshot() : Tx::UnknownCSN;
    }
public:
    static constexpr auto name = "transactionSnapshot";
    /// Reads the executing node's transaction state.
    [[nodiscard]] bool isServerConstant() const override { return true; }

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTransactionCurrentSnapshot>(context); }
    explicit FunctionTransactionCurrentSnapshot(ContextPtr context) : FunctionConstantBase(getSnapshot(context->getCurrentTransaction()), context->isDistributed()) {}
};

}

REGISTER_FUNCTION(TransactionCounters)
{
    FunctionDocumentation::Description description_transactionID = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

Returns the ID of a transaction.

<Note>
This function is part of an experimental feature set.
Enable experimental transaction support by adding this setting to your [configuration](/concepts/features/configuration/server-config/configuration-files):

```xml
<clickhouse>
    <allow_experimental_transactions>1</allow_experimental_transactions>
</clickhouse>
```

For more information see the page [Transactional (ACID) support](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback).
</Note>
    )";
    FunctionDocumentation::Syntax syntax_transactionID = "transactionID()";
    FunctionDocumentation::Arguments arguments_transactionID = {};
    FunctionDocumentation::ReturnedValue returned_value_transactionID = {
    R"(
Returns a tuple consisting of `start_csn`, `local_tid`, `host_id` and `session_node_version`.
- `start_csn`: Global sequential number, the newest commit timestamp that was seen when this transaction began.
- `local_tid`: Local sequential number that is unique for each transaction started by this host within a specific start_csn.
- `host_id`: UUID of the host that has started this transaction.
- `session_node_version`: Version of the host's session znode at transaction start; lets peers detect a dead-session TID across replicas.
    )",
    {"Tuple(UInt64, UInt64, UUID, Int64)"}
    };
    FunctionDocumentation::Examples examples_transactionID = {
    {
        "Usage example",
        R"(
BEGIN TRANSACTION;
SELECT transactionID();
ROLLBACK;
        )",
        R"(
┌─transactionID()──────────────────────────────────┐
│ (32,34,'0ee8b069-f2bb-4748-9eae-069c85b5252b',1) │
└──────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_transactionID = {22, 6};
    FunctionDocumentation::Category category_transactionID = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_transactionID = {description_transactionID, syntax_transactionID, arguments_transactionID, {}, returned_value_transactionID, examples_transactionID, introduced_in_transactionID, category_transactionID};

    factory.registerFunction<FunctionTransactionID>(documentation_transactionID);

    FunctionDocumentation::Description description_transactionLatestSnapshot = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

Returns the newest snapshot (Commit Sequence Number) of a [transaction](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback) that is available for reading.

<Note>
This function is part of an experimental feature set. Enable experimental transaction support by adding this setting to your configuration:

```xml
<clickhouse>
    <allow_experimental_transactions>1</allow_experimental_transactions>
</clickhouse>
```

For more information see the page [Transactional (ACID) support](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback).
</Note>
    )";
    FunctionDocumentation::Syntax syntax_transactionLatestSnapshot = "transactionLatestSnapshot()";
    FunctionDocumentation::Arguments arguments_transactionLatestSnapshot = {};
    FunctionDocumentation::ReturnedValue returned_value_transactionLatestSnapshot = {"Returns the latest snapshot (CSN) of a transaction.", {"UInt64"}};
    FunctionDocumentation::Examples examples_transactionLatestSnapshot = {
    {
        "Usage example",
        R"(
BEGIN TRANSACTION;
SELECT transactionLatestSnapshot();
ROLLBACK;
        )",
        R"(
┌─transactionLatestSnapshot()─┐
│                          32 │
└─────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_transactionLatestSnapshot = {22, 6};
    FunctionDocumentation::Category category_transactionLatestSnapshot = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_transactionLatestSnapshot = {description_transactionLatestSnapshot, syntax_transactionLatestSnapshot, arguments_transactionLatestSnapshot, {}, returned_value_transactionLatestSnapshot, examples_transactionLatestSnapshot, introduced_in_transactionLatestSnapshot, category_transactionLatestSnapshot};

    factory.registerFunction<FunctionTransactionLatestSnapshot>(documentation_transactionLatestSnapshot);

    FunctionDocumentation::Description description_transactionOldestSnapshot = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

Returns the oldest snapshot (Commit Sequence Number) that is visible for some running [transaction](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback).

<Note>
This function is part of an experimental feature set. Enable experimental transaction support by adding this setting to your configuration:

```xml
<clickhouse>
    <allow_experimental_transactions>1</allow_experimental_transactions>
</clickhouse>
```

For more information see the page [Transactional (ACID) support](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback).
</Note>
)";
    FunctionDocumentation::Syntax syntax_transactionOldestSnapshot = "transactionOldestSnapshot()";
    FunctionDocumentation::Arguments arguments_transactionOldestSnapshot = {};
    FunctionDocumentation::ReturnedValue returned_value_transactionOldestSnapshot = {"Returns the oldest snapshot (CSN) of a transaction.", {"UInt64"}};
    FunctionDocumentation::Examples examples_transactionOldestSnapshot = {
    {
        "Usage example",
        R"(
BEGIN TRANSACTION;
SELECT transactionOldestSnapshot();
ROLLBACK;
        )",
        R"(
┌─transactionOldestSnapshot()─┐
│                          32 │
└─────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_transactionOldestSnapshot = {22, 6};
    FunctionDocumentation::Category category_transactionOldestSnapshot = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_transactionOldestSnapshot = {description_transactionOldestSnapshot, syntax_transactionOldestSnapshot, arguments_transactionOldestSnapshot, {}, returned_value_transactionOldestSnapshot, examples_transactionOldestSnapshot, introduced_in_transactionOldestSnapshot, category_transactionOldestSnapshot};

    factory.registerFunction<FunctionTransactionOldestSnapshot>(documentation_transactionOldestSnapshot);

    FunctionDocumentation::Description description_transactionSnapshot = R"(
<ExperimentalBadge/>

Returns the CSN of the current transaction's snapshot — the snapshot
chosen at `BEGIN`. With the SMT bounded-snapshot mechanism, this is
the highest CSN at which this replica's local data can serve a
consistent view; it may be below `transactionLatestSnapshot()` when
local data trails the global CSN horizon. Returns 0 if called
outside a transaction.
    )";
    FunctionDocumentation::Syntax syntax_transactionSnapshot = "transactionSnapshot()";
    FunctionDocumentation::Arguments arguments_transactionSnapshot = {};
    FunctionDocumentation::ReturnedValue returned_value_transactionSnapshot = {
        "Snapshot CSN (`UInt64`) of the current transaction; 0 outside a transaction.",
        {"UInt64"}};
    FunctionDocumentation::Examples examples_transactionSnapshot = {
    {
        "Usage example",
        R"(
BEGIN TRANSACTION;
SELECT transactionSnapshot();
        )",
        R"(
┌─transactionSnapshot()─┐
│                    42 │
└───────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_transactionSnapshot = {26, 6};
    FunctionDocumentation::Category category_transactionSnapshot = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_transactionSnapshot = {description_transactionSnapshot, syntax_transactionSnapshot, arguments_transactionSnapshot, {}, returned_value_transactionSnapshot, examples_transactionSnapshot, introduced_in_transactionSnapshot, category_transactionSnapshot};

    factory.registerFunction<FunctionTransactionCurrentSnapshot>(documentation_transactionSnapshot);
}

}
