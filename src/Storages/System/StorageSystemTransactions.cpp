#include <Storages/System/StorageSystemTransactions.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/TransactionManager.h>


namespace DB
{

static DataTypePtr getStateEnumType()
{
    return make_intrusive<DataTypeEnum8>(
    DataTypeEnum8::Values
        {
            {"RUNNING",           static_cast<Int8>(MergeTreeTransaction::State::RUNNING)},
            {"COMMITTING",           static_cast<Int8>(MergeTreeTransaction::State::COMMITTING)},
            {"COMMITTED",         static_cast<Int8>(MergeTreeTransaction::State::COMMITTED)},
            {"ROLLED_BACK",       static_cast<Int8>(MergeTreeTransaction::State::ROLLED_BACK)},
        });
}

ColumnsDescription StorageSystemTransactions::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"tid", getTransactionIDDataType(), "The identifier of the transaction."},
        {"tid_hash", make_intrusive<DataTypeUInt64>(), "The hash of the identifier."},
        {"elapsed", make_intrusive<DataTypeFloat64>(), "The amount of time the transaction being processed."},
        {"is_readonly", make_intrusive<DataTypeUInt8>(), "The flag which shows whether the transaction has executed any write operation."},
        {"state", getStateEnumType(), "The state of the transaction. Possible values: RUNNING, COMMITTING, COMMITTED, ROLLED_BACK."},
    };
}

void StorageSystemTransactions::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto list = TransactionManager::instance().getTransactionsList();
    for (const auto & elem : list)
    {
        auto txn = elem.second;
        size_t i = 0;
        res_columns[i]->insert(Tuple{txn->tid.start_csn, txn->tid.local_tid, txn->tid.host_id, txn->tid.session_node_version});
        ++i;
        res_columns[i]->insert(txn->tid.getHash());
        ++i;
        res_columns[i]->insert(txn->elapsedSeconds());
        ++i;
        res_columns[i]->insert(txn->isReadOnly());
        ++i;
        res_columns[i]->insert(txn->getState());
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemTransactions) }
