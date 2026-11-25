#pragma once

#include "config.h"

#if USE_BUZZHOUSE

#include <base/types.h>

/// Protobuf generated files give lots of warnings, disable them
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Weverything"
#endif

#include "SQLGrammar.pb.h"

#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace BuzzHouse
{

void AggregateParamToString(String & ret, const AggregateParam &);
void CreateDatabaseToString(String & ret, const CreateDatabase &);
void CreateTableToString(String & ret, const CreateTable &);
void BackupOutToString(String & ret, const BackupOut &);
void SQLColumnDefClausesToString(String & ret, const ColumnDef &);
void SQLExprToString(String & ret, const Expr &);
void SQLQueryToString(String & ret, const SQLQuery &);

}

#endif
