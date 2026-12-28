#include <Common/checkStackSize.h>

#include <fstream>

#include <Client/BuzzHouse/Generator/SQLCatalog.h>
#include <Client/BuzzHouse/Generator/SQLTypes.h>
#include <Client/BuzzHouse/Generator/StatementGenerator.h>

namespace BuzzHouse
{

String StatementGenerator::nextComment(RandomGenerator & rg) const
{
    return rg.nextSmallNumber() < 4 ? "''" : rg.nextString("'", true, rg.nextStrlen());
}

static void collectNullable(SQLType * tp, const uint32_t flags, ColumnPathChain & next, std::vector<ColumnPathChain> & paths)
{
    /// Skip LowCardinality type
    if (tp && tp->getTypeClass() == SQLTypeClass::LOWCARDINALITY)
    {
        LowCardinality * lc = dynamic_cast<LowCardinality *>(tp);

        tp = lc->subtype.get();
    }
    if ((flags & collect_generated) != 0 && tp
        && (tp->getTypeClass() == SQLTypeClass::NULLABLE || tp->getTypeClass() == SQLTypeClass::TUPLE))
    {
        next.path.emplace_back(ColumnPathChainEntry("null", &(*null_tp)));
        paths.push_back(next);
        next.path.pop_back();
    }
}

void collectColumnPaths(
    const String cname, SQLType * tp, const uint32_t flags, ColumnPathChain & next, std::vector<ColumnPathChain> & paths)
{
    bool is_lcard = false;

    checkStackSize();
    /// Append this node to the path
    next.path.emplace_back(ColumnPathChainEntry(cname, tp));
    if (((flags & skip_nested_node) == 0 || tp->getTypeClass() != SQLTypeClass::NESTED)
        && ((flags & skip_tuple_node) == 0 || tp->getTypeClass() != SQLTypeClass::TUPLE))
    {
        paths.push_back(next);
    }
    collectNullable(tp, flags, next, paths);
    if (tp && tp->getTypeClass() == SQLTypeClass::LOWCARDINALITY)
    {
        LowCardinality * lc = dynamic_cast<LowCardinality *>(tp);

        tp = lc->subtype.get();
        is_lcard = true;
    }
    if (tp && tp->getTypeClass() == SQLTypeClass::NULLABLE)
    {
        /// JSON type can be inside nullable
        Nullable * nl = dynamic_cast<Nullable *>(tp);

        tp = nl->subtype.get();
    }
    if (tp && (flags & collect_generated) != 0 && (tp->getTypeClass() == SQLTypeClass::ARRAY || tp->getTypeClass() == SQLTypeClass::MAP))
    {
        next.path.emplace_back(ColumnPathChainEntry("size0", &(*size_tp)));
        paths.push_back(next);
        next.path.pop_back();
        if (tp->getTypeClass() == SQLTypeClass::ARRAY)
        {
            uint32_t i = 1;
            ArrayType * at = dynamic_cast<ArrayType *>(tp);

            /// The sizes of the inner arrays, then the null values of the innermost one
            while (ArrayType * inner = dynamic_cast<ArrayType *>(at->subtype.get()))
            {
                next.path.emplace_back(ColumnPathChainEntry("size" + std::to_string(i), &(*size_tp)));
                ++i;
                paths.push_back(next);
                next.path.pop_back();
                at = inner;
            }
            collectNullable(at->subtype.get(), flags, next, paths);
        }
        else
        {
            MapType * mt = dynamic_cast<MapType *>(tp);

            next.path.emplace_back(ColumnPathChainEntry("keys", mt->key.get()));
            paths.push_back(next);
            next.path.pop_back();
            next.path.emplace_back(ColumnPathChainEntry("values", mt->value.get()));
            paths.push_back(next);
            collectNullable(mt->value.get(), flags, next, paths);
            next.path.pop_back();
        }
    }
    else if (tp && (flags & flat_tuple) != 0 && tp->getTypeClass() == SQLTypeClass::TUPLE)
    {
        uint32_t i = 1;
        TupleType * ttp = dynamic_cast<TupleType *>(tp);

        for (const auto & entry : ttp->subtypes)
        {
            collectColumnPaths(
                entry.cname.has_value() ? ("c" + std::to_string(entry.cname.value())) : std::to_string(i),
                entry.subtype.get(),
                flags,
                next,
                paths);
            i++;
        }
    }
    else if (tp && (flags & flat_nested) != 0 && tp->getTypeClass() == SQLTypeClass::NESTED)
    {
        NestedType * nt = dynamic_cast<NestedType *>(tp);

        for (const auto & entry : nt->subtypes)
        {
            const String & nsub = entry.cname;

            collectColumnPaths(nsub, entry.subtype.get(), flags, next, paths);
            if ((flags & collect_generated) != 0)
            {
                /// The size entry also exists for nested cols
                next.path.emplace_back(ColumnPathChainEntry(nsub, entry.subtype.get()));
                next.path.emplace_back(ColumnPathChainEntry("size0", &(*size_tp)));
                paths.push_back(next);
                next.path.pop_back();
                next.path.pop_back();
            }
        }
    }
    else if (tp && (flags & flat_json) != 0 && tp->getTypeClass() == SQLTypeClass::JSON)
    {
        JSONType * jt = dynamic_cast<JSONType *>(tp);

        for (const auto & entry : jt->subcols)
        {
            next.path.emplace_back(ColumnPathChainEntry(entry.cname, entry.subtype.get()));
            paths.push_back(next);
            next.path.pop_back();
        }
    }
    else if (tp && (flags & collect_generated) != 0 && tp->getTypeClass() == SQLTypeClass::QBIT)
    {
        QBitType * qbit = dynamic_cast<QBitType *>(tp);
        SQLType * sub = qbit->subtype.get();
        /// The number of accessible subcolumns equals the element bit-width: Int8 -> 8, BFloat16 -> 16,
        /// Float32 -> 32, Float64 -> 64. Read the width from whichever element type is in use.
        const FloatType * fp = dynamic_cast<const FloatType *>(sub);
        const IntType * ip = dynamic_cast<const IntType *>(sub);
        const uint32_t esize = fp ? fp->size : ip->size;
        static const std::unordered_map<uint32_t, DB::Strings> qentries
            = {{8, {"1", "4", "8"}}, {16, {"1", "8", "16"}}, {32, {"1", "16", "32"}}, {64, {"1", "16", "32", "64"}}};

        /// Only setting a subset of the values to not add too many entries
        for (const auto & entry : qentries.at(esize))
        {
            next.path.emplace_back(ColumnPathChainEntry(entry, &(*string_tp)));
            paths.push_back(next);
            next.path.pop_back();
        }
    }
    else if (!is_lcard && tp && (flags & collect_generated) != 0 && tp->getTypeClass() == SQLTypeClass::STRING)
    {
        StringType * st = dynamic_cast<StringType *>(tp);

        if (!st->precision.has_value())
        {
            /// String size generated column
            next.path.emplace_back(ColumnPathChainEntry("size", &(*size_tp)));
            paths.push_back(next);
            next.path.pop_back();
        }
    }
    /// Remove the last element from the path
    next.path.pop_back();
}

void StatementGenerator::flatTableColumnPath(
    const uint32_t flags, const std::unordered_map<String, SQLColumn> & cols, std::function<bool(const SQLColumn & c)> col_filter)
{
    auto & res = ((flags & to_table_entries) != 0) ? this->table_entries
                                                   : (((flags & to_remote_entries) != 0) ? this->remote_entries : this->entries);

    chassert(res.empty());
    for (const auto & [key, val] : cols)
    {
        if (col_filter(val))
        {
            ColumnPathChain cpc(val.nullable, val.special, val.dmod, {});

            collectColumnPaths(val.getColumnName(), val.tp.get(), flags, cpc, res);
        }
    }
}

void StatementGenerator::flatColumnPath(const uint32_t flags, const std::unordered_map<uint32_t, std::unique_ptr<SQLType>> & centries)
{
    auto & res = ((flags & to_table_entries) != 0) ? this->table_entries
                                                   : (((flags & to_remote_entries) != 0) ? this->remote_entries : this->entries);

    chassert(res.empty());
    for (const auto & [key, val] : centries)
    {
        ColumnPathChain cpc(hasType<Nullable>(false, false, false, val.get()), ColumnSpecial::NONE, std::nullopt, {});

        collectColumnPaths("c" + std::to_string(key), val.get(), flags, cpc, res);
    }
}

static void appendRelationCols(SQLRelation & rel, const std::vector<ColumnPathChain> & paths)
{
    for (const auto & entry : paths)
    {
        DB::Strings names;

        names.reserve(entry.path.size());
        for (const auto & path : entry.path)
        {
            names.push_back(path.cname);
        }
        rel.cols.emplace_back(SQLRelationCol(rel.name, names, entry.getBottomType(), entry.special));
    }
}

/// Adds `rel` to the current query level, creating the level when missing
static void addRelationToLevel(std::unordered_map<uint32_t, QueryLevel> & levels, const uint32_t level, const SQLRelation & rel)
{
    if (!levels.contains(level))
    {
        levels[level] = QueryLevel(level);
    }
    levels[level].rels.emplace_back(rel);
}

SQLRelation
StatementGenerator::createTableRelation(RandomGenerator & rg, const bool allow_internal_cols, const String & rel_name, const SQLTable & t)
{
    SQLRelation rel(rel_name);

    flatTableColumnPath(
        flat_tuple | flat_nested | flat_json | to_table_entries | collect_generated, t.cols, [](const SQLColumn &) { return true; });
    appendRelationCols(rel, this->table_entries);
    this->table_entries.clear();
    if (allow_internal_cols && (rel.cols.empty() || (rg.nextSmallNumber() < (this->inside_projection ? 6 : 3))))
    {
        if (t.isMergeTreeFamily(true) && this->allow_not_deterministic)
        {
            if (!this->inside_projection || rg.nextSmallNumber() < 2)
            {
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_block_number"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_block_offset"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_disk_name"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_data_version"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_granule_offset"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_index"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_starting_offset"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_uuid"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_partition_id"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_partition_value"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_row_exists"}, size_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_sample_factor"}, size_tp.get()));
            }
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_part_offset"}, size_tp.get()));
        }
        else if (t.isAnyS3Engine() || t.isAnyAzureEngine() || t.isAnyLakeEngine() || t.isFileEngine() || t.isURLEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_path"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_file"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_size"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_time"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_row_number"}, size_tp.get()));
            if (t.isAnyDeltaLakeEngine() || t.isAnyIcebergEngine())
            {
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_data_lake_snapshot_version"}, size_tp.get()));
                if (t.isAnyIcebergEngine())
                {
                    /// The metadata file read, and the row lineage of format version 3
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_iceberg_metadata_file_path"}, string_tp.get()));
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_last_updated_sequence_number"}, size_tp.get()));
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_row_id"}, size_tp.get()));
                }
                else if (t.isAnyDeltaLakeEngine())
                {
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_change_type"}, string_tp.get()));
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_commit_timestamp"}, size_tp.get()));
                    rel.cols.emplace_back(SQLRelationCol(rel_name, {"_commit_version"}, size_tp.get()));
                }
            }
            if (t.isURLEngine())
            {
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_headers"}));
            }
            else if (!t.isFileEngine())
            {
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_etag"}, string_tp.get()));
                rel.cols.emplace_back(SQLRelationCol(rel_name, {"_tags"}));
            }
        }
        else if (t.isDistributedEngine() || t.isAnyRemoteEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_shard_num"}, size_tp.get()));
        }
        else if (t.isMaterializedPostgreSQLEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_version"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_sign"}, string_tp.get()));
        }
        else if (t.isFileLogEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_filename"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_offset"}, size_tp.get()));
        }
        else if (t.isKafkaEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_topic"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_key"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_offset"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_timestamp"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_timestamp_ms"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_partition"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_headers", "name"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_headers", "value"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_raw_message"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_error"}, string_tp.get()));
        }
        else if (t.isNATSEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_subject"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_raw_message"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_error"}, string_tp.get()));
        }
        else if (t.isRabbitMQEngine())
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_exchange_name"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_channel_id"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_delivery_tag"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_redelivered"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_message_id"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_timestamp"}, size_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_raw_message"}, string_tp.get()));
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_error"}, string_tp.get()));
        }
        if (!this->inside_projection || rg.nextSmallNumber() < 2)
        {
            rel.cols.emplace_back(SQLRelationCol(rel_name, {"_table"}, string_tp.get()));
        }
    }
    if (rel.cols.empty())
    {
        /// Ensure at least one column
        rel.cols.emplace_back(SQLRelationCol(rel_name, {"c0"}));
    }
    return rel;
}

void StatementGenerator::addTableRelation(RandomGenerator & rg, const bool allow_internal_cols, const String & rel_name, const SQLTable & t)
{
    addRelationToLevel(this->levels, this->current_level, createTableRelation(rg, allow_internal_cols, rel_name, t));
}

SQLRelation StatementGenerator::createViewRelation(const String & rel_name, const SQLView & v)
{
    SQLRelation rel(rel_name);

    chassert(!v.cols.empty());
    for (const auto & entry : v.cols)
    {
        rel.cols.emplace_back(SQLRelationCol(rel_name, {entry}));
    }
    return rel;
}

void StatementGenerator::addViewRelation(const String & rel_name, const SQLView & v)
{
    addRelationToLevel(this->levels, this->current_level, createViewRelation(rel_name, v));
}

void StatementGenerator::addDictionaryRelation(const String & rel_name, const SQLDictionary & d)
{
    SQLRelation rel(rel_name);

    flatTableColumnPath(
        flat_tuple | flat_nested | flat_json | to_table_entries | collect_generated, d.cols, [](const SQLColumn &) { return true; });
    chassert(!this->table_entries.empty());
    appendRelationCols(rel, this->table_entries);
    this->table_entries.clear();
    addRelationToLevel(this->levels, this->current_level, rel);
}

void StatementGenerator::generateNextStatistics(RandomGenerator & rg, ColumnStatistics * cstats)
{
    const size_t nstats = (rg.nextMediumNumber() % static_cast<uint32_t>(ColumnStat_MAX)) + 1;

    for (uint32_t i = 1; i <= ColumnStat_MAX; i++)
    {
        ids.emplace_back(i);
    }
    std::shuffle(ids.begin(), ids.end(), rg.generator);
    for (size_t i = 0; i < nstats; i++)
    {
        const ColumnStat nstat = static_cast<ColumnStat>(ids[i]);

        if (i == 0)
        {
            cstats->set_stat(nstat);
        }
        else
        {
            cstats->add_other_stats(nstat);
        }
    }
    ids.clear();
}

void StatementGenerator::generateTableExpressionWith(
    RandomGenerator & rg,
    std::optional<SQLRelation> & rel,
    const bool use_global_agg,
    const bool draw_subqueries,
    const std::function<void()> & gen)
{
    const bool prev_allow_in_expression_alias = this->allow_in_expression_alias;
    const bool prev_allow_subqueries = this->allow_subqueries;

    withoutOuterScope(
        [&]()
        {
            this->levels[this->current_level] = QueryLevel(this->current_level);
            this->levels[this->current_level].global_aggregate = use_global_agg && rg.nextSmallNumber() < 9;
            this->levels[this->current_level].allow_aggregates = rg.nextMediumNumber() < 11;
            this->levels[this->current_level].allow_window_funcs = rg.nextMediumNumber() < 11;
            this->allow_in_expression_alias = rg.nextMediumNumber() < 11;
            if (draw_subqueries)
            {
                this->allow_subqueries = rg.nextMediumNumber() < 11;
            }
            if (rel.has_value() && !rel.value().cols.empty())
            {
                this->levels[this->current_level].rels.push_back(rel.value());
            }
            gen();
        });
    this->allow_in_expression_alias = prev_allow_in_expression_alias;
    this->allow_subqueries = prev_allow_subqueries;
}

void StatementGenerator::generateTableExpression(
    RandomGenerator & rg, std::optional<SQLRelation> & rel, const bool use_global_agg, const bool pred, Expr * expr)
{
    generateTableExpressionWith(
        rg, rel, use_global_agg, true, [&]() { pred ? generatePredicate(rg, expr) : generateExpression(rg, expr); });
}

void StatementGenerator::generateTTLExpression(RandomGenerator & rg, const std::optional<SQLTable> & t, Expr * ttl_expr)
{
    chassert(filtered_entries.empty());

    /// Prioritize TTL col
    for (const auto & entry : this->entries)
    {
        if (entry.special == ColumnSpecial::TTL_COL && rg.nextMediumNumber() < 96)
        {
            filtered_entries.emplace_back(std::ref<const ColumnPathChain>(entry));
        }
    }
    if (filtered_entries.empty())
    {
        for (const auto & entry : this->entries)
        {
            SQLType * tp = entry.getBottomType();

            if (!tp || (tp && (tp->getTypeClass() == SQLTypeClass::DATE || tp->getTypeClass() == SQLTypeClass::DATETIME)))
            {
                filtered_entries.emplace_back(std::ref<const ColumnPathChain>(entry));
            }
        }
    }
    if (!filtered_entries.empty() && rg.nextMediumNumber() < 96)
    {
        BinaryExpr * bexpr = ttl_expr->mutable_comp_expr()->mutable_binary_expr();
        IntervalExpr * ie = bexpr->mutable_rhs()->mutable_comp_expr()->mutable_interval();
        IntLiteral * il = ie->mutable_expr()->mutable_lit_val()->mutable_int_lit();

        bexpr->set_op(rg.nextMediumNumber() < 76 ? BinaryOperator::BINOP_PLUS : BinaryOperator::BINOP_MINUS);
        const ColumnPathChain & entry = rg.pickRandomly(filtered_entries).get();
        const SQLType * tp = entry.getBottomType();
        /// A Date column can't add sub-second intervals, e.g. `addMilliseconds`
        std::uniform_int_distribution<uint32_t> i_range(
            static_cast<uint32_t>(
                (tp && tp->getTypeClass() == SQLTypeClass::DATE) ? IntervalExpr_Interval_SECOND : IntervalExpr_Interval_NANOSECOND),
            static_cast<uint32_t>(IntervalExpr_Interval_YEAR));

        columnPathRef(entry, bexpr->mutable_lhs());
        ie->set_interval(static_cast<IntervalExpr_Interval>(i_range(rg.generator)));
        /// `EXTRACT` of a constant is never a valid TTL
        ie->set_use_extract(false);
        il->set_int_lit(rg.randomInt<int64_t>(-3, 10));
        filtered_entries.clear();
    }
    else
    {
        filtered_entries.clear();
        std::optional<SQLRelation> rel
            = t.has_value() ? std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t.value())) : std::nullopt;

        generateTableExpression(rg, rel, false, rg.nextMediumNumber() < 16, ttl_expr);
    }
}

void StatementGenerator::generateNextTTL(
    RandomGenerator & rg, const std::optional<SQLTable> & t, const TableEngine * te, TTLExpr * ttl_expr)
{
    const uint32_t nttls = rg.nextSmallNumber() < 9 ? 1 : rg.randomInt<uint32_t>(1, 3);

    for (uint32_t i = 0; i < nttls; i++)
    {
        const uint32_t nopt = rg.nextMediumNumber();
        TTLEntry * entry = i == 0 ? ttl_expr->mutable_ttl_expr() : ttl_expr->add_other_ttl();

        generateTTLExpression(rg, t, entry->mutable_time_expr());
        if (nopt < 26)
        {
            TTLUpdate * tupt = entry->mutable_update();
            const uint32_t nopt2 = rg.nextMediumNumber();

            if (nopt2 < 16)
            {
                tupt->set_codecs(generateNextCodecString(rg));
            }
            else if (!fc.disks.empty() && nopt2 < 31)
            {
                generateStorage(rg, tupt->mutable_storage());
            }
            else
            {
                TTLDelete * tdel = tupt->mutable_del();

                if (rg.nextSmallNumber() < 4)
                {
                    std::optional<SQLRelation> rel = (t.has_value() && !t.value().cols.empty())
                        ? std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t.value()))
                        : std::nullopt;

                    generateTableExpressionWith(
                        rg,
                        rel,
                        false,
                        true,
                        [&]() { generateWherePredicate(rg, tdel->mutable_where()->mutable_expr()->mutable_expr()); });
                }
            }
        }
        else if (
            nopt < 41 && te && !entries.empty()
            && ((te->has_order() && te->order().exprs_size()) || (te->has_primary_key() && te->primary_key().exprs_size())))
        {
            TTLGroupBy * gb = entry->mutable_group_by();
            ExprList * el = gb->mutable_expr_list();
            const TableKey & tk = te->has_primary_key() && te->primary_key().exprs_size() ? te->primary_key() : te->order();
            std::uniform_int_distribution<uint32_t> table_key_dist(1, tk.exprs_size());
            const uint32_t ttl_group_size = table_key_dist(rg.generator);
            const size_t nset = (rg.nextLargeNumber() % std::min<uint32_t>(static_cast<uint32_t>(this->entries.size()), UINT32_C(3))) + 1;

            for (uint32_t j = 0; j < ttl_group_size; j++)
            {
                const TableKeyExpr & tke = tk.exprs(j);
                Expr * expr = j == 0 ? el->mutable_expr() : el->add_extra_exprs();

                expr->CopyFrom(tke.expr());
            }

            std::shuffle(entries.begin(), entries.end(), rg.generator);
            for (size_t j = 0; j < nset; j++)
            {
                TTLSet * tset = j == 0 ? gb->mutable_ttl_set() : gb->add_other_ttl_set();

                columnPathRef(entries[j], tset->mutable_col());
                std::optional<SQLRelation> rel
                    = t.has_value() ? std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t.value())) : std::nullopt;
                /// Use global aggregate most of the time
                generateTableExpression(rg, rel, true, rg.nextMediumNumber() < 16, tset->mutable_expr());
            }
        }
    }
}

void StatementGenerator::pickUpNextCols(RandomGenerator & rg, const SQLTable & t, ColumnPathList * clist)
{
    flatTableColumnPath(flat_nested | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
    const uint32_t ocols = (rg.nextLargeNumber() % std::min<uint32_t>(static_cast<uint32_t>(this->entries.size()), UINT32_C(4))) + 1;
    std::shuffle(entries.begin(), entries.end(), rg.generator);
    for (uint32_t i = 0; i < ocols; i++)
    {
        columnPathRef(this->entries[i], i == 0 ? clist->mutable_col() : clist->add_other_cols());
    }
    entries.clear();
}

static const std::vector<std::string> multicolHash
    = {"halfMD5",
       "sipHash64",
       "sipHash128",
       "sipHash128Reference",
       "cityHash64",
       "farmFingerprint64",
       "farmHash64",
       "metroHash64",
       "murmurHash2_32",
       "murmurHash2_64",
       "gccMurmurHash",
       "kafkaMurmurHash",
       "murmurHash3_32",
       "murmurHash3_64",
       "murmurHash3_128",
       "xxh3",
       "xxh3_128"};

static const std::vector<std::string> datesHash
    = {"toYear",
       "toQuarter",
       "toMonth",
       "toDayOfYear",
       "toDayOfMonth",
       "toDayOfWeek",
       "toHour",
       "toMinute",
       "toSecond",
       "toMillisecond",
       "toUnixTimestamp",
       "toStartOfYear",
       "toStartOfISOYear",
       "toStartOfQuarter",
       "toStartOfMonth",
       "toLastDayOfMonth",
       "toMonday",
       "toStartOfWeek",
       "toLastDayOfWeek",
       "toStartOfDay",
       "toStartOfHour",
       "toStartOfMinute",
       "toStartOfSecond",
       "toStartOfMillisecond",
       "toStartOfMicrosecond",
       "toStartOfNanosecond",
       "toStartOfFiveMinutes",
       "toStartOfTenMinutes",
       "toStartOfFifteenMinutes",
       "toTime",
       "toRelativeYearNum",
       "toRelativeQuarterNum",
       "toRelativeMonthNum",
       "toRelativeWeekNum",
       "toRelativeDayNum",
       "toRelativeHourNum",
       "toRelativeMinuteNum",
       "toRelativeSecondNum",
       "toISOYear",
       "toISOWeek",
       "toWeek",
       "toYearWeek",
       "toDaysSinceYearZero",
       "timeSlot",
       "toYYYYMM",
       "toYYYYMMDD",
       "toYYYYMMDDhhmmss",
       "monthName",
       "toModifiedJulianDay",
       "toModifiedJulianDayOrNull"};

static const std::vector<std::string> arithmeticFuncs
    = {"plus",
       "minus",
       "multiply",
       "divide",
       "intDiv",
       "intDivOrZero",
       "ifNotFinite",
       "modulo",
       "moduloOrZero",
       "positiveModulo",
       "gcd",
       "lcm",
       "max2",
       "min2",
       "icebergBucket",
       "icebergTruncate"};

static const std::vector<std::string> icebergFuncs = {"icebergBucket", "icebergTruncate"};

/// The Iceberg year/month/day/hour transforms and the functions accepted as their aliases
static const std::vector<std::string> icebergDateFuncs
    = {"icebergYear",
       "icebergMonth",
       "icebergDay",
       "icebergHour",
       "toYearNumSinceEpoch",
       "toMonthNumSinceEpoch",
       "toRelativeDayNum",
       "toRelativeHourNum"};

void StatementGenerator::columnPathRef(const ColumnPathChain & entry, Expr * expr) const
{
    columnPathRef(entry, expr->mutable_comp_expr()->mutable_expr_stc()->mutable_col()->mutable_path());
}

void StatementGenerator::columnPathRef(const ColumnPathChain & entry, ColumnPath * cp) const
{
    for (size_t i = 0; i < entry.path.size(); i++)
    {
        Column * col = i == 0 ? cp->mutable_col() : cp->add_sub_cols();

        col->set_column(entry.path[i].cname);
    }
}

void StatementGenerator::entryOrConstant(RandomGenerator & rg, const ColumnPathChain & entry, Expr * expr)
{
    if (rg.nextBool())
    {
        columnPathRef(entry, expr);
    }
    else
    {
        std::uniform_int_distribution<uint32_t> op_range(0, rg.nextBool() ? 1024 : 65536);

        expr->mutable_lit_val()->mutable_int_lit()->set_uint_lit(op_range(rg.generator));
    }
}

void StatementGenerator::colRefOrExpression(
    RandomGenerator & rg, const SQLRelation & rel, const SQLBase & b, const ColumnPathChain & entry, Expr * expr)
{
    SQLType * tp = entry.getBottomType();
    const uint32_t datetime_func = 15
        * static_cast<uint32_t>(hasType<DateType>(false, true, false, tp) || hasType<TimeType>(false, true, false, tp)
                                || hasType<DateTimeType>(false, true, false, tp));
    const uint32_t modulo_func = 15 * static_cast<uint32_t>(hasType<IntType>(true, true, false, tp));
    const uint32_t one_arg_func = 5;
    const uint32_t hash_func = 10 * static_cast<uint32_t>(b.engine.value != SummingMergeTree);
    const uint32_t rand_expr = 15;
    const uint32_t rand_func = 5 * static_cast<uint32_t>(this->allow_not_deterministic);
    const uint32_t arithmetic_func = 5;
    const uint32_t col_ref = 40;

    rg.pickWeighted(
        {{datetime_func,
          [&]
          {
              /// Use date functions for partitioning/keys
              SQLFuncCall * func_call = expr->mutable_comp_expr()->mutable_func_call();

              func_call->mutable_func()->set_catalog_func(
                  rg.pickRandomly((b.isAnyIcebergEngine() && rg.nextBool()) ? icebergDateFuncs : datesHash));
              columnPathRef(entry, func_call->add_args()->mutable_expr());
          }},
         {modulo_func,
          [&]
          {
              /// Use modulo function for partitioning/keys
              BinaryExpr * bexpr = expr->mutable_comp_expr()->mutable_binary_expr();

              entryOrConstant(rg, entry, bexpr->mutable_lhs());
              bexpr->set_op(BinaryOperator::BINOP_PERCENT);
              entryOrConstant(rg, entry, bexpr->mutable_rhs());
          }},
         {one_arg_func,
          [&]
          {
              /// Use any one arg function
              SQLFuncCall * func_call = expr->mutable_comp_expr()->mutable_func_call();

              func_call->mutable_func()->set_catalog_func(
                  (b.isAnyIcebergEngine() && rg.nextBool()) ? "identity" : rg.pickRandomly(this->one_arg_funcs).fname);
              columnPathRef(entry, func_call->add_args()->mutable_expr());
          }},
         {hash_func,
          [&]
          {
              /// Use hash
              SQLFuncCall * func_call = expr->mutable_comp_expr()->mutable_func_call();

              func_call->mutable_func()->set_catalog_func(rg.pickRandomly(multicolHash));
              columnPathRef(entry, func_call->add_args()->mutable_expr());
          }},
         {rand_expr,
          [&]
          {
              /// Use a random expression
              std::optional<SQLRelation> opt_rel = std::make_optional<SQLRelation>(rel);

              generateTableExpression(rg, opt_rel, false, rg.nextMediumNumber() < 16, expr);
          }},
         {rand_func,
          [&]
          {
              /// Use random func
              expr->mutable_comp_expr()->mutable_func_call()->mutable_func()->set_catalog_func("rand");
          }},
         {arithmetic_func,
          [&]
          {
              /// Use arithmetic function
              SQLFuncCall * func_call = expr->mutable_comp_expr()->mutable_func_call();

              func_call->mutable_func()->set_catalog_func(
                  rg.pickRandomly((b.isAnyIcebergEngine() && rg.nextBool()) ? icebergFuncs : arithmeticFuncs));
              entryOrConstant(rg, entry, func_call->add_args()->mutable_expr());
              entryOrConstant(rg, entry, func_call->add_args()->mutable_expr());
          }},
         {col_ref,
          [&]
          {
              /// Reference a column
              columnPathRef(entry, expr);
          }}});
}

void StatementGenerator::generateTableKey(
    RandomGenerator & rg, const SQLRelation & rel, const SQLBase & b, const bool allow_asc_desc, TableKey * tkey)
{
    if (!entries.empty() && rg.nextSmallNumber() < 8)
    {
        if (rg.nextSmallNumber() < 3)
        {
            /// Generate a random key
            const uint32_t nkeys = rg.randomInt<uint32_t>(1, 3);

            for (uint32_t i = 0; i < nkeys; i++)
            {
                TableKeyExpr * tke = tkey->add_exprs();
                std::optional<SQLRelation> opt_rel = std::make_optional<SQLRelation>(rel);

                generateTableExpression(rg, opt_rel, false, rg.nextMediumNumber() < 16, tke->mutable_expr());
                if (allow_asc_desc && rg.nextSmallNumber() < 3)
                {
                    tke->set_asc_desc(rg.nextBool() ? AscDesc::ASC : AscDesc::DESC);
                }
            }
        }
        else
        {
            const size_t ocols = (rg.nextLargeNumber() % std::min<size_t>(entries.size(), UINT32_C(3))) + 1;

            std::shuffle(entries.begin(), entries.end(), rg.generator);
            if (b.engine.value != SummingMergeTree && rg.nextSmallNumber() < 3)
            {
                /// Use a single expression for the entire table
                /// See https://github.com/ClickHouse/ClickHouse/issues/72043 for SummingMergeTree exception
                TableKeyExpr * tke = tkey->add_exprs();
                Expr * expr = tke->mutable_expr();
                SQLFuncCall * func_call = expr->mutable_comp_expr()->mutable_func_call();

                func_call->mutable_func()->set_catalog_func(rg.pickRandomly(multicolHash));
                for (size_t i = 0; i < ocols; i++)
                {
                    columnPathRef(this->entries[i], func_call->add_args()->mutable_expr());
                }
                if (allow_asc_desc && rg.nextSmallNumber() < 3)
                {
                    tke->set_asc_desc(rg.nextBool() ? AscDesc::ASC : AscDesc::DESC);
                }
            }
            else
            {
                for (size_t i = 0; i < ocols; i++)
                {
                    TableKeyExpr * tke = tkey->add_exprs();

                    colRefOrExpression(rg, rel, b, this->entries[i], tke->mutable_expr());
                    if (allow_asc_desc && rg.nextSmallNumber() < 3)
                    {
                        tke->set_asc_desc(rg.nextBool() ? AscDesc::ASC : AscDesc::DESC);
                    }
                }
            }
        }
    }
}

template <typename T>
String StatementGenerator::setMergeTableParameter(RandomGenerator & rg, const String & initial)
{
    const uint32_t noption = rg.nextSmallNumber();

    if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
    {
        if (collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases) && noption < 4)
        {
            const std::shared_ptr<SQLDatabase> & d = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));

            return d->getName();
        }
    }
    else if constexpr (std::is_same_v<T, SQLTable>)
    {
        if (collectionHas<SQLTable>(attached_tables) && noption < 4)
        {
            const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

            return t.getBaseName();
        }
    }
    else if constexpr (std::is_same_v<T, SQLView>)
    {
        if (collectionHas<SQLView>(attached_views) && noption < 4)
        {
            const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(attached_views));

            return v.getBaseName();
        }
    }
    else if constexpr (std::is_same_v<T, SQLDictionary>)
    {
        if (collectionHas<SQLDictionary>(attached_dictionaries) && noption < 4)
        {
            const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(attached_dictionaries));

            return d.getBaseName();
        }
    }
    else
    {
        UNREACHABLE();
    }
    if (noption < 7)
    {
        return initial + std::to_string(rg.nextSmallNumber() - 1) + ".*";
    }
    else if (noption < 10)
    {
        const uint32_t first = rg.nextSmallNumber() - 1;
        const uint32_t second = std::max(rg.nextSmallNumber() - 1, first);

        return fmt::format("{}[{}-{}].*", rg.nextBool() ? initial : "", first, second);
    }
    else if constexpr (std::is_same_v<T, std::shared_ptr<SQLDatabase>>)
    {
        return "default";
    }
    else
    {
        return initial + "0";
    }
}

template <typename T>
void StatementGenerator::randomEngineParams(RandomGenerator & rg, std::optional<SQLRelation> & rel, T * te)
{
    const uint32_t nparams = std::min(this->remainingWidth(), rg.nextSmallNumber() - 1);

    te->clear_params();
    for (uint32_t i = 0; i < nparams; i++)
    {
        generateTableExpression(rg, rel, false, rg.nextMediumNumber() < 16, te->add_params()->mutable_expr());
        this->width++;
    }
    this->width -= nparams;
}

/// Whether `expr` is a plain reference to the column path of `entry`
static bool isColumnRef(const Expr & expr, const ColumnPathChain & entry)
{
    if (!expr.has_comp_expr() || !expr.comp_expr().has_expr_stc())
    {
        return false;
    }
    const ColumnPath & cp = expr.comp_expr().expr_stc().col().path();

    if (static_cast<size_t>(cp.sub_cols_size()) + 1 != entry.path.size() || cp.col().column() != entry.path[0].cname)
    {
        return false;
    }
    for (int i = 0; i < cp.sub_cols_size(); i++)
    {
        if (cp.sub_cols(i).column() != entry.path[i + 1].cname)
        {
            return false;
        }
    }
    return true;
}

static bool keyHasColumn(const TableKey & tk, const ColumnPathChain & entry)
{
    return std::any_of(tk.exprs().begin(), tk.exprs().end(), [&](const TableKeyExpr & tke) { return isColumnRef(tke.expr(), entry); });
}

void StatementGenerator::generateMergeTreeEngineDetails(
    RandomGenerator & rg,
    const SQLRelation & rel,
    SQLBase & b,
    const bool add_pkey,
    const std::optional<String> & inline_pkey,
    TableEngine * te)
{
    /// The inline PRIMARY KEY column, as a key of its own
    TableKey inline_key;
    const ColumnPathChain pk_entry(std::nullopt, ColumnSpecial::NONE, std::nullopt, {ColumnPathChainEntry(inline_pkey.value_or(""), nullptr)});
    const SQLTable * bt = dynamic_cast<const SQLTable *>(&b);

    if (inline_pkey.has_value())
    {
        columnPathRef(pk_entry, inline_key.add_exprs()->mutable_expr());
    }
    if (rg.nextSmallNumber() < 9)
    {
        generateTableKey(rg, rel, b, b.peer_table != PeerTableDatabase::ClickHouse, te->mutable_order());
        if (inline_pkey.has_value())
        {
            /// The primary key must be a prefix of the sorting key, without duplicates
            auto * exprs = te->mutable_order()->mutable_exprs();

            exprs->erase(
                std::remove_if(exprs->begin(), exprs->end(), [&](const TableKeyExpr & tke) { return isColumnRef(tke.expr(), pk_entry); }),
                exprs->end());
            exprs->Add()->CopyFrom(inline_key.exprs(0));
            for (int i = exprs->size() - 1; i > 0; i--)
            {
                exprs->SwapElements(i, i - 1);
            }
        }
    }
    if (te->has_order() && add_pkey && rg.nextSmallNumber() < 5)
    {
        /// Pkey is a subset of order by
        TableKey * tkey = te->mutable_primary_key();

        if (te->order().exprs_size())
        {
            std::uniform_int_distribution<uint32_t> table_order_by(1, te->order().exprs_size());
            const uint32_t pkey_size = table_order_by(rg.generator);

            for (uint32_t i = 0; i < pkey_size; i++)
            {
                const TableKeyExpr & tke = te->order().exprs(i);

                tkey->add_exprs()->mutable_expr()->CopyFrom(tke.expr());
            }
        }
    }
    else if (!te->has_order() && add_pkey)
    {
        generateTableKey(rg, rel, b, false, te->mutable_primary_key());
    }
    if (rg.nextSmallNumber() < 4)
    {
        generateTableKey(rg, rel, b, false, te->mutable_partition_by());
    }
    /// UNIQUE KEY takes only stored top-level columns, on plain MergeTree without projections.
    /// TTL is rejected too, so the caller drops it, views get TTL only when not deterministic
    if (b.engine.value == MergeTree && (bt ? bt->proj_counter == 0 : b.isDeterministic()))
    {
        for (const auto & entry : this->entries)
        {
            if (entry.path.size() == 1
                && (!entry.dmod.has_value() || (entry.dmod.value() != DModifier::DEF_ALIAS && entry.dmod.value() != DModifier::DEF_EPHEMERAL)))
            {
                this->filtered_entries.emplace_back(std::ref<const ColumnPathChain>(entry));
            }
        }
    }
    if (!this->filtered_entries.empty() && rg.nextSmallNumber() < 3)
    {
        TableKey * ukey = te->mutable_unique_key();
        const uint32_t ncols
            = rg.randomInt<uint32_t>(1, std::min<uint32_t>(static_cast<uint32_t>(this->filtered_entries.size()), UINT32_C(3)));

        b.engine.has_unique_key = true;
        std::shuffle(this->filtered_entries.begin(), this->filtered_entries.end(), rg.generator);
        for (uint32_t i = 0; i < ncols; i++)
        {
            columnPathRef(this->filtered_entries[i].get(), ukey->add_exprs()->mutable_expr());
        }
    }
    this->filtered_entries.clear();

    /// The sampling key must be in the primary key, which is the sorting key when not given
    const TableKey & tpk = te->primary_key().exprs_size() ? te->primary_key() : (inline_pkey.has_value() ? inline_key : te->order());
    if (tpk.exprs_size() && !b.isDeterministic() && rg.nextSmallNumber() < 5)
    {
        /// Try to add sample key
        for (const auto & entry : this->entries)
        {
            const auto * itp = dynamic_cast<IntType *>(entry.getBottomType());

            if (itp && itp->is_unsigned && keyHasColumn(tpk, entry))
            {
                this->filtered_entries.emplace_back(std::ref<const ColumnPathChain>(entry));
            }
        }
        if (!this->filtered_entries.empty())
        {
            /// only 1 column can be in sample by
            TableKey * tkey = te->mutable_sample_by();

            columnPathRef(rg.pickRandomly(this->filtered_entries).get(), tkey->add_exprs()->mutable_expr());
            this->filtered_entries.clear();
        }
    }
    if (te->has_engine() && b.random_engine)
    {
        std::optional<SQLRelation> opt_rel = std::make_optional<SQLRelation>(rel);

        randomEngineParams<TableEngine>(rg, opt_rel, te);
    }
    else
    {
        if (te->has_engine() && b.isReplicatedOrSharedMergeTree() && rg.nextSmallNumber() < 8)
        {
            /// Replicated table params must come first when set
            std::vector<TableEngineParam> temp_params;
            const uint32_t nopt = rg.nextSmallNumber();

            if (collectionHas<SQLTable>(replicated_tables) && nopt < 7)
            {
                /// Add as a replica to another table
                SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(replicated_tables));

                b.shard_counter = t.shard_counter;
                if (rg.nextBool())
                    ++t.shard_counter;
                b.replica_counter = t.replica_counter;
                if (rg.nextBool())
                    ++t.replica_counter;
                b.replica_db = t.getDatabaseName();
                b.replica_table = t.getBaseName(false);
                b.shard_name = "s" + std::to_string(b.shard_counter);
                b.replica_name = "r" + std::to_string(b.replica_counter);
            }
            else if (nopt < 9)
            {
                /// Make this the first replica of all
                b.shard_counter = b.replica_counter = 1;
                b.replica_db = b.getDatabaseName();
                b.replica_table = b.getBaseName(false);
                b.shard_name = "s0";
                b.replica_name = "r0";
            }
            else
            {
                /// Use default as last case
                b.shard_name = "{shard}";
                b.replica_db = "{database}";
                b.replica_table = "{table}";
                b.replica_name = "{replica}";
            }
            b.keeper_path = fmt::format("/clickhouse/tables/{}/{}/{}", b.shard_name, b.replica_db, b.replica_table);

            for (const auto & item : te->params())
            {
                temp_params.emplace_back(item);
            }
            te->clear_params();
            te->add_params()->set_svalue(b.keeper_path);
            te->add_params()->set_svalue(b.replica_name);
            for (const auto & item : temp_params)
            {
                *te->add_params() = item;
            }
        }
        if (te->has_engine() && (b.engine.value == SummingMergeTree || b.engine.value == CoalescingMergeTree))
        {
            /// The columns to sum are top-level columns not used by the sorting key, `Nested` members are rejected
            const TableKey & sorting_key = te->has_order() ? te->order() : (te->primary_key().exprs_size() ? te->primary_key() : inline_key);
            String sorting_str;

            for (const auto & tke : sorting_key.exprs())
            {
                SQLExprToString(sorting_str, tke.expr());
                sorting_str += " ";
            }
            for (const auto & entry : this->entries)
            {
                Expr ref;
                String ref_str;

                columnPathRef(entry, &ref);
                SQLExprToString(ref_str, ref);
                if (entry.path.size() == 1 && !sorting_str.contains(ref_str))
                {
                    this->filtered_entries.emplace_back(std::ref<const ColumnPathChain>(entry));
                }
            }
        }
        if (!this->filtered_entries.empty() && rg.nextSmallNumber() < 4)
        {
            /// Optional list of columns to be summed
            ColumnPathList * clist = te->add_params()->mutable_col_list();
            const size_t ncols
                = (rg.nextMediumNumber() % std::min<uint32_t>(static_cast<uint32_t>(this->filtered_entries.size()), UINT32_C(4))) + 1;

            std::shuffle(this->filtered_entries.begin(), this->filtered_entries.end(), rg.generator);
            for (size_t i = 0; i < ncols; i++)
            {
                columnPathRef(this->filtered_entries[i].get(), i == 0 ? clist->mutable_col() : clist->add_other_cols());
            }
        }
        this->filtered_entries.clear();
    }
}

void StatementGenerator::setClusterInfo(RandomGenerator & rg, SQLBase & b) const
{
    /// Don't use on CLUSTER with ReplicatedMergeTrees or SharedMergeTrees
    if (!fc.clusters.empty() && !b.isShared() && (!b.db || !b.db->isSharedDatabase()) && (b.db || !supports_cloud_features)
        && rg.nextSmallNumber() < (b.engine.option.has_value() ? 9 : 5))
    {
        if (b.db && b.db->cluster.has_value() && rg.nextSmallNumber() < 9)
        {
            b.cluster = b.db->cluster;
        }
        else
        {
            b.cluster = rg.pickRandomly(fc.clusters);
        }
    }
}

void StatementGenerator::setRandomShardKey(RandomGenerator & rg, const std::optional<SQLTable> & t, Expr * expr)
{
    if (this->allow_not_deterministic && rg.nextMediumNumber() < 26)
    {
        /// Use random sharding key sometimes
        expr->mutable_comp_expr()->mutable_func_call()->mutable_func()->set_catalog_func("rand");
    }
    else if (t.has_value())
    {
        const SQLTable & tt = t.value();

        flatTableColumnPath(
            to_remote_entries | flat_tuple | flat_nested | flat_json | collect_generated, tt.cols, [](const SQLColumn &) { return true; });
        const ColumnPathChain entry = rg.pickRandomly(this->remote_entries);
        this->remote_entries.clear();
        colRefOrExpression(rg, createTableRelation(rg, true, "", tt), tt, entry, expr);
    }
    else
    {
        expr->mutable_lit_val()->set_no_quote_str("c" + std::to_string(rg.randomInt<uint32_t>(0, (fc.max_columns - 1))));
    }
}

/// Runs `fn` with the shared scratch lists set aside, for a caller that is iterating one of them
void StatementGenerator::withoutScratchLists(const std::function<void()> & fn)
{
    std::vector<uint32_t> ids_backup;
    std::vector<ColumnPathChain> entries_backup;
    std::vector<ColumnPathChain> table_entries_backup;
    std::vector<ColumnPathChain> remote_entries_backup;
    std::vector<std::reference_wrapper<const ColumnPathChain>> filtered_entries_backup;
    const auto swap_scratch_lists = [&]
    {
        std::swap(ids_backup, this->ids);
        std::swap(entries_backup, this->entries);
        std::swap(table_entries_backup, this->table_entries);
        std::swap(remote_entries_backup, this->remote_entries);
        std::swap(filtered_entries_backup, this->filtered_entries);
    };

    swap_scratch_lists();
    fn();
    swap_scratch_lists();
}

/// The default expression of a column: an expression over the columns of the table
void StatementGenerator::generateDefaultExpression(RandomGenerator & rg, const SQLTable & t, const bool allow_internal_cols, Expr * expr)
{
    std::optional<SQLRelation> rel = std::make_optional<SQLRelation>(createTableRelation(rg, allow_internal_cols, "", t));

    generateTableExpression(rg, rel, false, rg.nextMediumNumber() < 16, expr);
}

/// A default modifier with the expression `gen` makes. EPHEMERAL has one only sometimes
void StatementGenerator::generateDefaultModifier(
    RandomGenerator & rg, const DModifier dmod, DefaultModifier * def_value, const std::function<void(Expr *)> & gen)
{
    def_value->set_dvalue(dmod);
    if (dmod != DModifier::DEF_EPHEMERAL || rg.nextMediumNumber() < 21)
    {
        gen(def_value->mutable_expr());
    }
}

/// The type of a column in the structure of a table function, sometimes followed by the clauses a column of
/// CREATE TABLE takes, as the structure has the same syntax. Only the type when the structure has to be exact.
/// `nested`: the column is an array of `tp`. `any_modifier`: the table function takes every default modifier.
String StatementGenerator::nextStructureColumnType(
    RandomGenerator & rg, SQLType * tp, const String & type_name, const SQLTable * t, const bool nested, const bool any_modifier)
{
    if (!this->allow_not_deterministic || rg.nextMediumNumber() > 15)
    {
        return type_name;
    }
    ColumnDef cd;
    bool has_type = true;

    /// The callers are iterating the scratch lists the expression generators use
    withoutScratchLists(
        [&]
        {
            if (rg.nextSmallNumber() < 7)
            {
                /// Most table functions accept DEFAULT only, and reject MATERIALIZED, ALIAS and EPHEMERAL after parsing them
                DefaultModifier * def_value = cd.mutable_defaultv();
                std::uniform_int_distribution<uint32_t> dmod_range(1, static_cast<uint32_t>(DModifier_MAX));
                const DModifier dmod = (!any_modifier && rg.nextSmallNumber() < 8) ? DModifier::DEF_DEFAULT
                                                                                 : static_cast<DModifier>(dmod_range(rg.generator));

                generateDefaultModifier(
                    rg,
                    dmod,
                    def_value,
                    [&](Expr * expr)
                    {
                        if (!t || rg.nextSmallNumber() < 6)
                        {
                            /// A constant of the column type
                            const String value = tp->appendRandomRawValue(rg, *this);

                            expr->mutable_lit_val()->set_no_quote_str(nested ? ("[" + value + "]") : value);
                        }
                        else
                        {
                            generateDefaultExpression(rg, *t, false, expr);
                        }
                    });
                /// With an expression the type is optional, it is then taken from the expression
                has_type = !def_value->has_expr() || dmod == DModifier::DEF_EPHEMERAL || rg.nextSmallNumber() > 2;
            }
            if (rg.nextSmallNumber() < 3)
            {
                cd.set_comment(nextComment(rg));
            }
            if (rg.nextSmallNumber() < 3)
            {
                cd.set_codecs(generateNextCodecStringForType(rg, tp, !t || !t->isDeterministic()));
            }
            if (rg.nextSmallNumber() < 3)
            {
                generateNextStatistics(rg, cd.mutable_stats());
            }
            if (t && rg.nextSmallNumber() < 3)
            {
                flatTableColumnPath(flat_tuple | flat_nested, t->cols, [](const SQLColumn &) { return true; });
                generateTTLExpression(rg, std::make_optional<SQLTable>(*t), cd.mutable_ttl_expr());
                this->entries.clear();
            }
            cd.set_is_pkey(rg.nextMediumNumber() < 6);
            if (rg.nextSmallNumber() < 3)
            {
                /// The column settings of MergeTree, others have none
                generateSettingValues(rg, allColumnSettings.at(TableEngineValues::MergeTree), cd.mutable_setting_values());
            }
        });

    String buf = has_type ? type_name : "";
    SQLColumnDefClausesToString(buf, cd);
    /// Without a type, drop the space before the first clause
    return has_type ? buf : buf.substr(1);
}

/// The structure of the table for a table function reading or writing `path`. For a hive path, the
/// `key=value` partition keys are sometimes declared too, with random types that may not fit the values in it.
String StatementGenerator::getTableStructure(RandomGenerator & rg, const SQLTable & t, const String & path, const bool escape)
{
    String buf;
    bool first = true;
    const bool allCols = this->allow_not_deterministic && rg.nextSmallNumber() < 4;

    flatTableColumnPath(to_remote_entries, t.cols, [&](const SQLColumn & c) { return allCols || c.canBeInserted(); });
    if (this->remote_entries.empty())
    {
        /// The model may have no insertable columns, e.g. a lake table whose only column kept a default
        /// modifier the external catalog can't express. Don't return an empty structure string, use all columns
        flatTableColumnPath(to_remote_entries, t.cols, [](const SQLColumn &) { return true; });
    }
    if (this->allow_not_deterministic)
    {
        std::shuffle(this->remote_entries.begin(), this->remote_entries.end(), rg.generator);
    }
    for (const auto & entry : this->remote_entries)
    {
        const String type_name = entry.getBottomType()->typeName(escape, false)
            + (entry.nullable.has_value() ? (entry.nullable.value() ? " NULL" : " NOT NULL") : "");

        buf += fmt::format(
            "{}{} {}", first ? "" : ", ", entry.getBottomNameSQL(), nextStructureColumnType(rg, entry.getBottomType(), type_name, &t, false, false));
        first = false;
    }
    this->remote_entries.clear();
    if (const size_t hive_pos = path.find("_hive/"); hive_pos != String::npos)
    {
        for (size_t start = hive_pos + 6, end = 0; start < path.size(); start = end + 1)
        {
            end = path.find('/', start);
            if (end == String::npos)
                end = path.size();
            const size_t eq = path.find('=', start);
            if (eq < end && rg.nextSmallNumber() < 4)
            {
                uint32_t col_counter = 0;
                const uint64_t type_mask_backup = this->next_type_mask;

                this->next_type_mask = fc.type_mask & ~allow_nested;
                const auto tp = randomNextType(rg, this->next_type_mask, col_counter, nullptr);
                this->next_type_mask = type_mask_backup;
                buf += ", `" + path.substr(start, eq - start) + "` " + tp->typeName(escape, false);
            }
        }
    }
    return buf;
}

static void dupTableDef(SQLTable & next, const SQLTable & t)
{
    next.cols.clear();
    for (const auto & col : t.cols)
    {
        next.cols[col.first] = col.second;
    }
    next.col_counter = t.col_counter;
    next.idx_counter = t.idx_counter;
    next.hidx_counter = t.hidx_counter;
    next.proj_counter = t.proj_counter;
    next.constr_counter = t.constr_counter;
}

/// Indexes and codecs over the columns an inner table of `TimeSeries` gets by default. Codecs only for
/// the columns without one already, as the engine declares codecs for the samples, bucket and time columns
void StatementGenerator::addTimeSeriesInnerColumns(RandomGenerator & rg, const TimeSeriesTarget target, TableDef * tdef)
{
    SQLTable tbl;
    std::vector<SubType> id_elements;
    const bool is_samples = target == TimeSeriesTarget::TS_SAMPLES || target == TimeSeriesTarget::TS_RECENT_SAMPLES;
    const uint32_t nidxs = rg.randomInt<uint32_t>(0, 2);
    const uint32_t ncodecs = rg.randomInt<uint32_t>(nidxs == 0 ? 1 : 0, 2);
    /// The caller is in the middle of using the columns of the outer table
    std::vector<ColumnPathChain> outer_entries = std::move(this->entries);

    const auto add_col = [&](const String & name, std::unique_ptr<SQLType> tp)
    {
        SQLColumn col;

        col.cname = name;
        col.tp = std::move(tp);
        tbl.cols[name] = std::move(col);
    };

    this->entries.clear();
    if (target == TimeSeriesTarget::TS_METRIC_FAMILIES)
    {
        add_col("metric_family", std::make_unique<StringType>(std::nullopt));
        add_col("type", std::make_unique<LowCardinality>(std::make_unique<StringType>(std::nullopt)));
        add_col("unit", std::make_unique<LowCardinality>(std::make_unique<StringType>(std::nullopt)));
        add_col("help", std::make_unique<StringType>(std::nullopt));
    }
    else
    {
        id_elements.emplace_back(std::nullopt, std::make_unique<IntType>(64, true));
        id_elements.emplace_back(std::nullopt, std::make_unique<LowCardinality>(std::make_unique<UUIDType>()));
        add_col("id", std::make_unique<TupleType>(false, std::move(id_elements)));
    }
    if (target == TimeSeriesTarget::TS_TAGS)
    {
        add_col("metric_name", std::make_unique<LowCardinality>(std::make_unique<StringType>(std::nullopt)));
        add_col(
            "tags",
            std::make_unique<MapType>(
                std::make_unique<LowCardinality>(std::make_unique<StringType>(std::nullopt)), std::make_unique<StringType>(std::nullopt)));
    }
    else if (target != TimeSeriesTarget::TS_METRIC_FAMILIES)
    {
        for (const auto & name : is_samples ? DB::Strings{"bucket", "min_time", "max_time"} : DB::Strings{"min_time", "max_time"})
        {
            add_col(name, std::make_unique<DateTimeType>(true, std::optional<const uint32_t>(3), std::nullopt));
        }
    }
    for (uint32_t i = 0; i < nidxs; i++)
    {
        addTableIndex(rg, tbl, IndexUsage::TableIndex, tdef->add_table_defs()->mutable_idx_def());
    }
    if (is_samples)
    {
        /// These have codecs from the engine already, redeclaring them fails
        for (const auto & name : {"bucket", "min_time", "max_time"})
        {
            tbl.cols.erase(name);
        }
    }
    for (uint32_t i = 0; i < ncodecs; i++)
    {
        addTableCodec(rg, tbl, tdef->add_table_defs()->mutable_codec_decl());
    }
    /// Any order of the items is accepted
    std::shuffle(tdef->mutable_table_defs()->begin(), tdef->mutable_table_defs()->end(), rg.generator);
    this->entries = std::move(outer_entries);
}

bool StatementGenerator::generateEngineDetails(
    RandomGenerator & rg,
    const SQLRelation & rel,
    SQLBase & b,
    const bool add_pkey,
    TableEngine * te,
    const std::optional<String> & inline_pkey)
{
    bool dup_target = false;
    const bool allow_shared_tbl = supports_cloud_features && (fc.engine_mask & allow_shared) != 0;
    /// Sometimes `Replicated` or `Shared`, among the allowed ones
    const auto next_engine_option = [&]() -> std::optional<TableEngineOption>
    {
        std::vector<TableEngineOption> options;

        if ((fc.engine_mask & allow_replicated) != 0)
        {
            options.emplace_back(TReplicated);
        }
        if (allow_shared_tbl)
        {
            options.emplace_back(TShared);
        }
        return (!options.empty() && rg.nextSmallNumber() < 4) ? std::make_optional(rg.pickRandomly(options)) : std::nullopt;
    };

    /// Set what the filename is going to be first
    b.setTablePath(rg, fc, connections.hasDolorConnection());
    if (b.isMergeTreeFamily())
    {
        const std::optional<TableEngineOption> toption = te->has_engine() ? next_engine_option() : std::nullopt;

        if (toption.has_value())
        {
            b.engine.option = toption;
            te->set_toption(toption.value());
        }
        generateMergeTreeEngineDetails(rg, rel, b, add_pkey, inline_pkey, te);
    }
    else if (te->has_engine() && b.random_engine)
    {
        std::optional<SQLRelation> opt_rel = std::make_optional<SQLRelation>(rel);

        randomEngineParams<TableEngine>(rg, opt_rel, te);
    }
    else if (te->has_engine() && b.isFileEngine())
    {
        if (b.integration == IntegrationCall::Dolor)
        {
            /// Ask Spark to write the data file before ClickHouse creates the table over it
            if (SQLTable * t = dynamic_cast<SQLTable *>(&b))
            {
                connections.createExternalDatabaseTable(rg, *t, entries, te);
            }
        }
        if (b.file_format.has_value())
        {
            te->add_params()->set_in_out(b.file_format.value());
        }
        te->add_params()->set_svalue(b.getTablePath(rg, false));
        if (b.file_comp.has_value())
        {
            te->add_params()->set_svalue(b.file_comp.value());
        }
    }
    else if (te->has_engine() && b.isFileLogEngine())
    {
        if (b.integration == IntegrationCall::Dolor)
        {
            /// Ask dolor to create the directory or the file before ClickHouse creates the table over it
            if (SQLTable * t = dynamic_cast<SQLTable *>(&b))
            {
                connections.createExternalDatabaseTable(rg, *t, entries, te);
            }
        }
        te->add_params()->set_svalue(b.getTablePath(rg, false));
        te->add_params()->set_svalue(b.file_format.value());
    }
    else if (te->has_engine() && b.isJoinEngine())
    {
        const size_t ncols = (rg.nextMediumNumber() % std::min<uint32_t>(static_cast<uint32_t>(entries.size()), UINT32_C(3))) + 1;
        std::uniform_int_distribution<uint32_t> join_type_range(1, static_cast<uint32_t>(J_FULL));
        const JoinType jt = static_cast<JoinType>(join_type_range(rg.generator));

        te->add_params()->set_join_const(rg.pickRandomly(StatementGenerator::joinMappings.at(jt)));
        te->add_params()->set_join_op(jt);

        std::shuffle(entries.begin(), entries.end(), rg.generator);
        for (size_t i = 0; i < ncols; i++)
        {
            columnPathRef(entries[i], te->add_params()->mutable_cols());
        }
    }
    else if (
        te->has_engine()
        && (b.isMySQLEngine() || b.isPostgreSQLEngine() || b.isMaterializedPostgreSQLEngine() || b.isSQLiteEngine() || b.isMongoDBEngine()
            || b.isRedisEngine() || b.isAnyStreamingEngine() || b.isURLEngine()))
    {
        if (SQLTable * t = dynamic_cast<SQLTable *>(&b))
        {
            connections.createExternalDatabaseTable(rg, *t, entries, te);
        }
        if (b.isURLEngine())
        {
            if (b.file_format.has_value())
            {
                te->add_params()->set_in_out(b.file_format.value());
            }
            if (b.file_comp.has_value())
            {
                te->add_params()->set_svalue(b.file_comp.value());
            }
        }
    }
    else if (te->has_engine() && b.isMergeEngine())
    {
        String mergeDesc;
        const uint32_t nopt2 = rg.nextSmallNumber();

        te->add_params()->set_regexp(setMergeTableParameter<std::shared_ptr<SQLDatabase>>(rg, "d"));
        if (nopt2 < 3)
        {
            mergeDesc = setMergeTableParameter<SQLTable>(rg, "t");
        }
        else if (nopt2 < 5)
        {
            mergeDesc = setMergeTableParameter<SQLView>(rg, "v");
        }
        else
        {
            mergeDesc = setMergeTableParameter<SQLDictionary>(rg, "d");
        }
        te->add_params()->set_svalue(std::move(mergeDesc));
    }
    else if (te->has_engine() && (b.isDistributedEngine() || b.isAnyRemoteEngine() || b.isBufferEngine() || b.isAliasEngine()))
    {
        SQLTable * bt = dynamic_cast<SQLTable *>(&b);
        const SQLTable * tt = nullptr;
        const bool has_tables = collectionHas<SQLTable>(hasTableOrView<SQLTable>(b));
        const bool has_views = collectionHas<SQLView>(hasTableOrView<SQLView>(b));
        const bool has_dictionaries = collectionHas<SQLDictionary>(hasTableOrView<SQLDictionary>(b));
        /// `Alias` takes only tables, as its columns always come from the target
        const bool not_alias = !b.isAliasEngine();
        const uint32_t dist_table = 15 * static_cast<uint32_t>(has_tables);
        const uint32_t dist_view = 5 * static_cast<uint32_t>(has_views && not_alias);
        const uint32_t dist_dictionary = 5 * static_cast<uint32_t>(has_dictionaries && not_alias);
        const uint32_t dist_system_table = 3 * static_cast<uint32_t>(!b.isDeterministic() && !systemTables.empty() && not_alias);
        /// Only `Buffer` accepts an empty target, then it keeps the data itself
        const uint32_t dist_empty = 3 * static_cast<uint32_t>(b.isBufferEngine());

        if (b.isDistributedEngine())
        {
            /// `Distributed` reads from a configured cluster.
            te->add_params()->set_svalue(rg.pickRandomly(fc.clusters));
        }
        else if (b.isAnyRemoteEngine())
        {
            /// `Remote` / `RemoteSecure` build a cluster on the fly from an addresses expression,
            /// exactly like the `remote` / `remoteSecure` table functions.
            te->add_params()->set_svalue(getNextTestingAddress(rg, b.isRemoteSecureEngine()));
        }
        rg.pickWeighted(
            {{dist_table,
              [&]
              {
                  tt = &rg.pickRandomly(filterCollection<SQLTable>(hasTableOrView<SQLTable>(b))).get();

                  tt->setName(te);
                  /// For the sharding key
                  b.subengine = tt->engine;
              }},
             {dist_view,
              [&]
              {
                  const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(hasTableOrView<SQLView>(b)));

                  v.setName(te);
                  b.subengine = v.engine;
              }},
             {dist_dictionary,
              [&]
              {
                  const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(hasTableOrView<SQLDictionary>(b)));

                  d.setName(te);
                  b.subengine = d.engine;
              }},
             {dist_system_table,
              [&]
              {
                  const auto & ntable = rg.pickRandomly(systemTables);

                  te->add_params()->mutable_database()->set_value(ntable.schema_name);
                  te->add_params()->mutable_table()->set_value(ntable.table_name);
                  /// Something as a placeholder
                  b.setSyntheticSubengine(MergeTree);
              }},
             {dist_empty,
              [&]
              {
                  /// Empty database/table — no underlying entity
                  te->add_params()->mutable_database()->set_value("");
                  te->add_params()->mutable_table()->set_value("");
                  b.setSyntheticSubengine(MergeTree);
              }}});

        if (bt && tt)
        {
            /// Dup table definition
            dupTableDef(*bt, *tt);
            dup_target = true;
        }
        if (b.isDistributedEngine() && rg.nextBool())
        {
            /// Optional sharding key
            setRandomShardKey(rg, bt ? std::make_optional<SQLTable>(*bt) : std::nullopt, te->add_params()->mutable_expr());
            /// Optional policy name
            if (!fc.storage_policies.empty() && rg.nextBool())
            {
                te->add_params()->set_svalue(rg.pickRandomly(fc.storage_policies));
            }
        }
        else if (b.isAnyRemoteEngine() && rg.nextBool())
        {
            /// Optional positional `user[, password[, sharding_key]]`, matching the `remote` function.
            const bool with_password = rg.nextBool();

            te->add_params()->set_svalue("default");
            if (with_password)
            {
                te->add_params()->set_svalue("");
            }
            /// The sharding key is only reachable positionally once user (and here password) precede it.
            if (with_password && rg.nextBool())
            {
                setRandomShardKey(rg, bt ? std::make_optional<SQLTable>(*bt) : std::nullopt, te->add_params()->mutable_expr());
            }
        }
        else if (b.isBufferEngine())
        {
            /// num_layers
            te->add_params()->set_num(rg.nextLargeNumber() % 101);
            /// min_time, max_time, min_rows, max_rows, min_bytes, max_bytes
            for (int i = 0; i < 6; i++)
            {
                te->add_params()->set_num(rg.nextLargeNumber() % 1001);
            }
            if (rg.nextSmallNumber() < 7)
            {
                /// flush_time
                te->add_params()->set_num(rg.nextLargeNumber() % 61);
            }
            if (rg.nextSmallNumber() < 7)
            {
                /// flush_rows
                te->add_params()->set_num(rg.nextLargeNumber() % 1001);
            }
            if (rg.nextSmallNumber() < 7)
            {
                /// flush_bytes
                te->add_params()->set_num(rg.nextLargeNumber() % 1001);
            }
        }
    }
    else if (te->has_engine() && b.isDictionaryEngine())
    {
        const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(hasTableOrView<SQLDictionary>(b)));

        d.setName(te->add_params()->mutable_est(), false);
    }
    else if (te->has_engine() && b.isGenerateRandomEngine())
    {
        te->add_params()->set_num(static_cast<uint32_t>(rg.nextInFullRange()));
        if (rg.nextBool())
        {
            std::uniform_int_distribution<uint32_t> string_length_dist(0, fc.max_string_length);
            std::uniform_int_distribution<uint64_t> nested_rows_dist(fc.min_nested_rows, fc.max_nested_rows);

            te->add_params()->set_num(string_length_dist(rg.generator));
            te->add_params()->set_num(static_cast<uint32_t>(nested_rows_dist(rg.generator)));
        }
    }
    else if (te->has_engine() && b.isKeeperMapEngine())
    {
        te->add_params()->set_svalue(b.getTablePath(rg, false));
        if (rg.nextBool())
        {
            std::uniform_int_distribution<uint64_t> keys_limit_dist(0, 8192);

            te->add_params()->set_num(static_cast<uint32_t>(keys_limit_dist(rg.generator)));
        }
    }
    else if (te->has_engine() && (b.isAnyLakeEngine() || b.isAnyS3Engine() || b.isAnyAzureEngine()))
    {
        if (b.integration != IntegrationCall::None)
        {
            if (SQLTable * t = dynamic_cast<SQLTable *>(&b))
            {
                connections.createExternalDatabaseTable(rg, *t, entries, te);
            }
        }
        else
        {
            chassert(b.isOnLocal());
            te->add_params()->set_rvalue("local");
        }
        if (b.getLakeCatalog() == LakeCatalog::None)
        {
            const bool prev_allow_not_deterministic = this->allow_not_deterministic;

            this->allow_not_deterministic = false;
            setObjectStoreParams<SQLBase, TableEngine>(rg, b, te);
            this->allow_not_deterministic = prev_allow_not_deterministic;
        }
    }
    else if (te->has_engine() && b.isArrowFlightEngine())
    {
        /// Set arrow flight params
        b.host_params = rg.pickRandomly(fc.arrow_flight_servers);
        te->add_params()->set_svalue(b.host_params.value());
        te->add_params()->set_svalue(b.getTablePath(rg, false));
    }

    if (te->has_engine() && (b.isJoinEngine() || b.isSetEngine()) && allow_shared_tbl && rg.nextSmallNumber() < 5)
    {
        b.engine.option = TShared;
        te->set_toption(b.engine.option.value());
    }
    if (te->has_engine() && (b.isRocksEngine() || b.isRedisEngine() || b.isKeeperMapEngine() || b.isMaterializedPostgreSQLEngine())
        && add_pkey && !entries.empty())
    {
        if (b.isRocksEngine() && rg.nextBool())
        {
            /// RocksDB allows more than one pkey column
            generateTableKey(rg, rel, b, false, te->mutable_primary_key());
        }
        else
        {
            colRefOrExpression(rg, rel, b, rg.pickRandomly(entries), te->mutable_primary_key()->add_exprs()->mutable_expr());
        }
    }
    if (te->has_engine() && b.has_order_by)
    {
        /// Optional ORDER BY
        generateTableKey(rg, rel, b, true, te->mutable_order());
    }
    if (te->has_engine() && b.has_partition_by)
    {
        /// Optional PARTITION BY
        generateTableKey(rg, rel, b, false, te->mutable_partition_by());
        if (b.isAnyIcebergEngine() && te->partition_by().exprs_size() > 0)
        {
            /// Keep it to find the values of existing partitions for DROP PARTITION
            String key = "(";

            for (int i = 0; i < te->partition_by().exprs_size(); i++)
            {
                key += i == 0 ? "" : ", ";
                SQLExprToString(key, te->partition_by().exprs(i).expr());
            }
            b.iceberg_partition_key = key + ")";
        }
    }
    if (te->has_engine())
    {
        const auto & engineSettings = (b.isDeterministic() ? oracleTableSettings : allTableSettings).at(b.engine.value);

        if (!engineSettings.empty() && (!b.isJoinEngine() || !b.isShared())
            && ((!b.isJoinEngine() && !b.isSetEngine()) || !b.isDeterministic()) && rg.nextBool())
        {
            /// Add table engine settings
            generateSettingValues(rg, engineSettings, te->mutable_setting_values());
        }
        if (rg.nextSmallNumber() < 4)
        {
            /// Add server settings
            generateSettingValues(rg, formatSettings, te->mutable_setting_values());
        }
        if (b.isMergeTreeFamily() && !fc.hot_table_settings.empty() && rg.nextBool())
        {
            generateHotTableSettingsValues(rg, true, te->mutable_setting_values());
        }
        if (b.isAnyS3Engine() && rg.nextBool())
        {
            appendSetting(te->mutable_setting_values(), "input_format_with_names_use_header", "0");
        }
        if (b.isS3QueueEngine() || b.isAzureQueueEngine())
        {
            /// The mode setting is mandatory
            SettingValues * svs = te->mutable_setting_values();
            /// `exclusive` tracks processed files in this server's memory instead of Keeper
            static const DB::Strings queue_modes = {"'ordered'", "'unordered'", "'exclusive'"};

            appendSetting(svs, "mode", rg.pickRandomly(queue_modes));
            if (rg.nextSmallNumber() < 3)
            {
                /// cleanup_interval_min_ms must be <= cleanup_interval_max_ms
                const uint32_t min_ms = static_cast<uint32_t>(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16384));
                const uint32_t max_ms = min_ms + static_cast<uint32_t>(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16384));

                appendSetting(svs, "cleanup_interval_min_ms", std::to_string(min_ms));
                appendSetting(svs, "cleanup_interval_max_ms", std::to_string(max_ms));
            }
            if (rg.nextSmallNumber() < 5)
            {
                /// `move` and `tag` need their companion settings, so set them together after the random ones to win
                const auto add_setting = [&](const String & name, const String & value) { appendSetting(svs, name, value); };
                const String moved = fmt::format("moved{}/", rg.randomInt<uint32_t>(0, 3));

                if (rg.nextBool())
                {
                    add_setting("after_processing", "'move'");
                    if (b.isS3QueueEngine() && fc.minio_server.has_value() && rg.nextBool())
                    {
                        /// Another destination: the same bucket, given as a URI with its credentials
                        const ServerCredentials & sc = fc.minio_server.value();
                        add_setting(
                            "after_processing_move_uri", fmt::format("'http://{}:{}/{}/{}'", sc.server_hostname, sc.port, sc.database, moved));
                        add_setting("after_processing_move_access_key_id", "'" + escapeSQLString(sc.user) + "'");
                        add_setting("after_processing_move_secret_access_key", "'" + escapeSQLString(sc.secret) + "'");
                    }
                    else if (b.isAzureQueueEngine() && fc.azurite_server.has_value() && rg.nextBool())
                    {
                        /// The connection string of Azurite is in `database` of its credentials
                        const ServerCredentials & sc = fc.azurite_server.value();
                        add_setting("after_processing_move_connection_string", "'" + escapeSQLString(sc.database) + "'");
                        add_setting("after_processing_move_container", "'" + escapeSQLString(sc.container) + "'");
                    }
                    else
                    {
                        add_setting("after_processing_move_prefix", "'" + moved + "'");
                    }
                }
                else
                {
                    add_setting("after_processing", "'tag'");
                    add_setting("after_processing_tag_key", rg.nextBool() ? "'processed'" : "'fuzz'");
                    add_setting("after_processing_tag_value", fmt::format("'{}'", rg.randomInt<uint32_t>(0, 9)));
                }
            }
        }
        if (b.isDistributedEngine() && rg.nextSmallNumber() < 3)
        {
            /// bytes_to_throw_insert must be > bytes_to_delay_insert when both
            /// are nonzero, so generate them as a coordinated pair.
            SettingValues * svs = te->mutable_setting_values();
            const uint64_t delay_bytes = rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024));

            appendSetting(svs, "bytes_to_delay_insert", std::to_string(delay_bytes));
            if (delay_bytes > 0 && rg.nextBool())
            {
                const uint64_t throw_bytes
                    = delay_bytes + 1 + rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024));

                appendSetting(svs, "bytes_to_throw_insert", std::to_string(throw_bytes));
            }
        }
        const bool smt_disk = (b.isShared() && fc.set_smt_disk);
        SettingValues * svs = te->has_setting_values() ? te->mutable_setting_values() : nullptr;

        /// Use Keeper disk when needed
        if ((b.isMergeTreeFamily() || b.isLogFamily() || smt_disk) && (smt_disk || rg.nextSmallNumber() < 3)
            && (!fc.storage_policies.empty() || !fc.keeper_disks.empty())
            && (!svs || (!hasSetting(*svs, "storage_policy") && !hasSetting(*svs, "disk"))))
        {
            const String pick = (fc.keeper_disks.empty() || rg.nextSmallNumber() < 3) ? "storage_policy" : "disk";

            appendSetting(
                te->mutable_setting_values(),
                pick,
                "'" + rg.pickRandomly(pick == "storage_policy" ? fc.storage_policies : fc.keeper_disks) + "'");
        }
    }
    if (te->has_engine() && b.isTimeSeriesEngine())
    {
        /// Each target with its old name and mostly the engine family it needs
        static const std::vector<std::tuple<TimeSeriesTarget, TimeSeriesTarget, TableEngineValues>> targets
            = {{TimeSeriesTarget::TS_SAMPLES, TimeSeriesTarget::TS_DATA, AggregatingMergeTree},
               {TimeSeriesTarget::TS_RECENT_SAMPLES, TimeSeriesTarget::TS_RECENT_SAMPLES, AggregatingMergeTree},
               {TimeSeriesTarget::TS_TAGS, TimeSeriesTarget::TS_TAGS, ReplacingMergeTree},
               {TimeSeriesTarget::TS_TIME_RANGES, TimeSeriesTarget::TS_TIME_RANGES, AggregatingMergeTree},
               {TimeSeriesTarget::TS_METRIC_FAMILIES, TimeSeriesTarget::TS_METRICS, ReplacingMergeTree}};
        static const std::vector<TableEngineValues> other_engines
            = {MergeTree,
               ReplacingMergeTree,
               CoalescingMergeTree,
               SummingMergeTree,
               AggregatingMergeTree,
               CollapsingMergeTree,
               VersionedCollapsingMergeTree,
               Memory,
               Log,
               TinyLog,
               StripeLog,
               Null};
        /// All inner tables must have the same replication type, so mostly use one for all
        const std::optional<TableEngineOption> toption = next_engine_option();
        const auto attached_table_lambda = [](const SQLTable & t) { return t.isAttached(); };
        /// Sometimes existing tables instead of inner ones, which only tables of version 9 or earlier accept
        const bool use_external = collectionHas<SQLTable>(attached_table_lambda) && rg.nextSmallNumber() < 3;

        if (use_external)
        {
            appendSetting(te->mutable_setting_values(), "version", std::to_string(rg.randomInt<uint32_t>(0, 9)));
        }
        for (const auto & [target, old_target, engine] : targets)
        {
            const bool external = use_external && rg.nextBool();
            const bool add_uuid = rg.nextSmallNumber() < 3;
            const bool add_engine = rg.nextSmallNumber() < 4;
            const bool add_columns = rg.nextSmallNumber() < 3;

            if (!external && !add_uuid && !add_engine && !add_columns)
            {
                continue;
            }
            TimeSeriesInnerTable * tit = te->add_ts_inner_tables();

            tit->set_target(rg.nextSmallNumber() < 3 ? old_target : target);
            if (external)
            {
                rg.pickRandomly(filterCollection<SQLTable>(attached_table_lambda)).get().setName(tit->mutable_target_table(), true);
            }
            if (add_uuid)
            {
                tit->set_inner_uuid(rg.nextUUID());
            }
            if (add_columns)
            {
                addTimeSeriesInnerColumns(rg, target, tit->mutable_columns());
            }
            if (add_engine)
            {
                /// The INNER keyword before ENGINE is optional
                tit->set_skip_inner(rg.nextSmallNumber() < 3);
                tit->set_engine(rg.nextSmallNumber() < 9 ? engine : rg.pickRandomly(other_engines));
                if (toption.has_value() && rg.nextSmallNumber() < 9)
                {
                    tit->set_toption(toption.value());
                }
            }
        }
    }
    setClusterInfo(rg, b);
    return dup_target;
}

std::unique_ptr<SQLType> StatementGenerator::randomIntOrDateType(RandomGenerator & rg, const uint64_t allowed_types, BottomTypeName * tp)
{
    std::unique_ptr<SQLType> res;

    if (((allowed_types & (allow_dates | allow_datetimes)) == 0) || rg.nextBool())
    {
        Integers nint = {};

        std::tie(res, nint) = randomIntType(rg, allowed_types);
        tp->set_integers(nint);
    }
    else if (((allowed_types & allow_datetimes) == 0) || rg.nextBool())
    {
        Dates dd = {};

        std::tie(res, dd) = randomDateType(rg, allowed_types);
        tp->set_dates(dd);
    }
    else
    {
        res = randomDateTimeType(rg, allowed_types, tp->mutable_datetimes());
    }
    return res;
}

void StatementGenerator::addTableColumnInternal(
    RandomGenerator & rg, SQLTable & t, const bool modify, const bool is_pk, const ColumnSpecial special, SQLColumn & col, ColumnDef * cd)
{
    std::unique_ptr<SQLType> tp;

    chassert(!col.getColumnName().empty());
    cd->mutable_col()->mutable_col()->set_column(col.getColumnName());
    if (special == ColumnSpecial::SIGN || special == ColumnSpecial::IS_DELETED)
    {
        tp = std::make_unique<IntType>(8, special == ColumnSpecial::IS_DELETED);
        cd->mutable_type()->mutable_type()->mutable_non_nullable()->set_integers(
            special == ColumnSpecial::IS_DELETED ? Integers::UInt8 : Integers::Int8);
    }
    else if (special == ColumnSpecial::VERSION)
    {
        tp = randomIntOrDateType(rg, this->next_type_mask, cd->mutable_type()->mutable_type()->mutable_non_nullable());
    }
    else if (special == ColumnSpecial::TTL_COL)
    {
        /// Use now() functions for TTL
        DefaultModifier * def_value = cd->mutable_defaultv();
        SQLFuncCall * fcall = def_value->mutable_expr()->mutable_comp_expr()->mutable_func_call();
        static const std::vector<std::string> ttlfuncs = {"now", "nowInBlock", "now64", "nowInBlock64"};
        const std::string & tfunc = rg.pickRandomly(ttlfuncs);

        tp = randomDateTimeType(
            rg, std::numeric_limits<uint64_t>::max(), cd->mutable_type()->mutable_type()->mutable_non_nullable()->mutable_datetimes());
        def_value->set_dvalue(DModifier::DEF_MATERIALIZED);
        col.dmod = std::optional<DModifier>(DModifier::DEF_MATERIALIZED);
        fcall->mutable_func()->set_catalog_func(tfunc);
        if ((tfunc == "now64" || tfunc == "nowInBlock64") && rg.nextBool())
        {
            /// Add precision modifier, `now` and `nowInBlock` take only a timezone
            fcall->add_args()->mutable_expr()->mutable_lit_val()->mutable_int_lit()->set_int_lit(3);
        }
    }
    else if (special == ColumnSpecial::ID_COL)
    {
        /// Use generateSerialID
        Integers nint = {};
        DefaultModifier * def_value = cd->mutable_defaultv();
        SQLFuncCall * fcall = def_value->mutable_expr()->mutable_comp_expr()->mutable_func_call();

        std::tie(tp, nint) = randomIntType(rg, this->next_type_mask);
        cd->mutable_type()->mutable_type()->mutable_non_nullable()->set_integers(nint);
        def_value->set_dvalue(DModifier::DEF_MATERIALIZED);
        col.dmod = std::optional<DModifier>(DModifier::DEF_MATERIALIZED);
        fcall->mutable_func()->set_catalog_func("generateSerialID");
        /// Add precision modifier
        fcall->add_args()->mutable_expr()->mutable_lit_val()->set_string_lit("id" + std::to_string(id_counter));
        ++id_counter;
    }
    else
    {
        tp = randomNextType(rg, this->next_type_mask, t.col_counter, cd->mutable_type()->mutable_type());
    }
    col.tp = std::move(tp);
    col.special = special;
    if (special != ColumnSpecial::TTL_COL && special != ColumnSpecial::ID_COL)
    {
        if (!modify && special == ColumnSpecial::NONE && col.tp->isNullable() && rg.nextSmallNumber() < 3)
        {
            cd->set_nullable(rg.nextBool());
            col.nullable = std::optional<bool>(cd->nullable());
        }
        if (rg.nextMediumNumber() < 16)
        {
            generateNextStatistics(rg, cd->mutable_stats());
        }
        if (rg.nextMediumNumber() < 16)
        {
            DefaultModifier * def_value = cd->mutable_defaultv();
            std::uniform_int_distribution<uint32_t> dmod_range(1, static_cast<uint32_t>(DModifier_MAX));
            DModifier dmod = static_cast<DModifier>(dmod_range(rg.generator));

            if (is_pk && dmod == DModifier::DEF_EPHEMERAL)
            {
                dmod = DModifier::DEF_DEFAULT;
            }
            col.dmod = std::optional<DModifier>(dmod);
            generateDefaultModifier(rg, dmod, def_value, [&](Expr * expr) { generateDefaultExpression(rg, t, true, expr); });
        }
        if ((t.isMergeTreeFamily() || rg.nextLargeNumber() < 4))
        {
            const auto & csettings = allColumnSettings.at(t.engine.value);

            if ((!col.dmod.has_value() || col.dmod.value() != DModifier::DEF_ALIAS) && rg.nextMediumNumber() < 16)
            {
                cd->set_codecs(generateNextCodecStringForType(rg, col.tp.get(), !t.isDeterministic()));
            }
            if ((!col.dmod.has_value() || col.dmod.value() != DModifier::DEF_EPHEMERAL) && !csettings.empty() && rg.nextMediumNumber() < 16)
            {
                generateSettingValues(rg, csettings, cd->mutable_setting_values());
            }
            if ((!col.dmod.has_value() || col.dmod.value() != DModifier::DEF_EPHEMERAL) && !t.isDeterministic()
                && rg.nextMediumNumber() < 26)
            {
                flatTableColumnPath(flat_tuple | flat_nested, t.cols, [](const SQLColumn &) { return true; });
                generateTTLExpression(rg, std::make_optional<SQLTable>(t), cd->mutable_ttl_expr());
                this->entries.clear();
            }
        }
    }
    cd->set_is_pkey(is_pk);
    if (rg.nextSmallNumber() < 3)
    {
        cd->set_comment(nextComment(rg));
    }
}

String StatementGenerator::addTableColumn(
    RandomGenerator & rg,
    SQLTable & t,
    const uint32_t cname,
    const bool staged,
    const bool modify,
    const bool is_pk,
    const ColumnSpecial special,
    ColumnDef * cd)
{
    SQLColumn col;
    col.cname = rg.nextIdentifier("c", cname, fc.allow_nasty_identifiers);
    auto & to_add = staged ? t.staged_cols : t.cols;
    const uint64_t type_mask_backup = this->next_type_mask;

    if ((t.isMySQLEngine() && (t.isDeterministic() || rg.nextSmallNumber() < 8)) || t.hasMySQLPeer())
    {
        this->next_type_mask &= ~(
            allow_int128 | allow_dynamic | allow_JSON | allow_array | allow_map | allow_tuple | allow_variant | allow_nested | allow_geo
            | set_no_decimal_limit | allow_qbit | allow_aggregate | allow_simple_aggregate);
    }
    if ((t.isPostgreSQLEngine() && (t.isDeterministic() || rg.nextSmallNumber() < 8)) || t.hasPostgreSQLPeer())
    {
        this->next_type_mask &= ~(
            allow_int128 | allow_unsigned_int | allow_dynamic | allow_JSON | allow_map | allow_tuple | allow_variant | allow_nested
            | allow_geo | allow_qbit | allow_aggregate | allow_simple_aggregate);
        if (t.hasPostgreSQLPeer())
        {
            /// Datetime must have 6 digits precision
            this->next_type_mask &= ~set_any_datetime_precision;
        }
    }
    if ((t.isSQLiteEngine() && (t.isDeterministic() || rg.nextSmallNumber() < 8)) || t.hasSQLitePeer())
    {
        this->next_type_mask &= ~(
            allow_int128 | allow_unsigned_int | allow_dynamic | allow_JSON | allow_array | allow_map | allow_tuple | allow_variant
            | allow_nested | allow_geo | allow_qbit | allow_aggregate | allow_simple_aggregate);
        if (t.hasSQLitePeer())
        {
            /// For bool it maps to int type, then it outputs 0 as default instead of false
            /// For decimal it prints as text
            this->next_type_mask &= ~(allow_bool | allow_decimals);
        }
    }
    if ((t.isMongoDBEngine() && (t.isDeterministic() || rg.nextSmallNumber() < 8)))
    {
        this->next_type_mask &= ~(
            allow_dynamic | allow_map | allow_tuple | allow_variant | allow_nested | allow_qbit | allow_aggregate | allow_simple_aggregate);
    }
    if (t.hasDatabasePeer())
    {
        /// ClickHouse's UUID sorting order is different from other databases
        this->next_type_mask &= ~allow_uuid;
    }
    addTableColumnInternal(rg, t, modify, is_pk, special, col, cd);

    const String result_col_name = col.getColumnName();
    to_add[result_col_name] = std::move(col);
    this->next_type_mask = type_mask_backup;
    return result_col_name;
}

void StatementGenerator::addTableIndex(RandomGenerator & rg, SQLTable & t, const IndexUsage usage, IndexDef * idef)
{
    Expr * expr = idef->mutable_expr();
    const bool projection = usage == IndexUsage::ProjectionIndex;
    IndexType itpe = IndexType::IDX_set;

    if (usage == IndexUsage::HypotheticalIndex)
    {
        /// `InterpreterHypotheticalObjectQuery` rejects text and vector similarity indexes with `NOT_IMPLEMENTED`
        static const std::vector<IndexType> hypothetical_index_types
            = {IndexType::IDX_set,
               IndexType::IDX_minmax,
               IndexType::IDX_bloom_filter,
               IndexType::IDX_ngrambf_v1,
               IndexType::IDX_tokenbf_v1,
               IndexType::IDX_sparse_grams};

        itpe = rg.pickRandomly(hypothetical_index_types);
    }
    else
    {
        std::uniform_int_distribution<uint32_t> idx_range(
            static_cast<uint32_t>(projection ? IndexType::IDX_basic : IndexType::IDX_set),
            static_cast<uint32_t>(projection ? IndexType::IDX_commit_order : IndexType::IDX_text));

        itpe = (!projection && rg.nextMediumNumber() < 21) ? IndexType::IDX_text : static_cast<IndexType>(idx_range(rg.generator));
    }

    chassert(!t.cols.empty());

    /// Some index types only accept a narrow set of column types: text/ngrambf_v1/tokenbf_v1/sparse_grams
    /// require String-compatible columns (`bloomFilterIndexTextValidator`), vector_similarity requires
    /// Array columns. An index expression over any other type is a deterministic `BAD_ARGUMENTS` at CREATE
    /// time, wasting the fuzzer iteration. For these types we reference a compatible column directly: an
    /// arbitrary expression (or wrapping the column in a hash/date/modulo function via `colRefOrExpression`)
    /// would change the result type and be rejected just the same. If the table has no compatible column at
    /// all, reroll to an index type that accepts any column type instead of emitting a guaranteed error.
    const bool is_text = itpe == IDX_text;
    bool need_string = is_text || itpe == IDX_ngrambf_v1 || itpe == IDX_tokenbf_v1 || itpe == IDX_sparse_grams;
    bool need_array = itpe == IDX_vector_similarity;

    if (need_string || need_array)
    {
        flatTableColumnPath(
            flat_tuple | flat_nested | flat_json | skip_nested_node,
            t.cols,
            [&](const SQLColumn & c)
            {
                const SQLType * tp = c.tp.get();

                if (need_array)
                {
                    /// vector_similarity only accepts Array(Float32|Float64|BFloat16); an array of any
                    /// other element type is an `ILLEGAL_COLUMN` at CREATE time. FloatType covers all
                    /// three (size 16/32/64), so require the element to be a plain (non-Nullable) float.
                    const ArrayType * at = dynamic_cast<const ArrayType *>(tp);

                    return at != nullptr && at->subtype->getTypeClass() == SQLTypeClass::FLOAT;
                }
                if (is_text)
                {
                    /// `textIndexValidator` recursively unwraps Array/Nullable/LowCardinality (any nesting,
                    /// via `getNestedDataType`) and then requires String/FixedString at the bottom.
                    while (true)
                    {
                        const SQLTypeClass tc = tp->getTypeClass();

                        if (tc == SQLTypeClass::ARRAY)
                        {
                            tp = static_cast<const ArrayType *>(tp)->subtype.get();
                        }
                        else if (tc == SQLTypeClass::NULLABLE)
                        {
                            tp = static_cast<const Nullable *>(tp)->subtype.get();
                        }
                        else if (tc == SQLTypeClass::LOWCARDINALITY)
                        {
                            tp = static_cast<const LowCardinality *>(tp)->subtype.get();
                        }
                        else
                        {
                            break;
                        }
                    }
                    return tp->getTypeClass() == SQLTypeClass::STRING;
                }
                /// ngrambf_v1/tokenbf_v1/sparse_grams share `bloomFilterIndexTextValidator`, which unwraps a
                /// single LowCardinality OR Array level but NOT Nullable, so a Nullable (or
                /// LowCardinality(Nullable)) string column is a deterministic BAD_ARGUMENTS.
                if (tp->getTypeClass() == SQLTypeClass::LOWCARDINALITY)
                {
                    tp = static_cast<const LowCardinality *>(tp)->subtype.get();
                }
                else if (tp->getTypeClass() == SQLTypeClass::ARRAY)
                {
                    tp = static_cast<const ArrayType *>(tp)->subtype.get();
                }
                return tp->getTypeClass() == SQLTypeClass::STRING;
            });
        if (this->entries.empty())
        {
            /// No type-compatible column: reroll to an index type that accepts any column type
            static const std::vector<IndexType> unconstrained_index_types
                = {IndexType::IDX_set, IndexType::IDX_minmax, IndexType::IDX_bloom_filter};

            itpe = rg.pickRandomly(unconstrained_index_types);
            need_string = need_array = false;
        }
        else
        {
            /// Reference a compatible column directly so the index expression keeps its (String/Array) type
            columnPathRef(rg.pickRandomly(this->entries), expr);
            this->entries.clear();
        }
    }
    idef->set_type(itpe);
    if (!need_string && !need_array)
    {
        if (rg.nextBool())
        {
            flatTableColumnPath(flat_tuple | flat_nested | flat_json | skip_nested_node, t.cols, [](const SQLColumn &) { return true; });
            colRefOrExpression(rg, createTableRelation(rg, rg.nextSmallNumber() < 8, "", t), t, rg.pickRandomly(this->entries), expr);
            this->entries.clear();
        }
        else
        {
            std::optional<SQLRelation> trel = std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t));

            generateTableExpression(rg, trel, rg.nextMediumNumber() < 6, rg.nextMediumNumber() < 16, expr);
        }
    }
    switch (itpe)
    {
        case IndexType::IDX_set: {
            uint32_t param = 0;

            if (rg.nextSmallNumber() > 6)
            {
                param = rg.randomInt<uint32_t>(1, 8192);
            }
            idef->add_params()->set_ival(param);
        }
        break;
        case IndexType::IDX_bloom_filter:
            if (rg.nextBool())
            {
                idef->add_params()->set_dval(static_cast<double>(rg.randomInt<uint32_t>(1, 8192)) / static_cast<double>(8192));
            }
            break;
        case IndexType::IDX_ngrambf_v1:
        case IndexType::IDX_tokenbf_v1:
            if (itpe == IndexType::IDX_ngrambf_v1)
            {
                idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 8));
            }
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 1000));
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 5));
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 1000));
            break;
        case IndexType::IDX_sparse_grams: {
            /// sparse_grams(min_ngram_length, max_ngram_length[, min_cutoff_length], size_in_bytes, num_hash_functions, seed)
            /// The tokenizer requires 3 <= min_ngram_length <= [min_cutoff_length <=] max_ngram_length <= 100
            const uint32_t min_ngram = rg.randomInt<uint32_t>(3, 8);
            const uint32_t max_ngram = min_ngram + rg.randomInt<uint32_t>(0, 8);

            idef->add_params()->set_ival(min_ngram);
            idef->add_params()->set_ival(max_ngram);
            if (rg.nextBool())
            {
                /// Optional min_cutoff_length
                idef->add_params()->set_ival(rg.randomInt<uint32_t>(min_ngram, max_ngram));
            }
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 1000));
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 5));
            idef->add_params()->set_ival(rg.randomInt<uint32_t>(1, 1000));
        }
        break;
        case IndexType::IDX_text: {
            String buf;
            bool has_paren = rg.nextSmallNumber() < 8;
            static const DB::Strings tokenizerVals
                = {"splitByNonAlpha", "splitByString", "ngrams", "array", "keyword", "sparseGrams", "asciiCJK", "unicodeWord"};
            const auto & nt = rg.pickRandomly(fc.tokenizers.empty() ? tokenizerVals : fc.tokenizers);

            buf += fmt::format("tokenizer = {}", nt);
            buf += has_paren ? "(" : "";
            if (has_paren && (nt == "ngrams" || nt == "ngrambf_v1") && rg.nextBool())
            {
                buf += std::to_string(rg.randomInt<uint32_t>(1, 8));
            }
            else if (has_paren && nt == "splitByString" && rg.nextBool())
            {
                String buf2;
                DB::Strings separators
                    = {"'叫'", "'😉'", "'a'", "'b'", "'c'", "','", "'\\\\'", "'\"'", "'\\''", "'\\t'", "'\\n'", "' '", "'1'", "'2'", "'.'"};
                std::uniform_int_distribution<size_t> next_dist(UINT32_C(1), separators.size());

                std::shuffle(separators.begin(), separators.end(), rg.generator);
                const size_t nlen = next_dist(rg.generator);
                buf2 += "[";
                for (size_t i = 0; i < nlen; i++)
                {
                    if (i != 0)
                    {
                        buf2 += ", ";
                    }
                    buf2 += separators[i];
                }
                buf2 += "]";
                buf += buf2;
            }
            else if (has_paren && (nt == "sparseGrams" || nt == "sparse_grams"))
            {
                /// sparseGrams[(min_length[, max_length[, min_cutoff_length]])]
                /// The tokenizer requires 3 <= min_length <= [min_cutoff_length <=] max_length <= 100
                const uint32_t nextra = rg.randomInt<uint32_t>(0, 3);
                const uint32_t min_length = rg.randomInt<uint32_t>(3, 8);
                const uint32_t max_length = min_length + rg.randomInt<uint32_t>(0, 8);
                const uint32_t next_args[3] = {min_length, max_length, rg.randomInt<uint32_t>(min_length, max_length)};

                for (uint32_t i = 0; i < nextra; i++)
                {
                    if (i != 0)
                    {
                        buf += ", ";
                    }
                    buf += std::to_string(next_args[i]);
                }
            }
            buf += has_paren ? ")" : "";
            idef->add_params()->set_unescaped_sval(std::move(buf));

            if (rg.nextSmallNumber() < 4)
            {
                IndexKeyVal * ikv = idef->add_params()->mutable_kval();
                std::optional<SQLRelation> trel = std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t));

                ikv->set_key("preprocessor");
                generateTableExpression(rg, trel, rg.nextMediumNumber() < 6, rg.nextMediumNumber() < 11, ikv->mutable_value());
            }
            if (rg.nextSmallNumber() < 4)
            {
                IndexKeyVal * ikv = idef->add_params()->mutable_kval();
                std::optional<SQLRelation> trel = std::make_optional<SQLRelation>(createTableRelation(rg, true, "", t));

                ikv->set_key("postprocessor");
                generateTableExpression(rg, trel, rg.nextMediumNumber() < 6, rg.nextMediumNumber() < 11, ikv->mutable_value());
            }
            if (rg.nextBool())
            {
                idef->add_params()->set_unescaped_sval("support_phrase_search = " + std::to_string(rg.nextBool() ? 1 : 0));
            }
            if (rg.nextBool())
            {
                idef->add_params()->set_unescaped_sval("dictionary_block_size = " + std::to_string(rg.randomInt<uint32_t>(1, 512)));
            }
            if (rg.nextSmallNumber() < 4)
            {
                /// Free positions between the elements of an `Array` row, 1 to 127; sometimes out of range
                idef->add_params()->set_unescaped_sval(
                    "position_increment_gap = "
                    + std::to_string(rg.nextMediumNumber() < 91 ? rg.randomInt<uint32_t>(1, 127) : rg.randomInt<uint32_t>(0, 1000)));
            }
            if (rg.nextBool())
            {
                idef->add_params()->set_unescaped_sval(
                    "dictionary_block_frontcoding_compression = " + std::to_string(rg.nextBool() ? 1 : 0));
            }
            if (rg.nextBool())
            {
                std::uniform_int_distribution<uint32_t> next_dist(1, 100000);

                idef->add_params()->set_unescaped_sval("posting_list_block_size = " + std::to_string(next_dist(rg.generator)));
            }
            /// BM25 scoring needs an explicit codec other than `none`
            const bool scoring = rg.nextMediumNumber() < 26;
            if (scoring || rg.nextBool())
            {
                static const DB::Strings post_codecs = {"bitpacking", "pfor", "none"};
                const size_t ncodec = rg.randomInt<size_t>(0, scoring ? 1 : 2);

                idef->add_params()->set_unescaped_sval("posting_list_codec = '" + post_codecs[ncodec] + "'");
            }
            if (scoring)
            {
                idef->add_params()->set_unescaped_sval("scoring = 'bm25'");
            }
        }
        break;
        case IndexType::IDX_vector_similarity: {
            static const std::vector<uint32_t> dimensionVals = {1, 1, 1, 2, 2, 2, 4, 8, 32, 64, 128};

            idef->add_params()->set_sval("hnsw");
            idef->add_params()->set_sval(rg.nextBool() ? "cosineDistance" : "L2Distance");
            idef->add_params()->set_ival(rg.pickRandomly(dimensionVals));
            if (rg.nextBool())
            {
                static const DB::Strings QuantitizationVals = {"f64", "f32", "f16", "bf16", "i8", "b1"};

                idef->add_params()->set_sval(rg.pickRandomly(QuantitizationVals));
                idef->add_params()->set_ival(rg.randomInt<uint32_t>(0, 4194304));
                idef->add_params()->set_ival(rg.randomInt<uint32_t>(0, 4194304));
            }
        }
        break;
        default: break;
    }
    if (!projection)
    {
        const bool hypothetical = usage == IndexUsage::HypotheticalIndex;
        const String prefix = hypothetical ? "hi" : "i";
        uint32_t & counter = hypothetical ? t.hidx_counter : t.idx_counter;

        idef->mutable_idx()->set_value(rg.nextIdentifier(prefix, counter, fc.allow_nasty_identifiers));
        ++counter;
        if (rg.nextSmallNumber() < 7)
        {
            uint32_t granularity = 1;
            const uint32_t next_opt = rg.nextSmallNumber();

            if (next_opt < 4)
            {
                granularity = rg.randomInt<uint32_t>(1, 4194304);
            }
            else if (next_opt < 8)
            {
                granularity = UINT32_C(1) << rg.randomInt<uint32_t>(0, 20);
            }
            idef->set_granularity(granularity);
        }
    }
}

void StatementGenerator::addTableProjection(RandomGenerator & rg, SQLTable & t, const ProjectionUsage usage, ProjectionDef * pdef)
{
    const bool hypothetical = usage == ProjectionUsage::HypotheticalProjection;
    const String prefix = hypothetical ? "hp" : "p";
    uint32_t & counter = hypothetical ? t.hproj_counter : t.proj_counter;

    pdef->mutable_proj()->set_value(rg.nextIdentifier(prefix, counter, fc.allow_nasty_identifiers));
    ++counter;
    this->inside_projection = true;
    if (rg.nextBool())
    {
        const bool prev_allow_subqueries = this->allow_subqueries;
        const uint32_t ncols = rg.nextMediumNumber() < 91 ? 1 : (rg.nextMediumNumber() % 3) + 1;

        /// Projections don't support window functions or subqueries
        if (!this->levels.contains(this->current_level))
        {
            this->levels[this->current_level] = QueryLevel(this->current_level);
        }
        this->levels[this->current_level].allow_window_funcs = false;
        if (!t.cols.empty())
        {
            addTableRelation(rg, true, "", t);
        }
        this->allow_subqueries = false;
        generateSelect(
            rg,
            true,
            false,
            ncols,
            allow_where | allow_groupby | allow_orderby | allow_global_aggregate,
            std::nullopt,
            pdef->mutable_sel_def());
        this->allow_subqueries = prev_allow_subqueries;
        this->levels.clear();
    }
    else
    {
        addTableIndex(rg, t, IndexUsage::ProjectionIndex, pdef->mutable_idx_def());
    }
    /// Add projection settings
    if (!projectionSettings.empty() && rg.nextSmallNumber() < 4)
        generateSettingValues(rg, projectionSettings, pdef->mutable_setting_values());
    this->inside_projection = false;
}

/// `CODEC <path> (...)` sets the codec of a column or of one of its subcolumns
void StatementGenerator::addTableCodec(RandomGenerator & rg, const SQLTable & t, ColumnCodec * cc)
{
    flatTableColumnPath(codec_paths, t.cols, [](const SQLColumn &) { return true; });
    const ColumnPathChain & entry = rg.pickRandomly(this->entries);

    columnPathRef(entry, cc->mutable_col());
    cc->set_codecs(generateNextCodecStringForType(rg, entry.getBottomType(), !t.isDeterministic()));
    this->entries.clear();
}

/// One of the fixed outer columns of a `TimeSeries` table, only the element types of `samples` can change
void StatementGenerator::addTimeSeriesColumn(RandomGenerator & rg, SQLTable & t, const String & name, ColumnDef * cd)
{
    SQLColumn col;
    TopTypeName * ttn = cd->mutable_type()->mutable_type();

    col.cname = name;
    cd->mutable_col()->mutable_col()->set_column(name);
    if (name == "tags")
    {
        col.tp = std::make_unique<MapType>(std::make_unique<StringType>(std::nullopt), std::make_unique<StringType>(std::nullopt));
        ttn->mutable_map()->mutable_key()->mutable_non_nullable()->set_standard_string(true);
        ttn->mutable_map()->mutable_value()->mutable_non_nullable()->set_standard_string(true);
    }
    else if (name == "samples")
    {
        static const std::vector<uint32_t> precisions = {0, 3, 6, 9};
        const uint32_t precision = rg.pickRandomly(precisions);
        const bool float64 = rg.nextSmallNumber() < 8;
        std::vector<SubType> elements;
        TupleWithOutColumnNames * tuple = ttn->mutable_array()->mutable_tuple()->mutable_no_names();
        DateTimeTp * dtp = tuple->add_values()->mutable_non_nullable()->mutable_datetimes();

        elements.emplace_back(std::nullopt, std::make_unique<DateTimeType>(true, std::optional<const uint32_t>(precision), std::nullopt));
        elements.emplace_back(std::nullopt, std::make_unique<FloatType>(float64 ? 64 : 32));
        col.tp = std::make_unique<ArrayType>(std::make_unique<TupleType>(false, std::move(elements)));
        dtp->set_type(DateTimes::DateTime64);
        dtp->set_precision(precision);
        tuple->add_values()->mutable_non_nullable()->set_floats(float64 ? FloatingPoints::Float64 : FloatingPoints::Float32);
    }
    else
    {
        col.tp = std::make_unique<StringType>(std::nullopt);
        ttn->mutable_non_nullable()->set_standard_string(true);
    }
    t.cols[name] = std::move(col);
}

void StatementGenerator::addTableConstraint(RandomGenerator & rg, SQLTable & t, ConstraintDef * cdef)
{
    String crname = rg.nextIdentifier("c", t.constr_counter, fc.allow_nasty_identifiers);
    ++t.constr_counter;
    std::uniform_int_distribution<uint32_t> constr_range(1, static_cast<uint32_t>(ConstraintDef::ConstraintType_MAX));

    cdef->set_ctype(static_cast<ConstraintDef_ConstraintType>(constr_range(rg.generator)));
    cdef->mutable_constr()->set_value(crname);
    std::optional<SQLRelation> rel
        = t.cols.empty() ? std::nullopt : std::make_optional<SQLRelation>(createTableRelation(rg, rg.nextSmallNumber() < 2, "", t));

    generateTableExpressionWith(rg, rel, false, false, [&]() { generateWherePredicate(rg, cdef->mutable_expr()); });
}

void StatementGenerator::getNextPeerTableDatabase(RandomGenerator & rg, SQLBase & b)
{
    chassert(this->ids.empty());
    if (b.isDeterministic() && !b.is_temp && !b.isExternalDistributedEngine())
    {
        if (!b.isMySQLEngine() && connections.hasMySQLConnection() && !fc.mysql_server.value().named_collection.empty())
        {
            this->ids.emplace_back(static_cast<uint32_t>(PeerTableDatabase::MySQL));
        }
        if (!b.isPostgreSQLEngine() && connections.hasPostgreSQLConnection() && !fc.postgresql_server.value().named_collection.empty())
        {
            this->ids.emplace_back(static_cast<uint32_t>(PeerTableDatabase::PostgreSQL));
        }
        if (!b.isSQLiteEngine() && connections.hasSQLiteConnection())
        {
            this->ids.emplace_back(static_cast<uint32_t>(PeerTableDatabase::SQLite));
        }
        if ((b.isMergeTreeFamily() || b.isLogFamily() || b.isRocksEngine() || b.isKeeperMapEngine() || b.isJoinEngine() || b.isSetEngine())
            && connections.hasClickHouseExtraServerConnection())
        {
            this->ids.emplace_back(static_cast<uint32_t>(PeerTableDatabase::ClickHouse));
            this->ids.emplace_back(static_cast<uint32_t>(PeerTableDatabase::ClickHouse)); /// give more probability
        }
    }
    b.peer_table
        = (this->ids.empty() || rg.nextBool()) ? PeerTableDatabase::None : static_cast<PeerTableDatabase>(rg.pickRandomly(this->ids));
    this->ids.clear();
}

void StatementGenerator::getNextTableEngine(RandomGenerator & rg, bool use_external_integrations, SQLBase & b)
{
    if (b.random_engine)
    {
        /// Doesn't matter what to pick
        std::uniform_int_distribution<uint32_t> engine_range(1, static_cast<uint32_t>(TableEngineValues_MAX));

        b.engine.value = static_cast<TableEngineValues>(engine_range(rg.generator));
        b.setSyntheticSubengine(static_cast<TableEngineValues>(engine_range(rg.generator)));
        return;
    }
    /// Make sure `is_determistic is already set`
    const uint32_t noption = rg.nextSmallNumber();
    const LakeStorage storage = b.getPossibleLakeStorage();
    const LakeFormat format = b.getPossibleLakeFormat();

    if (noption < 3)
    {
        b.engine.value = MergeTree;
        return;
    }

    chassert(this->ids.empty());
    this->ids.emplace_back(MergeTree);
    if ((fc.engine_mask & allow_replacing_mergetree) != 0)
    {
        this->ids.emplace_back(ReplacingMergeTree);
    }
    if ((fc.engine_mask & allow_coalescing_mergetree) != 0)
    {
        this->ids.emplace_back(CoalescingMergeTree);
    }
    if ((fc.engine_mask & allow_summing_mergetree) != 0)
    {
        this->ids.emplace_back(SummingMergeTree);
    }
    if ((fc.engine_mask & allow_aggregating_mergetree) != 0)
    {
        this->ids.emplace_back(AggregatingMergeTree);
    }
    if ((fc.engine_mask & allow_collapsing_mergetree) != 0)
    {
        this->ids.emplace_back(CollapsingMergeTree);
    }
    if ((fc.engine_mask & allow_versioned_collapsing_mergetree) != 0)
    {
        this->ids.emplace_back(VersionedCollapsingMergeTree);
    }
    if (noption < 6)
    {
        b.engine.value = static_cast<TableEngineValues>(rg.pickRandomly(this->ids));
        this->ids.clear();
        return;
    }
    const bool has_tables = collectionHas<SQLTable>(hasTableOrView<SQLTable>(b));
    const bool has_views = collectionHas<SQLView>(hasTableOrView<SQLView>(b));
    const bool has_dictionaries = collectionHas<SQLDictionary>(hasTableOrView<SQLDictionary>(b));
    const bool allow_mysql_tbl
        = connections.hasMySQLConnection() && !fc.mysql_server.value().named_collection.empty() && (fc.engine_mask & allow_mysql) != 0;
    const bool allow_postgresql_tbl = connections.hasPostgreSQLConnection() && !fc.postgresql_server.value().named_collection.empty()
        && (fc.engine_mask & allow_postgresql) != 0;

    if ((fc.engine_mask & allow_file) != 0)
    {
        this->ids.emplace_back(File);
    }
    if ((fc.engine_mask & allow_null) != 0)
    {
        this->ids.emplace_back(Null);
    }
    if ((fc.engine_mask & allow_setengine) != 0)
    {
        this->ids.emplace_back(Set);
    }
    if ((fc.engine_mask & allow_join) != 0)
    {
        this->ids.emplace_back(Join);
    }
    if ((fc.engine_mask & allow_stripelog) != 0)
    {
        this->ids.emplace_back(StripeLog);
    }
    if ((fc.engine_mask & allow_log) != 0)
    {
        this->ids.emplace_back(Log);
    }
    if ((fc.engine_mask & allow_tinylog) != 0)
    {
        this->ids.emplace_back(TinyLog);
    }
    if ((fc.engine_mask & allow_embedded_rocksdb) != 0)
    {
        this->ids.emplace_back(EmbeddedRocksDB);
    }
    if (storage == LakeStorage::All || storage == LakeStorage::Local)
    {
        if (format != LakeFormat::DeltaLake && format != LakeFormat::Paimon && (fc.engine_mask & allow_icebergLocal) != 0)
        {
            this->ids.emplace_back(IcebergLocal);
        }
        if (format != LakeFormat::Iceberg && format != LakeFormat::Paimon && (fc.engine_mask & allow_deltalakelocal) != 0)
        {
            this->ids.emplace_back(DeltaLakeLocal);
        }
        if (format != LakeFormat::Iceberg && format != LakeFormat::DeltaLake && (fc.engine_mask & allow_paimonLocal) != 0)
        {
            this->ids.emplace_back(PaimonLocal);
        }
    }
    if (fc.allow_memory_tables && (fc.engine_mask & allow_memory) != 0)
    {
        this->ids.emplace_back(Memory);
    }
    if (!fc.keeper_map_path_prefix.empty() && (fc.engine_mask & allow_keepermap) != 0)
    {
        this->ids.emplace_back(KeeperMap);
    }
    if (!fc.arrow_flight_servers.empty() && (fc.engine_mask & allow_arrowflight) != 0)
    {
        this->ids.emplace_back(ArrowFlight);
    }
    if (has_tables || has_views || has_dictionaries || (!b.isDeterministic() && !systemTables.empty()))
    {
        if ((fc.engine_mask & allow_buffer) != 0)
        {
            this->ids.emplace_back(Buffer);
        }
        if (!fc.clusters.empty() && (fc.engine_mask & allow_distributed) != 0)
        {
            this->ids.emplace_back(Distributed);
        }
        /// Remote / RemoteSecure build a cluster on the fly from addresses, so (unlike Distributed)
        /// they don't need a configured cluster — only a target table on the (local) remote server.
        if ((fc.engine_mask & allow_remote) != 0)
        {
            this->ids.emplace_back(Remote);
            this->ids.emplace_back(RemoteSecure);
        }
        if (has_tables && (fc.engine_mask & allow_alias) != 0)
        {
            this->ids.emplace_back(Alias);
        }
    }
    if ((fc.engine_mask & allow_dictionary) != 0 && has_dictionaries)
    {
        this->ids.emplace_back(Dictionary);
    }
    if (!b.isDeterministic())
    {
        if ((fc.engine_mask & allow_merge) != 0)
        {
            this->ids.emplace_back(Merge);
        }
        /// An insert reshapes the rows (samples are sorted and split into buckets), so not for oracles
        if ((fc.engine_mask & allow_time_series) != 0)
        {
            this->ids.emplace_back(TimeSeries);
        }
        /// Consumes the files, so reads are not repeatable
        if ((fc.engine_mask & allow_filelog) != 0)
        {
            this->ids.emplace_back(FileLog);
        }
        if (fc.allow_infinite_tables && (fc.engine_mask & allow_generaterandom) != 0)
        {
            this->ids.emplace_back(GenerateRandom);
        }
    }
    if (use_external_integrations)
    {
        if (allow_mysql_tbl)
        {
            this->ids.emplace_back(MySQL);
        }
        if (allow_postgresql_tbl)
        {
            this->ids.emplace_back(PostgreSQL);
            if ((fc.engine_mask & allow_materialized_postgresql) != 0)
            {
                this->ids.emplace_back(MaterializedPostgreSQL);
            }
        }
        if (connections.hasSQLiteConnection() && (fc.engine_mask & allow_sqlite) != 0)
        {
            this->ids.emplace_back(SQLite);
        }
        if (connections.hasMongoDBConnection() && !fc.mongodb_server.value().named_collection.empty()
            && (fc.engine_mask & allow_mongodb) != 0)
        {
            this->ids.emplace_back(MongoDB);
        }
        if (connections.hasRedisConnection() && (fc.engine_mask & allow_redis) != 0)
        {
            this->ids.emplace_back(Redis);
        }
        if (connections.hasMinIOConnection())
        {
            if ((fc.engine_mask & allow_S3) != 0)
            {
                this->ids.emplace_back(S3);
            }
            if (!b.isDeterministic() && (fc.engine_mask & allow_S3queue) != 0)
            {
                this->ids.emplace_back(S3Queue);
            }
            if (storage == LakeStorage::All || storage == LakeStorage::S3)
            {
                if (format != LakeFormat::DeltaLake && format != LakeFormat::Paimon && (fc.engine_mask & allow_icebergS3) != 0)
                {
                    this->ids.emplace_back(IcebergS3);
                }
                if (format != LakeFormat::Iceberg && format != LakeFormat::Paimon && (fc.engine_mask & allow_deltalakeS3) != 0)
                {
                    this->ids.emplace_back(DeltaLakeS3);
                }
                if (format != LakeFormat::Iceberg && format != LakeFormat::DeltaLake && (fc.engine_mask & allow_paimonS3) != 0)
                {
                    this->ids.emplace_back(PaimonS3);
                }
            }
        }
        if (connections.hasAzuriteConnection())
        {
            if ((fc.engine_mask & allow_AzureBlobStorage) != 0)
            {
                this->ids.emplace_back(AzureBlobStorage);
            }
            if (!b.isDeterministic() && (fc.engine_mask & allow_AzureQueue) != 0)
            {
                this->ids.emplace_back(AzureQueue);
            }
            if (storage == LakeStorage::All || storage == LakeStorage::Azure)
            {
                if (format != LakeFormat::DeltaLake && format != LakeFormat::Paimon && (fc.engine_mask & allow_icebergAzure) != 0)
                {
                    this->ids.emplace_back(IcebergAzure);
                }
                if (format != LakeFormat::Iceberg && format != LakeFormat::Paimon && (fc.engine_mask & allow_deltalakeAzure) != 0)
                {
                    this->ids.emplace_back(DeltaLakeAzure);
                }
                if (format != LakeFormat::Iceberg && format != LakeFormat::DeltaLake && (fc.engine_mask & allow_paimonAzure) != 0)
                {
                    this->ids.emplace_back(PaimonAzure);
                }
            }
        }
        if (connections.hasHTTPConnection() && (fc.engine_mask & allow_URL) != 0)
        {
            this->ids.emplace_back(URL);
        }
        if (connections.hasDolorConnection() && fc.kafka_server.has_value() && !b.isDeterministic() && (fc.engine_mask & allow_kafka) != 0)
        {
            this->ids.emplace_back(Kafka);
        }
        if (connections.hasDolorConnection() && fc.nats_server.has_value() && !b.isDeterministic() && (fc.engine_mask & allow_nats) != 0)
        {
            this->ids.emplace_back(NATS);
        }
        if (connections.hasDolorConnection() && fc.rabbitmq_server.has_value() && !b.isDeterministic()
            && (fc.engine_mask & allow_rabbitmq) != 0)
        {
            this->ids.emplace_back(RabbitMQ);
        }
        if ((allow_mysql_tbl || allow_postgresql_tbl) && (fc.engine_mask & allow_external_distributed) != 0)
        {
            this->ids.emplace_back(ExternalDistributed);
        }
    }

    b.engine.value = static_cast<TableEngineValues>(rg.pickRandomly(this->ids));
    this->ids.clear();
    if (b.isExternalDistributedEngine())
    {
        b.setSyntheticSubengine(
            (allow_mysql_tbl && allow_postgresql_tbl) ? (rg.nextBool() ? PostgreSQL : MySQL) : (allow_mysql_tbl ? MySQL : PostgreSQL));
    }
}

void StatementGenerator::generateNextCreateTable(RandomGenerator & rg, const bool in_parallel, CreateTable * ct)
{
    SQLTable next;
    bool has_ttl = false;
    bool added_pkey = false;
    /// The column with an inline PRIMARY KEY
    std::optional<String> inline_pkey;
    TableEngine * te = ct->mutable_engine();
    const bool alltables = rg.nextMediumNumber() < 26;
    const bool prev_enforce_final = this->enforce_final;
    const bool prev_allow_not_deterministic = this->allow_not_deterministic;

    SQLBase::setDeterministic(fc, rg, next);
    this->allow_not_deterministic = !next.isDeterministic();
    this->enforce_final = next.isDeterministic();
    next.is_temp = fc.allow_memory_tables && rg.nextMediumNumber() < 11;
    ct->set_is_temp(next.is_temp);

    const auto tableLikeLambda = [&next, &alltables](const SQLTable & t)
    { return t.isAttached() && (!t.is_temp || alltables) && (t.isDeterministic() || !next.isDeterministic()); };
    const auto replaceTableLambda = [&next](const SQLTable & t)
    { return t.isAttached() && !t.hasDatabasePeer() && (t.isDeterministic() || !next.isDeterministic()); };
    const bool replace = collectionCount<SQLTable>(replaceTableLambda) > 3 && rg.nextMediumNumber() < 16;
    if (replace)
    {
        const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(replaceTableLambda));

        next.db = t.db;
        next.name = t.getBaseName();
        next.counter = t.counter;
    }
    else
    {
        if ((!next.is_temp || alltables) && collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases) && rg.nextSmallNumber() < 9)
        {
            next.db = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
        }
        next.counter = this->table_counter;
        ++this->table_counter;
        next.name = rg.nextIdentifier("t", next.counter, fc.allow_nasty_identifiers);
    }
    ct->set_create_opt(
        replace ? (rg.nextBool() ? CreateReplaceOption::CreateOrReplace : CreateReplaceOption::Replace) : CreateReplaceOption::Create);
    next.setName(ct->mutable_est(), false);
    if (!collectionHas<SQLTable>(tableLikeLambda) || rg.nextSmallNumber() < 9)
    {
        /// Create table with definition
        TableDef * colsdef = ct->mutable_table_def();

        getNextTableEngine(rg, !in_parallel, next);
        te->set_engine(next.engine.value);
        if (!in_parallel)
        {
            getNextPeerTableDatabase(rg, next);
        }
        added_pkey
            |= (!next.isMergeTreeFamily() && !next.isRocksEngine() && !next.isKeeperMapEngine() && !next.isRedisEngine()
                && !next.isMaterializedPostgreSQLEngine());
        /// The outer columns of TimeSeries are fixed, the server drops anything else
        const bool is_time_series = next.isTimeSeriesEngine();
        DB::Strings ts_cols = is_time_series
            ? DB::Strings{"metric_name", "tags", "samples", "metric_family", "type", "unit", "help"}
            : DB::Strings{};
        has_ttl = !is_time_series && !next.isDeterministic() && (next.isMergeTreeFamily() || rg.nextLargeNumber() < 8) && rg.nextBool();

        const bool add_version_to_replacing
            = next.engine.value == ReplacingMergeTree && !next.hasPostgreSQLPeer() && !next.hasSQLitePeer() && rg.nextSmallNumber() < 4;
        uint32_t added_cols = 0;
        uint32_t added_idxs = 0;
        uint32_t added_projs = 0;
        uint32_t added_consts = 0;
        uint32_t added_codecs = 0;
        uint32_t added_ttl_expr = 0;
        uint32_t added_id_expr = 0;
        uint32_t added_sign = 0;
        uint32_t added_version = 0;
        uint32_t added_is_deleted = 0;
        const uint32_t to_addcols = rg.randomInt<uint32_t>(1, fc.max_columns) * static_cast<uint32_t>(!is_time_series);
        const uint32_t to_addidxs
            = rg.randomInt<uint32_t>(1, 3) * static_cast<uint32_t>(next.isMergeTreeFamily() && rg.nextSmallNumber() < 8);
        const uint32_t to_addprojs
            = rg.randomInt<uint32_t>(1, 2) * static_cast<uint32_t>(next.isMergeTreeFamily() && rg.nextSmallNumber() < 8);
        const uint32_t to_addconsts = rg.randomInt<uint32_t>(1, 2) * static_cast<uint32_t>(!is_time_series && rg.nextSmallNumber() < 3);
        const uint32_t to_addcodecs
            = rg.randomInt<uint32_t>(1, 3) * static_cast<uint32_t>(next.isMergeTreeFamily() && rg.nextSmallNumber() < 4);
        const uint32_t to_add_ttl_expr = static_cast<uint32_t>(has_ttl && rg.nextBool());
        const uint32_t to_add_id_cols
            = rg.randomInt<uint32_t>(1, 2) * static_cast<uint32_t>(!is_time_series && !next.isDeterministic() && rg.nextSmallNumber() < 2);
        const uint32_t to_add_sign = static_cast<uint32_t>(next.hasSignColumn());
        const uint32_t to_add_version = static_cast<uint32_t>(next.hasVersionColumn() || add_version_to_replacing);
        const uint32_t to_add_is_deleted = static_cast<uint32_t>(add_version_to_replacing && rg.nextBool());
        const uint32_t total_to_add = to_addcols + to_addidxs + to_addprojs + to_addconsts + to_addcodecs + to_add_ttl_expr + to_add_id_cols
            + to_add_sign + to_add_version + to_add_is_deleted + static_cast<uint32_t>(ts_cols.size());
        /// Adds a column, sometimes with an inline PRIMARY KEY, and sometimes as an engine parameter
        const auto add_column = [&](TableDefItem * ndef, const ColumnSpecial special, uint32_t & counter, const bool engine_param)
        {
            const uint32_t cname = next.col_counter;
            ++next.col_counter;
            const bool add_pkey = !added_pkey && rg.nextMediumNumber() < 4;
            const String ncol = addTableColumn(rg, next, cname, false, false, add_pkey, special, ndef->mutable_col_def());

            if (add_pkey)
            {
                added_pkey = true;
                inline_pkey = ncol;
            }
            if (engine_param)
            {
                te->add_params()->mutable_cols()->mutable_col()->set_column(ncol);
            }
            counter++;
        };

        for (uint32_t i = 0; i < total_to_add; i++)
        {
            const uint32_t add_idx = 4 * static_cast<uint32_t>(!next.cols.empty() && added_idxs < to_addidxs);
            const uint32_t add_proj = 4 * static_cast<uint32_t>(!next.cols.empty() && added_projs < to_addprojs);
            const uint32_t add_const = 4 * static_cast<uint32_t>(!next.cols.empty() && added_consts < to_addconsts);
            const uint32_t add_codec = 4 * static_cast<uint32_t>(!next.cols.empty() && added_codecs < to_addcodecs);
            const uint32_t add_col = 8 * static_cast<uint32_t>(added_cols < to_addcols);
            const uint32_t add_ts_col = 8 * static_cast<uint32_t>(!ts_cols.empty());
            const uint32_t add_ttl = 2 * static_cast<uint32_t>(added_ttl_expr < to_add_ttl_expr);
            const uint32_t add_id = 2 * static_cast<uint32_t>(added_id_expr < to_add_id_cols);
            const uint32_t add_sign = 2 * static_cast<uint32_t>(added_sign < to_add_sign);
            const uint32_t add_version = 2 * static_cast<uint32_t>(added_version < to_add_version && added_sign == to_add_sign);
            const uint32_t add_is_deleted
                = 2 * static_cast<uint32_t>(added_is_deleted < to_add_is_deleted && added_version == to_add_version);
            TableDefItem * ndef = colsdef->add_table_defs();

            rg.pickWeighted(
                {{add_idx,
                  [&]
                  {
                      addTableIndex(rg, next, IndexUsage::TableIndex, ndef->mutable_idx_def());
                      added_idxs++;
                  }},
                 {add_proj,
                  [&]
                  {
                      addTableProjection(rg, next, ProjectionUsage::TableProjection, ndef->mutable_proj_def());
                      added_projs++;
                  }},
                 {add_const,
                  [&]
                  {
                      addTableConstraint(rg, next, ndef->mutable_const_def());
                      added_consts++;
                  }},
                 {add_codec,
                  [&]
                  {
                      addTableCodec(rg, next, ndef->mutable_codec_decl());
                      added_codecs++;
                  }},
                 {add_col, [&] { add_column(ndef, ColumnSpecial::NONE, added_cols, false); }},
                 {add_ts_col,
                  [&]
                  {
                      const uint32_t pos = rg.randomInt<uint32_t>(0, static_cast<uint32_t>(ts_cols.size() - 1));

                      addTimeSeriesColumn(rg, next, ts_cols[pos], ndef->mutable_col_def());
                      ts_cols.erase(ts_cols.begin() + pos);
                  }},
                 {add_ttl, [&] { add_column(ndef, ColumnSpecial::TTL_COL, added_ttl_expr, false); }},
                 {add_id, [&] { add_column(ndef, ColumnSpecial::ID_COL, added_id_expr, false); }},
                 {add_sign, [&] { add_column(ndef, ColumnSpecial::SIGN, added_sign, true); }},
                 {add_version, [&] { add_column(ndef, ColumnSpecial::VERSION, added_version, true); }},
                 {add_is_deleted, [&] { add_column(ndef, ColumnSpecial::IS_DELETED, added_is_deleted, true); }}});
        }
        if (rg.nextSmallNumber() < 4)
        {
            CreateTableSelect * cts = ct->mutable_as_select_stmt();

            cts->set_paren(rg.nextSmallNumber() < 9);
            cts->set_empty(rg.nextSmallNumber() < 3);
            this->levels[this->current_level] = QueryLevel(this->current_level);
            generateSelect(
                rg,
                true,
                false,
                static_cast<uint32_t>(std::max<size_t>(1, next.numberOfInsertableColumns(rg.nextSmallNumber() < 4))),
                std::numeric_limits<uint32_t>::max(),
                std::nullopt,
                cts->mutable_select());
            this->levels.clear();
        }
    }
    else
    {
        /// Create table as
        CreateTableAs * cta = ct->mutable_table_as();
        const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(tableLikeLambda));
        const auto & toPick
            = next.isDeterministic() ? likeEngsDeterministic : (fc.allow_infinite_tables ? likeEngsInfinite : likeEngsNotDeterministic);
        std::uniform_int_distribution<size_t> table_engine(0, toPick.size() - UINT32_C(1));
        TableEngineValues val = toPick[table_engine(rg.generator)];

        next.engine.value = val;
        te->set_engine(val);
        cta->set_clone(rg.nextSmallNumber() < 4);
        t.setName(cta->mutable_est(), false);
        dupTableDef(next, t);
        has_ttl = !next.isDeterministic() && (next.isMergeTreeFamily() || rg.nextLargeNumber() < 8) && rg.nextBool();
    }

    flatTableColumnPath(flat_tuple | flat_nested | flat_json | skip_nested_node, next.cols, [](const SQLColumn &) { return true; });
    chassert(!next.cols.empty());
    const bool dup_target = generateEngineDetails(rg, createTableRelation(rg, true, "", next), next, !added_pkey, te, inline_pkey);
    this->entries.clear();
    if (te->has_unique_key())
    {
        /// UNIQUE KEY tables reject TTL
        has_ttl = false;
        for (int i = 0; ct->has_table_def() && i < ct->table_def().table_defs_size(); i++)
        {
            if (ct->table_def().table_defs(i).has_col_def())
            {
                ct->mutable_table_def()->mutable_table_defs(i)->mutable_col_def()->clear_ttl_expr();
            }
        }
    }

    /// No UUIDs in Shared databases
    if (!next.isShared() && (!next.db || !next.db->isSharedDatabase()) && (next.db || !supports_cloud_features) && rg.nextSmallNumber() < 2)
    {
        ct->set_uuid(rg.nextUUID());
    }
    setClusterClause(rg, next.cluster, ct->mutable_cluster());
    if ((next.isAnyIcebergEngine() && next.integration == IntegrationCall::Dolor && next.getLakeCatalog() == LakeCatalog::None)
        /// Alias never accepts an explicit column list (StorageAlias throws), so always omit it
        || next.isAliasEngine()
        /// Distributed/Remote/Buffer infer their schema from the target, but also accept an explicit one, so exercise
        /// both by omitting it most of the time. Only for table targets, the model has the columns of the others wrong
        || (dup_target && (next.isDistributedEngine() || next.isAnyRemoteEngine() || next.isBufferEngine()) && rg.nextMediumNumber() < 96)
        /// The outer columns of TimeSeries are generated when omitted
        || (next.isTimeSeriesEngine() && rg.nextBool()))
    {
        /// For Iceberg tables created from Spark, don't give table schema
        ct->clear_table_def();
    }
    /// For catalog tables, they are already created in the catalog
    ct->set_if_not_exists(next.getLakeCatalog() != LakeCatalog::None);
    /// ATTACH with a full definition takes it as stored, so the server skips the checks of a fresh CREATE.
    /// `Ordinary` rejects a UUID and the others require one; get it wrong sometimes too
    if (rg.nextMediumNumber() < 8)
    {
        ct->set_is_attach(true);
        if ((next.db && next.db->isOrdinaryDatabase()) == (rg.nextMediumNumber() < 91))
        {
            ct->clear_uuid();
        }
        else
        {
            ct->set_uuid(rg.nextUUID());
        }
    }
    if (next.hasDatabasePeer())
    {
        flatTableColumnPath(0, next.cols, [](const SQLColumn & c) { return c.canBeInserted(); });
        connections.createPeerTable(rg, next.peer_table, next, ct, entries);
        entries.clear();
    }
    if (has_ttl)
    {
        flatTableColumnPath(flat_tuple | flat_nested, next.cols, [](const SQLColumn &) { return true; });
        generateNextTTL(rg, std::make_optional<SQLTable>(next), te, te->mutable_ttl_expr());
        entries.clear();
    }

    this->enforce_final = prev_enforce_final;
    this->allow_not_deterministic = prev_allow_not_deterministic;
    if (next.supportsSQLSecurity() && !ct->has_table_as() && rg.nextSmallNumber() < 5)
    {
        setSQLSecurity(rg, true, false, ct->mutable_sql_security());
    }
    if (rg.nextSmallNumber() < 3)
    {
        ct->set_comment(nextComment(rg));
    }
    chassert(!next.engine.option.has_value() || next.isMergeTreeFamily() || next.isJoinEngine() || next.isSetEngine());
    const String tkey = next.name;
    this->staged_tables[tkey] = std::move(next);
}

static void setDictionaryEndpoint(
    DictionarySourceDetails * dsd, const String & host, const uint32_t port, const String & user, const String & password)
{
    dsd->set_host(host);
    dsd->set_port(std::to_string(port));
    dsd->set_user(user);
    dsd->set_password(password);
}

/// A table of an external database, by its named collection when there is one
static void setDictionaryExternalTable(
    DictionarySourceDetails * dsd,
    const ServerCredentials & sc,
    const uint32_t port,
    const String & table,
    const DictionarySourceDetails_DictionarySourceType source)
{
    ExprSchemaTable * est = dsd->mutable_est();

    est->mutable_database()->set_value(sc.database);
    est->mutable_table()->set_value(table);
    if (!sc.named_collection.empty())
    {
        dsd->set_named_collection(sc.named_collection);
    }
    else
    {
        setDictionaryEndpoint(dsd, sc.server_hostname, port, sc.user, sc.password);
    }
    dsd->set_source(source);
}

static const SQLType * stripNullable(const SQLType * tp)
{
    return (tp && tp->getTypeClass() == SQLTypeClass::NULLABLE) ? static_cast<const Nullable *>(tp)->subtype.get() : tp;
}

static bool isUInt64Type(const SQLType * tp)
{
    const SQLType * t = stripNullable(tp);

    return t && t->getTypeClass() == SQLTypeClass::INT && static_cast<const IntType *>(t)->is_unsigned
        && static_cast<const IntType *>(t)->size == 64;
}

void StatementGenerator::generateNextCreateDictionary(RandomGenerator & rg, CreateDictionary * cd)
{
    SQLDictionary next;
    uint32_t col_counter = 0;
    const DictionaryLayouts & dl = rg.pickRandomly(allDictionaryLayoutSettings);
    const bool isRange = dl == COMPLEX_KEY_RANGE_HASHED || dl == RANGE_HASHED;
    const bool is_polygon = dl == POLYGON || dl == POLYGON_SIMPLE || dl == POLYGON_INDEX_EACH || dl == POLYGON_INDEX_CELL;
    const bool is_complex_key
        = (dl == COMPLEX_KEY_CACHE || dl == COMPLEX_KEY_DIRECT || dl == COMPLEX_KEY_HASHED || dl == COMPLEX_KEY_HASHED_ARRAY
           || dl == COMPLEX_KEY_RANGE_HASHED || dl == COMPLEX_KEY_SPARSE_HASHED || dl == COMPLEX_KEY_SSD_CACHE);
    /// Range requires the key plus 2 cols for min and max, the last ones
    const uint32_t dictionary_ncols = std::max(rg.randomInt<uint32_t>(1, fc.max_columns), isRange ? UINT32_C(3) : UINT32_C(1));
    SettingValues * svs = nullptr;
    DictionaryLayout * layout = cd->mutable_layout();
    const uint64_t type_mask_backup = this->next_type_mask;
    const bool prev_enforce_final = this->enforce_final;
    const bool prev_allow_not_deterministic = this->allow_not_deterministic;
    /// Columns that may be HIERARCHICAL, decided once the key is known
    std::vector<std::pair<DictionaryColumn *, String>> hierarchical_candidates;
    /// MIN and MAX of RANGE have the same type
    std::unique_ptr<SQLType> range_tp;
    const TypeName * range_type = nullptr;
    DB::Strings range_cols;

    SQLBase::setDeterministic(fc, rg, next);
    this->allow_not_deterministic = !next.isDeterministic();
    this->enforce_final = next.isDeterministic();
    const auto replaceDictionaryLambda
        = [&next](const SQLDictionary & d) { return d.isAttached() && (d.isDeterministic() || !next.isDeterministic()); };
    const bool replace = collectionCount<SQLDictionary>(replaceDictionaryLambda) > 3 && rg.nextMediumNumber() < 16;
    if (replace)
    {
        const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(replaceDictionaryLambda));

        next.db = d.db;
        next.name = d.getBaseName();
        next.counter = d.counter;
    }
    else
    {
        if (collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases) && rg.nextSmallNumber() < 9)
        {
            next.db = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases));
        }
        next.counter = this->table_counter;
        ++this->table_counter;
        next.name = rg.nextIdentifier("d", next.counter, fc.allow_nasty_identifiers);
    }
    cd->set_create_opt(
        replace ? (rg.nextBool() ? CreateReplaceOption::CreateOrReplace : CreateReplaceOption::Replace) : CreateReplaceOption::Create);
    next.setName(cd->mutable_est(), false);

    const auto & dictionary_table_lambda
        = [&next](const SQLTable & t) { return t.isAttached() && (t.isDeterministic() || !next.isDeterministic()); };
    const auto & dictionary_view_lambda
        = [&next](const SQLView & v) { return v.isAttached() && (v.isDeterministic() || !next.isDeterministic()); };
    const auto & dictionary_dictionary_lambda
        = [&next](const SQLDictionary & v) { return v.isAttached() && (v.isDeterministic() || !next.isDeterministic()); };
    const bool has_table = collectionHas<SQLTable>(dictionary_table_lambda);
    const bool has_view = collectionHas<SQLView>(dictionary_view_lambda);
    const bool has_dictionary = collectionHas<SQLDictionary>(dictionary_dictionary_lambda);

    /// REGEXP_TREE layout is tied to YAMLRegExpTree source: skip all other source types when this layout is in use.
    /// Polygon layouts need a ClickHouse/null source (not YAML).
    const uint32_t generic_src_mult = static_cast<uint32_t>(dl != REGEXP_TREE);
    const uint32_t dict_table = 10 * static_cast<uint32_t>(has_table) * generic_src_mult;
    const uint32_t dict_system_table = 5 * static_cast<uint32_t>(!next.isDeterministic() && !systemTables.empty()) * generic_src_mult;
    const uint32_t dict_view = 5 * static_cast<uint32_t>(has_view) * generic_src_mult;
    const uint32_t dict_dict = 5 * static_cast<uint32_t>(has_dictionary) * generic_src_mult;
    const uint32_t null_src = 5 * generic_src_mult;
    /// YAMLRegExpTree only makes sense when paired with REGEXP_TREE layout.
    const uint32_t yaml_regexp_tree_src = !generic_src_mult ? 100 : 0;
    DictionarySourceDetails * clickhouse_dsd = nullptr;
    DictionarySourceDetails * yaml_dsd = nullptr;

    rg.pickWeighted(
        {{dict_table,
          [&]
          {
              DictionarySourceDetails * dsd = cd->mutable_source()->mutable_source();
              const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(dictionary_table_lambda));

              if (t.isPostgreSQLEngine() && fc.postgresql_server.has_value() && rg.nextSmallNumber() < 8)
              {
                  const ServerCredentials & sc = fc.postgresql_server.value();

                  setDictionaryExternalTable(dsd, sc, sc.port, t.getBaseName(), DictionarySourceDetails::POSTGRESQL);
              }
              else if (t.isMySQLEngine() && fc.mysql_server.has_value() && rg.nextSmallNumber() < 8)
              {
                  const ServerCredentials & sc = fc.mysql_server.value();

                  setDictionaryExternalTable(dsd, sc, sc.mysql_port ? sc.mysql_port : sc.port, t.getBaseName(), DictionarySourceDetails::MYSQL);
              }
              else if (t.isMongoDBEngine() && fc.mongodb_server.has_value() && rg.nextSmallNumber() < 8)
              {
                  const ServerCredentials & sc = fc.mongodb_server.value();

                  setDictionaryExternalTable(dsd, sc, sc.port, t.getBaseName(), DictionarySourceDetails::MONGODB);
              }
              else if (t.isFileEngine() && rg.nextSmallNumber() < 8)
              {
                  dsd->set_path(t.getTablePath(rg, this->allow_not_deterministic));
                  if (t.file_format.has_value())
                  {
                      dsd->set_format(t.file_format.value());
                  }
                  dsd->set_source(DictionarySourceDetails::FILE);
              }
              else if (t.isURLEngine() && fc.http_server.has_value() && rg.nextSmallNumber() < 8)
              {
                  dsd->set_url(t.getTablePath(rg, this->allow_not_deterministic));
                  if (t.file_format.has_value())
                  {
                      dsd->set_format(t.file_format.value());
                  }
                  dsd->set_source(DictionarySourceDetails::HTTP);
              }
              else if (t.isRedisEngine() && fc.redis_server.has_value() && rg.nextSmallNumber() < 8)
              {
                  const ServerCredentials & sc = fc.redis_server.value();

                  setDictionaryEndpoint(dsd, sc.server_hostname, sc.port, sc.user, sc.password);
                  if (rg.nextBool())
                  {
                      std::uniform_int_distribution<uint32_t> op_range(
                          1, static_cast<uint32_t>(DictionarySourceDetails::RedisStorageType_MAX));

                      dsd->set_redis_storage(static_cast<DictionarySourceDetails_RedisStorageType>(op_range(rg.generator)));
                  }
                  dsd->set_source(DictionarySourceDetails::REDIS);
              }
              else
              {
                  t.setName(dsd->mutable_est(), false);
                  dsd->set_source(DictionarySourceDetails::CLICKHOUSE);
                  clickhouse_dsd = dsd;
                  if (!t.cols.empty() && rg.nextSmallNumber() < 3)
                  {
                      /// `WHERE` filters the source table on every load
                      this->levels[this->current_level] = QueryLevel(this->current_level);
                      addTableRelation(rg, false, "", t);
                      generateWherePredicate(rg, dsd->mutable_where());
                      this->levels.clear();
                  }
                  if (t.hasClickHousePeer() && fc.clickhouse_server.has_value() && rg.nextSmallNumber() < 4)
                  {
                      /// Load the table's copy from the peer server
                      const ServerCredentials & sc = fc.clickhouse_server.value();

                      setDictionaryEndpoint(dsd, sc.server_hostname, sc.port, sc.user, sc.password);
                  }
              }
          }},
         {dict_system_table,
          [&]
          {
              DictionarySourceDetails * dsd = cd->mutable_source()->mutable_source();
              ExprSchemaTable * est = dsd->mutable_est();
              const auto & ntable = rg.pickRandomly(systemTables);

              est->mutable_database()->set_value(ntable.schema_name);
              est->mutable_table()->set_value(ntable.table_name);
              dsd->set_source(DictionarySourceDetails::CLICKHOUSE);
              clickhouse_dsd = dsd;
          }},
         {dict_view,
          [&]
          {
              DictionarySourceDetails * dsd = cd->mutable_source()->mutable_source();
              const SQLView & v = rg.pickRandomly(filterCollection<SQLView>(dictionary_view_lambda));

              v.setName(dsd->mutable_est(), false);
              dsd->set_source(DictionarySourceDetails::CLICKHOUSE);
              clickhouse_dsd = dsd;
          }},
         {dict_dict,
          [&]
          {
              DictionarySourceDetails * dsd = cd->mutable_source()->mutable_source();
              const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(dictionary_dictionary_lambda));

              d.setName(dsd->mutable_est(), false);
              dsd->set_source(DictionarySourceDetails::CLICKHOUSE);
              clickhouse_dsd = dsd;
          }},
         {null_src, [&] { cd->mutable_source()->set_null_src(true); }},
         {yaml_regexp_tree_src,
          [&]
          {
              DictionarySourceDetails * dsd = cd->mutable_source()->mutable_source();
              dsd->set_source(DictionarySourceDetails::YAMLRegExpTree);
              yaml_dsd = dsd;
          }}});

    /// Set columns
    for (uint32_t i = 0; i < dictionary_ncols; i++)
    {
        SQLColumn col;
        DictionaryColumn * dc = i == 0 ? cd->mutable_col() : cd->add_other_cols();
        const uint32_t ncname = col_counter;
        ++col_counter;
        const bool prev_allow_in_expression_alias = this->allow_in_expression_alias;
        const bool prev_allow_subqueries = this->allow_subqueries;

        col.cname = rg.nextIdentifier("c", ncname, fc.allow_nasty_identifiers);
        /// Nasty identifiers can repeat, which would overwrite a column in `next.cols` and break the key and RANGE counts.
        /// The plain name is unique: `ncname` is never reused and no nasty identifier starts with `c`
        if (next.cols.contains(col.getColumnName()))
        {
            col.cname = rg.nextIdentifier("c", ncname, false);
        }
        dc->mutable_col()->set_column(col.getColumnName());
        /// Many types are not allowed in dictionaries
        this->next_type_mask = fc.type_mask
            & ~(allow_JSON | allow_variant | allow_dynamic | allow_tuple | allow_low_cardinality | allow_map | allow_enum | allow_geo
                | allow_time | allow_array | (is_complex_key ? UINT64_C(0) : allow_fixed_strings));
        if (is_polygon && i == 0)
        {
            /// Polygon layouts require a key of Array(Array(Array(Array(Float64))))
            TopTypeName * arr = dc->mutable_type()->mutable_type();
            for (int d = 0; d < 4; d++)
                arr = arr->mutable_array();
            arr->mutable_non_nullable()->set_floats(Float64);
            col.tp = std::make_unique<ArrayType>(
                std::make_unique<ArrayType>(std::make_unique<ArrayType>(std::make_unique<ArrayType>(std::make_unique<FloatType>(64)))));
        }
        else if (yaml_dsd && i == 0)
        {
            /// YAMLRegExpTree requires the primary key to be exactly one String column.
            dc->mutable_type()->mutable_type()->mutable_non_nullable()->set_standard_string(true);
            col.tp = std::make_unique<StringType>(std::nullopt);
        }
        else if (isRange && i + 2 >= dictionary_ncols)
        {
            /// MIN and MAX of RANGE must have the same numeric or date type
            if (range_tp)
            {
                dc->mutable_type()->CopyFrom(*range_type);
                col.tp = range_tp->typeDeepCopy();
            }
            else
            {
                col.tp = randomIntOrDateType(rg, this->next_type_mask, dc->mutable_type()->mutable_type()->mutable_non_nullable());
                range_tp = col.tp->typeDeepCopy();
                range_type = &dc->type();
            }
            range_cols.emplace_back(col.getColumnName());
        }
        else
        {
            col.tp = randomNextType(rg, this->next_type_mask, col_counter, dc->mutable_type()->mutable_type());
        }
        this->next_type_mask = type_mask_backup;

        const String dict_col_name = col.getColumnName();
        next.cols[dict_col_name] = std::move(col);
        addDictionaryRelation("", next);
        this->levels[this->current_level].allow_aggregates = rg.nextMediumNumber() < 11;
        this->levels[this->current_level].allow_window_funcs = rg.nextMediumNumber() < 11;
        this->allow_in_expression_alias = rg.nextMediumNumber() < 11;
        this->allow_subqueries = rg.nextMediumNumber() < 11;
        generateLiteralValue(rg, false, dc->mutable_default_val());
        if (rg.nextMediumNumber() < 21)
        {
            generateExpression(rg, dc->mutable_expression());
        }
        this->allow_in_expression_alias = prev_allow_in_expression_alias;
        this->allow_subqueries = prev_allow_subqueries;
        this->levels.clear();
        if (rg.nextSmallNumber() < 8)
        {
            /// INJECTIVE unless picked as HIERARCHICAL later
            dc->set_hierarchical(false);
            hierarchical_candidates.emplace_back(dc, dict_col_name);
        }
        dc->set_is_object_id(rg.nextMediumNumber() < 3);
    }
    if (!next.isShared() && (!next.db || !next.db->isSharedDatabase()) && (next.db || !supports_cloud_features) && rg.nextSmallNumber() < 2)
    {
        cd->set_uuid(rg.nextUUID());
    }

    setClusterInfo(rg, next);
    setClusterClause(rg, next.cluster, cd->mutable_cluster());

    layout->set_layout(dl);
    const auto add_layout_setting = [&](const String & property, const String & value)
    {
        svs = svs ? svs : layout->mutable_setting_values();
        appendSetting(svs, property, value);
    };
    /// Layout properties, the generators are bounded so they don't overwhelm the server
    const auto & layoutSettings = allDictionaryLayoutSettings.at(dl);
    if (!layoutSettings.empty() && rg.nextSmallNumber() < 5)
    {
        svs = svs ? svs : layout->mutable_setting_values();
        generateSettingValues(rg, layoutSettings, svs);
    }
    if (dl == COMPLEX_KEY_SSD_CACHE || dl == SSD_CACHE)
    {
        /// The default 4 GiB file is preallocated per partition and its partitions never fill. Use a small file, so
        /// adding and reusing partitions runs. The sizes are multiples of the block size, and the write buffer fits in the file.
        const uint32_t block_size = rg.nextBool() ? 4096 : 8192;
        const uint32_t file_blocks = rg.randomInt<uint32_t>(1, 64);
        const String ncache = "cache" + std::to_string(this->cache_counter);
        ++this->cache_counter;
        const std::filesystem::path & nfile = fc.server_file_path / ncache;

        add_layout_setting("PATH", "'" + nfile.generic_string() + "'");
        add_layout_setting("BLOCK_SIZE", std::to_string(block_size));
        add_layout_setting("FILE_SIZE", std::to_string(file_blocks * block_size));
        add_layout_setting("READ_BUFFER_SIZE", std::to_string(rg.randomInt<uint32_t>(1, 16) * block_size));
        add_layout_setting("WRITE_BUFFER_SIZE", std::to_string(rg.randomInt<uint32_t>(1, std::min<uint32_t>(file_blocks, 4)) * block_size));
        add_layout_setting("MAX_PARTITIONS_COUNT", std::to_string(rg.randomInt<uint32_t>(1, 8)));
    }
    else if (dl == COMPLEX_KEY_CACHE || dl == CACHE)
    {
        /// needs size_in_cells
        add_layout_setting("SIZE_IN_CELLS", std::to_string(rg.randomInt<uint64_t>(0, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024))));
    }
    else if (is_polygon)
    {
        /// SELECT * from a polygon dictionary is UNSUPPORTED_METHOD without this
        add_layout_setting("STORE_POLYGON_KEY_COLUMN", "1");
    }

    /// Add Primary Key
    if (clickhouse_dsd && rg.nextSmallNumber() < 4)
    {
        /// `QUERY` replaces the source table, its result columns are matched by position
        clickhouse_dsd->clear_est();
        clickhouse_dsd->clear_where();
        this->levels[this->current_level] = QueryLevel(this->current_level);
        /// Sometimes a different number of columns, to exercise the mismatch
        const uint32_t query_ncols = rg.nextSmallNumber() < 9 ? dictionary_ncols : rg.randomInt<uint32_t>(1, fc.max_columns + 1);

        generateSelect(rg, true, false, query_ncols, std::numeric_limits<uint32_t>::max(), std::nullopt, clickhouse_dsd->mutable_query());
        this->levels.clear();
    }
    if (clickhouse_dsd && !clickhouse_dsd->has_host() && rg.nextSmallNumber() < 3)
    {
        /// A connection to this server, the plain TCP port counts as local and skips the connection pool
        const bool secure = rg.nextSmallNumber() < 7;

        setDictionaryEndpoint(clickhouse_dsd, fc.host, secure ? fc.secure_port : fc.port, "default", "");
        if (secure || rg.nextSmallNumber() < 3)
        {
            clickhouse_dsd->set_secure(secure);
        }
    }
    flatTableColumnPath(flat_tuple | flat_nested | flat_json | skip_nested_node, next.cols, [](const SQLColumn &) { return true; });
    if (clickhouse_dsd)
    {
        if (rg.nextSmallNumber() < 4)
        {
            clickhouse_dsd->set_invalidate_query("SELECT 1");
        }
        else if (rg.nextSmallNumber() < 4)
        {
            columnPathRef(rg.pickRandomly(this->entries), clickhouse_dsd->mutable_update_field());
            clickhouse_dsd->set_update_lag(rg.randomInt<uint32_t>(0, 3600));
        }
    }
    /// Keeps the entries of a type passing `pred`, when at least `min` do
    const auto keep_entries_if = [&](const std::function<bool(const SQLType *)> & pred, const size_t min)
    {
        std::vector<ColumnPathChain> kept;

        for (const auto & e : this->entries)
        {
            if (pred(stripNullable(e.getBottomType())))
            {
                kept.push_back(e);
            }
        }
        if (kept.size() >= min)
        {
            this->entries = std::move(kept);
        }
    };
    const auto is_class = [](const SQLTypeClass cls) { return [cls](const SQLType * tp) { return tp && tp->getTypeClass() == cls; }; };
    std::vector<ColumnPathChain> range_entries;

    if (isRange)
    {
        /// The RANGE columns can't be in the key
        std::vector<ColumnPathChain> others;

        for (const auto & e : this->entries)
        {
            (std::find(range_cols.begin(), range_cols.end(), e.path[0].cname) != range_cols.end() ? range_entries : others).push_back(e);
        }
        this->entries = std::move(others);
    }
    if (is_polygon)
    {
        /// Polygon layouts require the polygon key column (first column, Array type)
        keep_entries_if(is_class(SQLTypeClass::ARRAY), 1);
    }
    else if (dl == IP_TRIE || yaml_dsd)
    {
        /// IP_TRIE and YAMLRegExpTree both require a String primary key
        keep_entries_if(is_class(SQLTypeClass::STRING), 1);
    }
    else if (!is_complex_key && !isRange)
    {
        /// Non-complex-key layouts require a single UInt64 primary key
        keep_entries_if(isUInt64Type, 1);
    }
    const size_t kcols = (dl == IP_TRIE || is_polygon || !is_complex_key)
        ? 1
        : ((rg.nextLargeNumber() % std::min<size_t>(entries.size(), UINT32_C(3))) + 1);
    std::shuffle(entries.begin(), entries.end(), rg.generator);
    TableKey * tkey = cd->mutable_primary_key();
    for (size_t i = 0; i < kcols; i++)
    {
        columnPathRef(this->entries[i], tkey->add_exprs()->mutable_expr());
    }
    if (yaml_dsd && !this->entries.empty())
    {
        /// Write a small YAML fixture that matches the dictionary's columns so that both
        /// CREATE-time validation and runtime LOAD succeed. The chosen primary-key column
        /// is the regex pattern; every other column becomes an attribute.
        ///
        /// regexp_tree's loader parses YAML attribute values via deserializeWholeText for
        /// the target type, which expects plain text (NOT SQL literal syntax with quotes
        /// or `::Type` casts). We emit a fixed plain-text default per type class instead
        /// of using appendRandomRawValue (which produces SQL literals).
        const auto yaml_plain_value = [](const SQLType * tp) -> std::optional<String>
        {
            const SQLType * t = stripNullable(tp);
            if (t && t->getTypeClass() == SQLTypeClass::LOWCARDINALITY)
                t = static_cast<const LowCardinality *>(t)->subtype.get();
            if (!t)
                return std::nullopt;
            switch (t->getTypeClass())
            {
                case SQLTypeClass::BOOL: return "true";
                case SQLTypeClass::INT:
                case SQLTypeClass::FLOAT:
                case SQLTypeClass::DECIMAL: return "0";
                case SQLTypeClass::ENUM: {
                    /// regexp_tree parses enum YAML values via deserializeWholeText with
                    /// enum_as_number=false, so we must emit a label, not a numeric id.
                    const auto * et = static_cast<const EnumType *>(t);
                    if (et->values.empty())
                        return "0";
                    String label = et->values[0].val;
                    /// EnumValue::val stores the SQL form including surrounding single quotes
                    /// (e.g. "'foo'" or "'-1'"); strip them for the YAML plain text.
                    if (label.size() >= 2 && label.front() == '\'' && label.back() == '\'')
                        label = label.substr(1, label.size() - 2);
                    return label;
                }
                case SQLTypeClass::STRING: return "text";
                case SQLTypeClass::DATE: return "2024-01-01";
                case SQLTypeClass::DATETIME: return "2024-01-01 12:00:00";
                case SQLTypeClass::TIME: return "12:00:00";
                case SQLTypeClass::UUID: return "00000000-0000-0000-0000-000000000000";
                case SQLTypeClass::IPV4: return "0.0.0.0";
                case SQLTypeClass::IPV6: return "::";
                default:
                    /// Skip complex (Array/Map/Tuple/JSON/Variant/Dynamic/etc.)
                    return std::nullopt;
            }
        };

        const String pkey_name = this->entries[0].getBottomName();
        const String fname = fmt::format("d{}.yaml", next.counter);
        std::ofstream yaml_file(fc.client_file_path / fname);
        if (!yaml_file.is_open())
        {
            /// user_files isn't writable from this process — fail closed by switching to a null
            /// source so we don't generate a CREATE DICTIONARY pointing at a non-existent file.
            /// This will still fail validation (REGEXP_TREE requires YAMLRegExpTree), but with a
            /// meaningful "incompatible source/layout" error instead of CANNOT_OPEN_FILE.
            LOG_DEBUG(
                getLogger("BuzzHouse"),
                "Failed to open YAML fixture {} for write — falling back to null dictionary source",
                (fc.client_file_path / fname).generic_string());
            cd->mutable_source()->Clear();
            cd->mutable_source()->set_null_src(true);
        }
        else
        {
            for (uint32_t j = 0; j < 3; j++)
            {
                /// regexp_tree requires each rule to use the dictionary's primary-key field name
                /// (not a literal "regexp"). This is the column we forced to String earlier.
                yaml_file << "- " << pkey_name << ": '.*pattern" << j << ".*'\n";
                for (const auto & [cname, cdata] : next.cols)
                {
                    if (cname == pkey_name || !cdata.tp)
                        continue;
                    auto value = yaml_plain_value(cdata.tp.get());
                    if (value.has_value())
                        yaml_file << "  " << cname << ": " << value.value() << "\n";
                }
            }
            yaml_file.close();
            yaml_dsd->set_path(fmt::format("{}/{}", fc.server_file_path.generic_string(), fname));
        }
    }
    if (isRange)
    {
        /// Range properties, on the forced columns
        DictionaryRange * dr = cd->mutable_range();

        chassert(range_entries.size() == 2);
        std::shuffle(range_entries.begin(), range_entries.end(), rg.generator);
        columnPathRef(range_entries[0], dr->mutable_min());
        columnPathRef(range_entries[1], dr->mutable_max());
    }
    /// Only simple layouts with a UInt64 key take one HIERARCHICAL UInt64 attribute
    const bool simple_layout = dl == CACHE || dl == DIRECT || dl == FLAT || dl == HASHED || dl == HASHED_ARRAY || dl == SPARSE_HASHED
        || dl == SSD_CACHE;
    const bool allow_hierarchical = simple_layout && kcols == 1 && isUInt64Type(this->entries[0].getBottomType());
    bool has_hierarchical = false;

    for (const auto & [hdc, hname] : hierarchical_candidates)
    {
        if (has_hierarchical)
        {
            hdc->clear_hierarchical();
        }
        else if (allow_hierarchical && hname != this->entries[0].path[0].cname && isUInt64Type(next.cols.at(hname).tp.get()))
        {
            hdc->set_hierarchical(true);
            has_hierarchical = true;
        }
    }
    this->entries.clear();

    if (dl != COMPLEX_KEY_DIRECT && dl != DIRECT)
    {
        /// Lifetime properties
        DictionaryLifetime * life = cd->mutable_lifetime();
        static const std::vector<uint32_t> lifeValues = {0, 1, 2, 10, 30, 60, 120};

        life->set_min(rg.pickRandomly(lifeValues));
        if (rg.nextBool())
        {
            life->set_max(rg.pickRandomly(lifeValues));
        }
    }

    SettingValues * dsvs = nullptr;
    if (rg.nextSmallNumber() < 3)
    {
        dsvs = cd->mutable_setting_values();
        generateSettingValues(rg, formatSettings, dsvs);
    }
    if (rg.nextSmallNumber() < 4)
    {
        /// Honored only in the dictionary DDL, a session value has no effect
        static const DB::Strings lazyLoadChoices = {"'auto'", "0", "1"};

        dsvs = dsvs ? dsvs : cd->mutable_setting_values();
        appendSetting(dsvs, "dictionary_lazy_load", rg.pickRandomly(lazyLoadChoices));
    }
    this->enforce_final = prev_enforce_final;
    this->allow_not_deterministic = prev_allow_not_deterministic;
    if (rg.nextSmallNumber() < 3)
    {
        cd->set_comment(nextComment(rg));
    }
    if (clickhouse_dsd && !clickhouse_dsd->has_user() && rg.nextSmallNumber() < 4)
    {
        /// Only for a source on this server without credentials, it says who reads it
        setSQLSecurity(rg, false, true, cd->mutable_sql_security());
    }
    const String dkey = next.name;
    this->staged_dictionaries[dkey] = std::move(next);
}

DatabaseEngineValues StatementGenerator::getNextDatabaseEngine(RandomGenerator & rg, const SQLDatabase & d)
{
    if (d.random_engine)
    {
        /// Doesn't matter what to pick
        std::uniform_int_distribution<uint32_t> engine_range(1, static_cast<uint32_t>(DatabaseEngineValues_MAX));

        return static_cast<DatabaseEngineValues>(engine_range(rg.generator));
    }
    chassert(this->ids.empty());
    this->ids.emplace_back(DAtomic);
    if (fc.allow_memory_tables && (fc.engine_mask & allow_memory) != 0)
    {
        this->ids.emplace_back(DMemory);
    }
    if ((fc.engine_mask & allow_replicated) != 0)
    {
        this->ids.emplace_back(DReplicated);
    }
    if (supports_cloud_features && (fc.engine_mask & allow_shared) != 0)
    {
        this->ids.emplace_back(DShared);
    }
    if (connections.hasAnyCatalog() && (fc.engine_mask & allow_datalakecatalog) != 0)
    {
        this->ids.emplace_back(DDataLakeCatalog);
    }
    if (std::ranges::any_of(backups, [](const auto & b) { return !b.second.databases.empty(); }) && (fc.engine_mask & allow_backup) != 0)
    {
        this->ids.emplace_back(DBackup);
    }
    if (!fc.clusters.empty() && (fc.engine_mask & allow_cluster_database) != 0)
    {
        this->ids.emplace_back(DCluster);
    }
    if ((fc.engine_mask & allow_remote_database) != 0)
    {
        this->ids.emplace_back(rg.nextSmallNumber() < 4 ? DRemoteSecure : DRemote);
    }
    if ((fc.engine_mask & allow_overlay_database) != 0)
    {
        this->ids.emplace_back(DOverlay);
    }
    const auto res = static_cast<DatabaseEngineValues>(rg.pickRandomly(this->ids));
    this->ids.clear();
    return res;
}

void StatementGenerator::generateDatabaseEngineDetails(RandomGenerator & rg, SQLDatabase & d, DatabaseEngine * de)
{
    if (d.isReplicatedDatabase())
    {
        const uint32_t nopt = rg.nextSmallNumber();

        if (collectionHas<std::shared_ptr<SQLDatabase>>(replicated_databases) && nopt < 7)
        {
            /// Add as a replica to another database
            std::shared_ptr<SQLDatabase> & db = rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(replicated_databases));

            d.shard_counter = db->shard_counter;
            if (rg.nextBool())
                ++db->shard_counter;
            d.replica_counter = db->replica_counter;
            if (rg.nextBool())
                ++db->replica_counter;
            /// At the moment, two replicas cannot share the same path
            d.keeper_path = "/clickhouse/databases/" + d.getName();
            d.shard_name = "s" + std::to_string(d.shard_counter);
            d.replica_name = "d" + std::to_string(d.replica_counter);
        }
        else if (nopt < 9)
        {
            /// Make this the first replica of all
            d.shard_counter = d.replica_counter = 1;
            d.keeper_path = "/clickhouse/databases/" + d.getName();
            d.shard_name = "s0";
            d.replica_name = "d0";
        }
        else
        {
            /// Use default as last case
            d.keeper_path = "/clickhouse/databases/" + d.getName();
            d.shard_name = "{shard}";
            d.replica_name = "{replica}";
        }
    }
    else if (d.isBackupDatabase())
    {
        std::vector<std::reference_wrapper<const CatalogBackup>> candidates;

        for (const auto & [k, b] : backups)
            if (!b.databases.empty())
                candidates.emplace_back(std::cref(b));
        const CatalogBackup & backup = rg.pickRandomly(candidates);

        de->add_params()->set_svalue(rg.pickValueRandomlyFromMap(backup.databases)->getName());
        de->add_params()->mutable_backup_out()->CopyFrom(backup.bout);
        d.backup_number = backup.bout.backup_number();
    }
    else if (d.isProxyDatabase())
    {
        /// Proxy another database, sometimes another proxy one (a chain)
        const auto next_proxy_target = [&]() -> String
        {
            const uint32_t noption = rg.nextMediumNumber();

            if (noption < 6)
            {
                /// A missing database, or the new database itself, which the server rejects as a cycle
                return rg.nextBool() ? d.getName() : "nonexistent";
            }
            if (noption < 61 && collectionHas<std::shared_ptr<SQLDatabase>>(attached_databases))
            {
                return rg.pickRandomly(filterCollection<std::shared_ptr<SQLDatabase>>(attached_databases)).get()->getName();
            }
            return rg.nextSmallNumber() < 9 ? "default" : "system";
        };

        d.proxy_target = next_proxy_target();
        if (d.isOverlayDatabase())
        {
            const uint32_t nsources = rg.randomInt<uint32_t>(1, 3);

            de->add_params()->set_svalue(d.proxy_target);
            for (uint32_t i = 1; i < nsources; i++)
            {
                de->add_params()->set_svalue(next_proxy_target());
            }
        }
        else if (d.isClusterDatabase())
        {
            /// Cluster('cluster_name', 'database')
            de->add_params()->set_svalue(rg.pickRandomly(fc.clusters));
            de->add_params()->set_svalue(d.proxy_target);
        }
        else
        {
            /// Remote('addresses_expr', 'database'[, 'user'[, 'password']])
            de->add_params()->set_svalue(getNextRandomServerAddresses(rg, d.deng == DatabaseEngineValues::DRemoteSecure));
            de->add_params()->set_svalue(d.proxy_target);
            if (rg.nextBool())
            {
                de->add_params()->set_svalue("default");
                if (rg.nextBool())
                {
                    de->add_params()->set_svalue("");
                }
            }
        }
    }
    d.finishDatabaseSpecification(de);
}

void StatementGenerator::generateNextCreateDatabase(RandomGenerator & rg, CreateDatabase * cd)
{
    SQLDatabase next;
    DatabaseEngine * deng = cd->mutable_dengine();

    SQLDatabase::setRandomDatabase(rg, next);
    next.deng = this->getNextDatabaseEngine(rg, next);
    deng->set_engine(next.deng);
    if (!next.isSharedDatabase() && rg.nextSmallNumber() < 2)
    {
        cd->set_uuid(rg.nextUUID());
    }
    if (!next.isSharedDatabase() && !fc.clusters.empty() && rg.nextSmallNumber() < 4)
    {
        next.cluster = rg.pickRandomly(fc.clusters);
        setClusterClause(rg, next.cluster, cd->mutable_cluster());
    }
    next.name = rg.nextIdentifier("d", this->database_counter, fc.allow_nasty_identifiers);
    ++this->database_counter;
    next.setDatabasePath(rg, fc);
    if (next.random_engine)
    {
        std::optional<SQLRelation> rel = std::nullopt;
        this->randomEngineParams<DatabaseEngine>(rg, rel, deng);
    }
    else
    {
        generateDatabaseEngineDetails(rg, next, deng);
    }
    next.setName(cd->mutable_database());
    if (rg.nextSmallNumber() < 3)
    {
        cd->set_comment(nextComment(rg));
    }
    /// The Cluster, Remote and Overlay engines take no settings
    if (!next.isProxyDatabase() && rg.nextSmallNumber() < 4)
    {
        /// Add general database settings
        generateSettingValues(rg, allDatabaseSettings, deng->mutable_setting_values());
    }
    if (next.isReplicatedDatabase() && rg.nextSmallNumber() < 5)
    {
        /// Add Replicated database settings
        generateSettingValues(rg, replicatedDatabaseSettings, deng->mutable_setting_values());
    }
    if (!next.isReplicatedOrSharedDatabase() && !next.isDataLakeCatalogDatabase() && !next.isProxyDatabase() && rg.nextSmallNumber() < 4)
    {
        /// Add server settings
        generateSettingValues(rg, formatSettings, deng->mutable_setting_values());
    }
    if (!next.random_engine && next.isDataLakeCatalogDatabase())
    {
        connections.createExternalDatabase(rg, next, deng);
        if (rg.nextSmallNumber() < 4)
        {
            generateSettingValues(rg, dataLakeCatalogSettings, deng->mutable_setting_values());
        }
    }
    const String dbkey = next.name;
    this->staged_databases[dbkey] = std::make_shared<SQLDatabase>(std::move(next));
}

void StatementGenerator::generateNextCreatePolicy(RandomGenerator & rg, const bool row, CreatePolicy * crp)
{
    SQLPolicy next;
    const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));
    const bool replace = !policies.empty() && rg.nextMediumNumber() < 16;

    next.is_row = row;
    /// ~50% of row policies are tagged for the oracle role so the row policy oracle has candidates to pick.
    next.targets_oracle_role = fc.allow_query_oracles && rg.nextBool();
    if (replace)
    {
        /// Let it mix row policies with masking policies
        next.name = rg.pickRandomly(this->policies);
    }
    else
    {
        next.name = rg.nextIdentifier("p", this->policy_counter, fc.allow_nasty_identifiers);
        ++this->policy_counter;
    }
    next.table_key = t.getBaseName();

    crp->set_create_opt(
        replace ? (rg.nextBool() ? CreateReplaceOption::CreateOrReplace : CreateReplaceOption::Replace) : CreateReplaceOption::Create);
    if (!replace && rg.nextSmallNumber() < 3)
    {
        crp->set_if_not_exists(true);
    }
    next.setName(crp->mutable_policy());
    t.setName(crp->mutable_target(), true);
    if (row && !fc.clusters.empty() && rg.nextSmallNumber() < 4)
    {
        /// No cluster support for masking policies
        next.cluster = rg.pickRandomly(fc.clusters);
        setClusterClause(rg, next.cluster, crp->mutable_cluster());
    }
    if (row)
    {
        CreateRowPolicy * r = crp->mutable_row();

        if (rg.nextSmallNumber() < 3)
        {
            r->set_is_restrictive(true);
        }
        r->set_for_select(rg.nextSmallNumber() < 3);
    }
    else
    {
        CreateMaskingPolicy * m = crp->mutable_masking();

        /// UPDATE clause
        generateUpdateSets(rg, t, m->mutable_first_update(), [&]() { return m->add_other_updates(); });
        /// PRIORITY ~40% of the time
        if (rg.nextSmallNumber() < 4)
        {
            m->set_priority(static_cast<int32_t>(rg.randomInt<uint32_t>(0, 100)));
        }
    }
    /// USING filter: present ~70% of the time; absent means allow/deny all rows.
    /// For oracle policies the filter is always present (oracle needs a predicate to test).
    if (next.targets_oracle_role || rg.nextSmallNumber() < 8)
    {
        generateUptDelWhere(rg, t, crp->mutable_where_expr()->mutable_expr()->mutable_expr());
        next.where_expr = crp->where_expr();
    }
    if (next.targets_oracle_role)
    {
        crp->mutable_role()->set_value(FuzzConfig::oracleRole);
    }
    this->staged_policies[next.name] = next;
}

}
