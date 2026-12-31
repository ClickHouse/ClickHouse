#include <Common/StringUtils.h>

#include <Client/BuzzHouse/Generator/SQLCatalog.h>
#include <Client/BuzzHouse/Generator/SQLFuncs.h>
#include <Client/BuzzHouse/Generator/SQLTypes.h>
#include <Client/BuzzHouse/Generator/StatementGenerator.h>

namespace BuzzHouse
{

String StatementGenerator::getNextAlias(RandomGenerator & rg)
{
    /// Most of the times, use a new alias
    const uint32_t noption = rg.nextMediumNumber();

    if (noption < 81)
    {
        const uint32_t alias_number = aliases_counter;
        ++aliases_counter;
        return "a" + std::to_string(alias_number);
    }
    return (noption < 91 ? "a" : "c") + std::to_string(rg.randomInt<uint32_t>(0, noption < 91 ? 2 : 3));
}

void StatementGenerator::addFieldAccess(RandomGenerator & rg, Expr * expr, const uint32_t nested_prob)
{
    if (rg.nextMediumNumber() < nested_prob)
    {
        const uint32_t nfields = std::max(std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 4)), UINT32_C(1));

        this->depth++;
        for (uint32_t i = 0; i < nfields; i++)
        {
            FieldAccess * fa = expr->add_fields();
            const uint32_t noption = rg.nextMediumNumber();

            if (noption < 41)
            {
                fa->set_array_index(rg.randomInt<int32_t>(-4, 4));
            }
            else if (noption < 71)
            {
                fa->set_tuple_index(rg.randomInt<int32_t>(-4, 4));
            }
            else if (this->depth >= this->fc.max_depth || noption < 81)
            {
                fa->mutable_array_key()->set_column(rg.nextJSONCol());
            }
            else
            {
                this->generateExpression(rg, fa->mutable_array_expr());
            }
        }
        this->depth--;
    }
}

void StatementGenerator::addColNestedAccess(RandomGenerator & rg, ExprColumn * expr, const uint32_t nested_prob)
{
    const String & last_col
        = expr->path().sub_cols_size() ? expr->path().sub_cols(expr->path().sub_cols_size() - 1).column() : expr->path().col().column();
    const bool has_nested = last_col == "keys" || last_col == "values" || last_col == "null" || startsWith(last_col, "size");

    if (!has_nested)
    {
        ColumnPath & cp = *expr->mutable_path();
        const uint32_t nsuboption = rg.nextLargeNumber();

        this->depth++;
        if (rg.nextMediumNumber() < nested_prob)
        {
            TypeName * tpn = nullptr;
            JSONColumns * subcols = expr->mutable_subcols();
            const uint32_t noption = rg.nextMediumNumber();
            const uint32_t nvalues = std::max(std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 3)), UINT32_C(1));

            for (uint32_t i = 0; i < nvalues; i++)
            {
                const uint32_t noption2 = rg.nextMediumNumber();
                JSONColumn * jcol = i == 0 ? subcols->mutable_jcol() : subcols->add_other_jcols();

                if (noption2 < 31)
                {
                    jcol->set_jcol(true);
                }
                else if (noption2 < 61)
                {
                    jcol->set_jarray(rg.randomInt<uint32_t>(0, 3));
                }
                else if (noption2 < 72)
                {
                    jcol->set_jcombined(true);
                }
                jcol->mutable_col()->set_column(rg.nextJSONCol());
            }
            if (noption < 4)
            {
                tpn = subcols->mutable_jcast();
            }
            else if (noption < 8)
            {
                tpn = subcols->mutable_jreinterpret();
            }
            if (tpn)
            {
                randomNextTypeWithMask(rg, fc.type_mask & ~allow_nested, tpn->mutable_type());
            }
        }
        if (rg.nextMediumNumber() < nested_prob)
        {
            randomNextTypeWithMask(rg, fc.type_mask & ~allow_nested, expr->mutable_dynamic_subtype()->mutable_type());
        }
        if (nsuboption < 6)
        {
            cp.add_sub_cols()->set_column("null");
        }
        else if (nsuboption < 11)
        {
            cp.add_sub_cols()->set_column("keys");
        }
        else if (nsuboption < 16)
        {
            cp.add_sub_cols()->set_column("values");
        }
        else if (nsuboption < 20)
        {
            cp.add_sub_cols()->set_column("size");
        }
        else if (nsuboption < 24)
        {
            cp.add_sub_cols()->set_column("size" + std::to_string(rg.randomInt<uint32_t>(0, 2)));
        }
        this->depth--;
    }
}

void StatementGenerator::addSargableColRef(RandomGenerator & rg, const SQLRelationCol & rel_col, Expr * expr)
{
    if (rg.nextMediumNumber() < 6)
    {
        /// Add non sargable reference
        SQLFuncCall * sfc = expr->mutable_comp_expr()->mutable_func_call();

        sfc->mutable_func()->set_catalog_func(rg.pickRandomly(this->one_arg_funcs).fname);
        expr = sfc->add_args()->mutable_expr();
    }
    ExprSchemaTableColumn * estc = expr->mutable_comp_expr()->mutable_expr_stc();
    ExprColumn * ecol = estc->mutable_col();

    if (!rel_col.rel_name.empty() && rg.nextMediumNumber() < 86)
    {
        estc->mutable_table()->set_value(rel_col.rel_name);
    }
    rel_col.AddRef(ecol);
    addFieldAccess(rg, expr, 6);
    addColNestedAccess(rg, ecol, 6);
}

void StatementGenerator::refColumn(RandomGenerator & rg, const GroupCol & gcol, Expr * expr)
{
    chassert(gcol.col.has_value() || gcol.gexpr);
    if (gcol.gexpr)
    {
        /// Use grouping column
        expr->CopyFrom(*(gcol.gexpr));
    }
    else
    {
        //// Otherwise reference the column
        addSargableColRef(rg, gcol.col.value(), expr);
    }
}

void StatementGenerator::generateLiteralValueInternal(RandomGenerator & rg, const bool complex, Expr * expr)
{
    const bool allow_floats
        = (this->next_type_mask & (allow_bfloat16 | allow_float32 | allow_float64)) != 0 && this->fc.fuzz_floating_points;
    uint32_t nested_prob = 0;
    LiteralValue * lv = expr->mutable_lit_val();

    litMask[static_cast<size_t>(LitOp::LitHugeInt)] = (this->next_type_mask & allow_int128) != 0;
    litMask[static_cast<size_t>(LitOp::LitUHugeInt)] = (this->next_type_mask & allow_int128) != 0;
    /// litMask[static_cast<size_t>(LitOp::LitInt)] = true;
    /// litMask[static_cast<size_t>(LitOp::LitUInt)] = true;
    litMask[static_cast<size_t>(LitOp::LitTime)] = (this->next_type_mask & allow_time) != 0;
    litMask[static_cast<size_t>(LitOp::LitDate)] = (this->next_type_mask & allow_dates) != 0;
    litMask[static_cast<size_t>(LitOp::LitDateTime)] = (this->next_type_mask & allow_datetimes) != 0;
    litMask[static_cast<size_t>(LitOp::LitDecimal)] = (this->next_type_mask & allow_decimals) != 0;
    litMask[static_cast<size_t>(LitOp::LitRandStr)] = complex && this->allow_not_deterministic;
    litMask[static_cast<size_t>(LitOp::LitUUID)] = (this->next_type_mask & allow_uuid) != 0;
    litMask[static_cast<size_t>(LitOp::LitIPv4)] = (this->next_type_mask & allow_ipv4) != 0;
    litMask[static_cast<size_t>(LitOp::LitIPv6)] = (this->next_type_mask & allow_ipv6) != 0;
    litMask[static_cast<size_t>(LitOp::LitGeo)] = (this->next_type_mask & allow_geo) != 0 && allow_floats;
    /// litMask[static_cast<size_t>(LitOp::LitStr)] = true;
    /// litMask[static_cast<size_t>(LitOp::LitSpecial)] = true;
    litMask[static_cast<size_t>(LitOp::LitJSON)] = (this->next_type_mask & allow_JSON) != 0;
    /// litMask[static_cast<size_t>(LitOp::LitNULLVal)] = true;
    /// litMask[static_cast<size_t>(LitOp::LitFraction)] = true;
    litGen.setEnabled(litMask);

    const LitOp lop = static_cast<LitOp>(litGen.nextOp()); /// drifts over time
    switch (lop)
    {
        case LitOp::LitHugeInt: {
            IntLiteral * il = lv->mutable_int_lit();
            HugeIntLiteral * huge = il->mutable_huge_lit();

            huge->set_upper(rg.nextRandomInt64());
            huge->set_lower(rg.nextRandomUInt64());
            if (complex && rg.nextSmallNumber() < 9)
            {
                static const std::vector<Integers> huge_types = {Integers::Int128, Integers::Int256, Integers::Int512};

                il->set_integers(rg.pickRandomly(huge_types));
            }
            if (il->has_integers() && il->integers() != Integers::Int128)
            {
                /// A 256-bit or 512-bit cast gets the full range of the type
                huge->set_mid_upper(rg.nextRandomUInt64());
                huge->set_mid_lower(rg.nextRandomUInt64());
                if (il->integers() == Integers::Int512)
                {
                    for (int i = 0; i < 4; i++)
                    {
                        huge->add_high(rg.nextRandomUInt64());
                    }
                }
            }
        }
        break;
        case LitOp::LitUHugeInt: {
            IntLiteral * il = lv->mutable_int_lit();
            UHugeIntLiteral * uhuge = il->mutable_uhuge_lit();

            uhuge->set_upper(rg.nextRandomUInt64());
            uhuge->set_lower(rg.nextRandomUInt64());
            if (complex && rg.nextSmallNumber() < 9)
            {
                static const std::vector<Integers> uhuge_types = {Integers::UInt128, Integers::UInt256, Integers::UInt512};

                il->set_integers(rg.pickRandomly(uhuge_types));
            }
            if (il->has_integers() && il->integers() != Integers::UInt128)
            {
                /// A 256-bit or 512-bit cast gets the full range of the type
                uhuge->set_mid_upper(rg.nextRandomUInt64());
                uhuge->set_mid_lower(rg.nextRandomUInt64());
                if (il->integers() == Integers::UInt512)
                {
                    for (int i = 0; i < 4; i++)
                    {
                        uhuge->add_high(rg.nextRandomUInt64());
                    }
                }
            }
        }
        break;
        case LitOp::LitInt: {
            IntLiteral * il = lv->mutable_int_lit();

            il->set_int_lit(rg.nextRandomInt64());
            if (complex && rg.nextSmallNumber() < 9)
            {
                std::uniform_int_distribution<uint32_t> integers_range(
                    static_cast<uint32_t>(Integers::Int8), static_cast<uint32_t>(Integers::Int));

                il->set_integers(rg.nextLargeNumber() < 8 ? Integers::Int512 : static_cast<Integers>(integers_range(rg.generator)));
            }
        }
        break;
        case LitOp::LitUInt: {
            IntLiteral * il = lv->mutable_int_lit();

            il->set_uint_lit(rg.nextRandomUInt64());
            if (complex && rg.nextSmallNumber() < 9)
            {
                std::uniform_int_distribution<uint32_t> integers_range(1, static_cast<uint32_t>(Integers::UInt256));

                il->set_integers(rg.nextLargeNumber() < 8 ? Integers::UInt512 : static_cast<Integers>(integers_range(rg.generator)));
            }
        }
        break;
        case LitOp::LitTime:
        case LitOp::LitDate:
        case LitOp::LitDateTime: {
            constexpr uint64_t all_types = std::numeric_limits<uint32_t>::max();
            const auto tp = lop == LitOp::LitTime
                ? randomTimeType(rg, all_types, nullptr)
                : (lop == LitOp::LitDate ? std::get<0>(randomDateType(rg, all_types)) : randomDateTimeType(rg, all_types, nullptr));
            const bool prev_allow_not_deterministic = this->allow_not_deterministic;

            this->allow_not_deterministic &= complex;
            lv->set_no_quote_str(tp->appendRandomRawValue(rg, *this));
            this->allow_not_deterministic = prev_allow_not_deterministic;
        }
        break;
        case LitOp::LitDecimal: {
            const auto tp_base = randomDecimalType(rg, std::numeric_limits<uint32_t>::max(), nullptr);
            const DecimalType * tp = static_cast<const DecimalType *>(tp_base.get());

            lv->set_no_quote_str(DecimalType::appendDecimalValue(rg, complex && rg.nextSmallNumber() < 9, tp));
        }
        break;
        case LitOp::LitRandStr: {
            static const DB::Strings sfuncs = {"randomString", "randomFixedString", "randomPrintableASCII", "randomStringUTF8"};

            lv->set_no_quote_str(fmt::format("{}({})", rg.pickRandomly(sfuncs), rg.nextStrlen()));
        }
        break;
        case LitOp::LitUUID: lv->set_no_quote_str(fmt::format("'{}'{}", rg.nextUUID(), complex ? "::UUID" : "")); break;
        case LitOp::LitIPv4: lv->set_no_quote_str(fmt::format("'{}'{}", rg.nextIPv4(), complex ? "::IPv4" : "")); break;
        case LitOp::LitIPv6: lv->set_no_quote_str(fmt::format("'{}'{}", rg.nextIPv6(), complex ? "::IPv6" : "")); break;
        case LitOp::LitGeo: {
            std::uniform_int_distribution<uint32_t> geo_range(1, static_cast<uint32_t>(GeoTypes_MAX));
            const GeoTypes gt = static_cast<GeoTypes>(geo_range(rg.generator));

            lv->set_no_quote_str(fmt::format("'{}'{}{}", strAppendGeoValue(rg, gt), complex ? "::" : "", complex ? GeoTypes_Name(gt) : ""));
        }
        break;
        case LitOp::LitStr: lv->set_no_quote_str(rg.nextString("'", true, rg.nextStrlen())); break;
        case LitOp::LitSpecial: {
            SpecialVal * val = lv->mutable_special_val();
            std::uniform_int_distribution<uint32_t> special_range(1, static_cast<uint32_t>(SpecialVal::SpecialValEnum_MAX));
            const SpecialVal_SpecialValEnum sval = static_cast<SpecialVal_SpecialValEnum>(special_range(rg.generator));

            /// Can't use `*` on query oracles
            val->set_val(
                (sval != SpecialVal_SpecialValEnum_VAL_STAR || this->allow_not_deterministic
                 || this->levels[this->current_level].inside_aggregate)
                    ? sval
                    : SpecialVal_SpecialValEnum_VAL_NULL);
            val->set_paren(complex && rg.nextBool());
            nested_prob = 3;
        }
        break;
        case LitOp::LitJSON: {
            std::uniform_int_distribution<int> jrange(1, 10);

            lv->set_no_quote_str(
                fmt::format(
                    "'{}'{}",
                    strBuildJSON(rg, jrange(rg.generator), jrange(rg.generator), this->fc.fuzz_floating_points),
                    complex ? "::JSON" : ""));
        }
        break;
        case LitOp::LitNULLVal: lv->mutable_special_val()->set_val(SpecialVal_SpecialValEnum::SpecialVal_SpecialValEnum_VAL_NULL); break;
        case LitOp::LitFraction: {
            std::uniform_int_distribution<uint32_t> frange(1, 999);

            lv->set_no_quote_str(fmt::format("0.{}", frange(rg.generator)));
        }
        break;
    }
    addFieldAccess(rg, expr, nested_prob);
}

void StatementGenerator::generateLiteralValue(RandomGenerator & rg, const bool complex, Expr * expr)
{
    const uint32_t nopt = rg.nextMediumNumber();

    const bool can_nest = this->depth < this->fc.max_depth;

    /// The elements recurse into this function, so nesting is bounded by depth and width
    if (nopt < 15 && can_nest && ((this->next_type_mask & allow_array) != 0 || (complex && ((this->next_type_mask & allow_tuple) != 0))))
    {
        /// Generate a few arrays/tuples with literal values
        ExprList * elist = ((this->next_type_mask & allow_tuple) == 0 || !complex || rg.nextBool())
            ? expr->mutable_comp_expr()->mutable_array()
            : expr->mutable_comp_expr()->mutable_tuple();
        const uint32_t nvalues = std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 8));

        this->depth++;
        for (uint32_t i = 0; i < nvalues; i++)
        {
            this->generateLiteralValue(rg, complex, i == 0 ? elist->mutable_expr() : elist->add_extra_exprs());
            this->width++;
        }
        this->width -= nvalues;
        this->depth--;
    }
    else if (nopt < 20 && can_nest && complex && (this->next_type_mask & allow_map) != 0)
    {
        /// Generate a few map key/value pairs
        const uint32_t nvalues = std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 4));
        SQLFuncCall * fcall = expr->mutable_comp_expr()->mutable_func_call();

        fcall->mutable_func()->set_catalog_func("map");
        this->depth++;
        for (uint32_t i = 0; i < nvalues; i++)
        {
            this->generateLiteralValue(rg, complex, fcall->add_args()->mutable_expr());
            this->generateLiteralValue(rg, complex, fcall->add_args()->mutable_expr());
            this->width++;
        }
        this->width -= nvalues;
        this->depth--;
    }
    else
    {
        this->generateLiteralValueInternal(rg, complex, expr);
    }
}

void StatementGenerator::generateColRef(RandomGenerator & rg, Expr * expr)
{
    std::vector<GroupCol> available_cols;

    if ((this->levels[this->current_level].gcols.empty() && !this->levels[this->current_level].global_aggregate)
        || this->levels[this->current_level].inside_aggregate)
    {
        for (const auto & entry : this->levels[this->current_level].rels)
        {
            for (const auto & col : entry.cols)
            {
                available_cols.emplace_back(GroupCol(col, nullptr));
            }
        }
    }
    else if (!this->levels[this->current_level].gcols.empty())
    {
        for (const auto & entry : this->levels[this->current_level].gcols)
        {
            available_cols.push_back(entry);
        }
    }

    if (available_cols.empty())
    {
        this->generateLiteralValue(rg, true, expr);
    }
    else
    {
        refColumn(rg, rg.pickRandomly(available_cols), expr);
    }
}

void StatementGenerator::generateSubquery(RandomGenerator & rg, ExplainQuery * eq)
{
    this->current_level++;
    if (rg.nextMediumNumber() < 6)
    {
        prepareNextExplain(rg, eq);
    }
    else
    {
        this->levels[this->current_level] = QueryLevel(this->current_level);

        /// When running oracles with global aggregates, a correlated column can give false positives
        if ((this->allow_not_deterministic || !this->levels[this->current_level - 1].global_aggregate) && rg.nextBool())
        {
            /// Make the subquery correlated
            for (const auto & rel : this->levels[this->current_level - 1].rels)
            {
                this->levels[this->current_level].rels.push_back(rel);
            }
            if (rg.nextBool())
            {
                for (const auto & gcol : this->levels[this->current_level - 1].gcols)
                {
                    this->levels[this->current_level].gcols.push_back(gcol);
                }
            }
        }
        this->generateSelect(
            rg,
            true,
            false,
            1,
            std::numeric_limits<uint32_t>::max(),
            std::nullopt,
            eq->mutable_inner_query()->mutable_select()->mutable_sel());
    }
    this->current_level--;
}

void StatementGenerator::generateLikeExpr(RandomGenerator & rg, Expr * expr)
{
    if (rg.nextBool())
    {
        String buf;
        std::uniform_int_distribution<uint32_t> count_dist(1, 5);
        const uint32_t count = count_dist(rg.generator);

        for (uint32_t i = 0; i < count; i++)
        {
            const uint32_t nopt = rg.nextSmallNumber();

            if (nopt < 3)
            {
                buf += "%";
            }
            else if (nopt < 5)
            {
                buf += "_";
            }
            else if (nopt < 7)
            {
                /// `SIMILAR TO` metacharacters, plus characters it keeps literal
                static const std::vector<String> similarMeta
                    = {"|", "*", "+", "?", "{2}", "{1,3}", "{2,}", "(", ")", "(a|b)", "[a-z]", "[^0-9]", "[[:alpha:]]", "[]",
                       "\\%", "\\_", "\\", "#%", ".", "^", "$"};

                buf += rg.pickRandomly(similarMeta);
            }
            else
            {
                buf += rg.nextTokenString();
            }
        }
        expr->mutable_lit_val()->set_string_lit(std::move(buf));
    }
    else
    {
        this->generateExpression(rg, expr);
    }
}

String StatementGenerator::generateLikeEscape(RandomGenerator & rg)
{
    /// Quoted `ESCAPE` literals, a few of them invalid (empty, multi-char, non-ASCII)
    static const std::vector<String> escapes
        = {"'#'", "'!'", "'\\\\'", "'%'", "'_'", "'|'", "'['", "''''", "'$'", "'a'", "''", "'ab'", "'é'"};

    return rg.pickRandomly(escapes);
}

Expr * StatementGenerator::generatePartialSearchExpr(RandomGenerator & rg, Expr * expr) const
{
    /// Use search functions more often
    SQLFuncCall * sfc = expr->mutable_comp_expr()->mutable_func_call();
    static const std::vector<std::string> searchFuncs
        = {"endsWith",
           "has",
           "notHas",
           "hasToken",
           "hasTokenOrNull",
           "hasTokenCaseInsensitive",
           "hasTokenCaseInsensitiveOrNull",
           "hasPhrase",
           "matchPhrase",
           "mapContains",
           "match",
           "hasAllTokens",
           "hasAnyTokens",
           "startsWith"};
    const auto & nfunc = rg.pickRandomly(searchFuncs);
    const bool is_phrase = nfunc == "hasPhrase" || nfunc == "matchPhrase";
    const bool is_multi_token = nfunc == "hasAnyTokens" || nfunc == "hasAllTokens";

    sfc->mutable_func()->set_catalog_func(nfunc);
    Expr * res = sfc->add_args()->mutable_expr();
    Expr * expr2 = sfc->add_args()->mutable_expr();
    if (is_multi_token && rg.nextBool())
    {
        ExprList * elist = expr2->mutable_comp_expr()->mutable_array();
        const uint32_t nvalues = std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 5)) + 1;

        for (uint32_t i = 0; i < nvalues; i++)
        {
            Expr * next = i == 0 ? elist->mutable_expr() : elist->add_extra_exprs();
            next->mutable_lit_val()->set_string_lit(rg.nextTokenString());
        }
    }
    else if (is_phrase)
    {
        /// Several tokens, otherwise the phrase degenerates into a single-token search.
        String buf = rg.nextTokenString();

        for (uint32_t i = 0, nextra = rg.randomInt<uint32_t>(1, 2); i < nextra; i++)
        {
            buf += " " + rg.nextTokenString();
        }
        expr2->mutable_lit_val()->set_string_lit(std::move(buf));
    }
    else
    {
        expr2->mutable_lit_val()->set_string_lit(rg.nextTokenString());
    }
    /// The optional tokenizer argument defaults to `splitByNonAlpha`. One that disagrees with the
    /// index's makes the index unusable for the predicate, and `hasPhrase` rejects some outright.
    if ((is_phrase || is_multi_token) && rg.nextSmallNumber() < 4)
    {
        static const DB::Strings tokenizerVals
            = {"splitByNonAlpha", "splitByString", "ngrams", "array", "keyword", "sparseGrams", "asciiCJK", "unicodeWord"};

        sfc->add_args()->mutable_expr()->mutable_lit_val()->set_string_lit(
            rg.pickRandomly(this->fc.tokenizers.empty() ? tokenizerVals : this->fc.tokenizers));
    }
    return res;
}

void StatementGenerator::generateExprIn(RandomGenerator & rg, const bool allow_empty, ExprInType * expr)
{
    const uint32_t nopt = rg.nextMediumNumber();

    if (allow_empty && nopt < 4)
    {
        expr->set_empty_list(rg.nextBool());
    }
    else if (allow_empty && nopt < 21 && this->allow_not_deterministic && collectionHas<SQLTable>(attached_tables))
    {
        const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(attached_tables));

        t.setName(expr->mutable_tbl(), false);
    }
    else if (nopt < 41 && this->allow_subqueries)
    {
        this->generateSubquery(rg, expr->mutable_sel());
    }
    else if (nopt < 81)
    {
        ExprList * elist2 = rg.nextBool() ? expr->mutable_tuple() : expr->mutable_array();
        const uint32_t nclauses = std::min(remainingWidth(), rg.randomInt<uint32_t>(1, 4));

        for (uint32_t i = 0; i < nclauses; i++)
        {
            this->generateExpression(rg, i == 0 ? elist2->mutable_expr() : elist2->add_extra_exprs());
        }
    }
    else
    {
        this->generateExpression(rg, expr->mutable_single_expr());
    }
}

void StatementGenerator::generatePredicate(RandomGenerator & rg, Expr * expr)
{
    if (this->fc.max_depth <= this->depth)
    {
        /// In the worst case, not a single option can be picked
        this->generateLiteralValue(rg, true, expr);
        return;
    }

    /// predMask[static_cast<size_t>(PredOp::UnaryExpr)] = true;
    predMask[static_cast<size_t>(PredOp::BinaryExpr)] = this->fc.max_width > (this->width + 1);
    predMask[static_cast<size_t>(PredOp::BetweenExpr)] = this->fc.max_width > (this->width + 2);
    predMask[static_cast<size_t>(PredOp::InExpr)] = this->fc.max_width > this->width;
    predMask[static_cast<size_t>(PredOp::AnyExpr)] = this->fc.max_width > (this->width + 1) && this->allow_subqueries;
    /// predMask[static_cast<size_t>(PredOp::IsTruthExpr)] = true;
    predMask[static_cast<size_t>(PredOp::ExistsExpr)] = this->allow_subqueries;
    /// predMask[static_cast<size_t>(PredOp::LikeExpr)] = true;
    /// predMask[static_cast<size_t>(PredOp::SearchExpr)] = true;
    /// predMask[static_cast<size_t>(PredOp::OtherExpr)] = true;
    predGen.setEnabled(predMask);

    switch (static_cast<PredOp>(predGen.nextOp())) /// drifts over time
    {
        case PredOp::UnaryExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            UnaryExpr * unexp = cexpr->mutable_unary_expr();

            unexp->set_paren(rg.nextMediumNumber() < 96);
            unexp->set_unary_op(UnaryOperator::UNOP_NOT);
            this->depth++;
            if (rg.nextSmallNumber() < 5)
            {
                this->generatePredicate(rg, unexp->mutable_expr());
            }
            else
            {
                this->generateExpression(rg, unexp->mutable_expr());
            }
            this->depth--;
        }
        break;
        case PredOp::BinaryExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            BinaryExpr * bexpr = cexpr->mutable_binary_expr();

            if (rg.nextSmallNumber() < 3)
            {
                /// Deliberately emit a comparison predicate against an arbitrary right-hand expression,
                /// `IS [NOT] DISTINCT FROM` included
                bexpr->set_op(
                    rg.nextSmallNumber() < 9
                        ? randomComparison(rg)
                        : (rg.nextBool() ? BinaryOperator::BINOP_IS_DISTINCT_FROM : BinaryOperator::BINOP_IS_NOT_DISTINCT_FROM));
            }
            else
            {
                const bool limited = rg.nextBool();
                std::uniform_int_distribution<uint32_t> op_range(
                    limited ? static_cast<uint32_t>(BinaryOperator::BINOP_AND) : 1,
                    static_cast<uint32_t>(limited ? BinaryOperator::BINOP_OR : BinaryOperator_MAX));

                bexpr->set_op(static_cast<BinaryOperator>(op_range(rg.generator)));
            }
            this->depth++;
            this->generateExpression(rg, bexpr->mutable_lhs());
            this->width++;
            this->generateExpression(rg, bexpr->mutable_rhs());
            this->width--;
            this->depth--;
        }
        break;
        case PredOp::BetweenExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprBetween * bexpr = cexpr->mutable_expr_between();

            bexpr->set_paren(rg.nextMediumNumber() < 96);
            bexpr->set_not_(rg.nextBool());
            this->depth++;
            this->generateExpression(rg, bexpr->mutable_expr1());
            this->width++;
            this->generateExpression(rg, bexpr->mutable_expr2());
            this->width++;
            this->generateExpression(rg, bexpr->mutable_expr3());
            this->width -= 2;
            this->depth--;
        }
        break;
        case PredOp::InExpr: {
            const uint32_t nclauses = std::min(remainingWidth(), rg.randomInt<uint32_t>(1, 4));
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprIn * ein = cexpr->mutable_expr_in();
            ExprList * elist = ein->mutable_expr();

            ein->set_not_(rg.nextBool());
            ein->set_global(rg.nextBool());

            this->depth++;
            for (uint32_t i = 0; i < nclauses; i++)
            {
                this->generateExpression(rg, i == 0 ? elist->mutable_expr() : elist->add_extra_exprs());
            }
            /// An empty set on the right requires a single expression on the left,
            /// otherwise the tuple sizes don't match
            generateExprIn(rg, nclauses == 1, ein->mutable_in_type());
            this->depth--;
        }
        break;
        case PredOp::AnyExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprAny * eany = cexpr->mutable_expr_any();
            /// The comparisons allowed before ANY/ALL/SOME, `IS [NOT] DISTINCT FROM` only before an array of SOME/ALL
            static const auto any_ops
                = {BinaryOperator::BINOP_LE,
                   BinaryOperator::BINOP_LEQ,
                   BinaryOperator::BINOP_GR,
                   BinaryOperator::BINOP_GREQ,
                   BinaryOperator::BINOP_EQ,
                   BinaryOperator::BINOP_NOTEQ};

            eany->set_op(
                rg.nextMediumNumber() < 96
                    ? rg.pickRandomly(any_ops)
                    : (rg.nextBool() ? BinaryOperator::BINOP_IS_DISTINCT_FROM : BinaryOperator::BINOP_IS_NOT_DISTINCT_FROM));
            eany->set_anyall(static_cast<ExprAny::AnyAllSome>(rg.randomInt<uint32_t>(1, static_cast<uint32_t>(ExprAny::AnyAllSome_MAX))));
            this->depth++;
            this->generateExpression(rg, eany->mutable_expr());
            this->width++;
            /// ANY/ALL/SOME don't accept an empty set
            generateExprIn(rg, false, eany->mutable_in_type());
            this->width--;
            this->depth--;
        }
        break;
        case PredOp::IsTruthExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprTruthTests * enull = cexpr->mutable_expr_truth_tests();

            enull->set_not_(rg.nextBool());
            if (rg.nextSmallNumber() < 3)
                enull->set_truth_value(static_cast<ExprTruthTests_TruthValueTest>(rg.nextSmallNumber() % 4));
            this->depth++;
            this->generateExpression(rg, enull->mutable_expr());
            this->depth--;
        }
        break;
        case PredOp::ExistsExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprExists * exists = cexpr->mutable_expr_exists();

            exists->set_not_(rg.nextBool());
            this->depth++;
            generateSubquery(rg, exists->mutable_select());
            this->depth--;
        }
        break;
        case PredOp::LikeExpr: {
            ComplicatedExpr * cexpr = expr->mutable_comp_expr();
            ExprLike * elike = cexpr->mutable_expr_like();
            std::uniform_int_distribution<uint32_t> like_range(1, static_cast<uint32_t>(ExprLike::PossibleKeywords_MAX));

            elike->set_keyword(static_cast<ExprLike_PossibleKeywords>(like_range(rg.generator)));
            elike->set_not_(rg.nextBool());
            if (rg.nextSmallNumber() < 3)
            {
                elike->set_escape(generateLikeEscape(rg));
            }
            this->depth++;
            this->generateExpression(rg, elike->mutable_expr1());
            this->width++;
            this->generateLikeExpr(rg, elike->mutable_expr2());
            this->width--;
            this->depth--;
        }
        break;
        case PredOp::SearchExpr:
            /// Use search functions more often
            this->depth++;
            this->generateExpression(rg, generatePartialSearchExpr(rg, expr));
            this->depth--;
            break;
        case PredOp::OtherExpr:
            this->depth++;
            this->generateExpression(rg, expr);
            this->depth--;
            break;
    }
    addFieldAccess(rg, expr, 0);
}

void StatementGenerator::generateLambdaCall(RandomGenerator & rg, const uint32_t nparams, LambdaExpr * lexpr)
{
    lexpr->set_paren(rg.nextMediumNumber() < (nparams == 1 ? 51 : 91));
    withoutOuterScope(
        [&]()
        {
            this->levels[this->current_level] = QueryLevel(this->current_level);
            if (nparams > 0)
            {
                SQLRelation rel("");

                for (uint32_t i = 0; i < nparams; i++)
                {
                    const String buf = "p" + std::to_string(i);
                    lexpr->add_args()->set_column(buf);
                    rel.cols.emplace_back(SQLRelationCol("", {buf}));
                }
                this->levels[this->current_level].rels.emplace_back(rel);
            }
            this->generateExpression(rg, lexpr->mutable_expr());
        });
}

/// A random function of `funcs` satisfying `pred`, nullptr if there is none
template <typename Pred>
static const CHFunction * pickFunc(RandomGenerator & rg, const std::vector<CHFunction> & funcs, const Pred & pred)
{
    std::vector<std::reference_wrapper<const CHFunction>> candidates;

    std::copy_if(funcs.begin(), funcs.end(), std::back_inserter(candidates), pred);
    return candidates.empty() ? nullptr : &rg.pickRandomly(candidates).get();
}

/// The function composition operator `f | g`: the first stage takes `nparams` arguments, each next one the result before it
void StatementGenerator::generateFuncComposition(RandomGenerator & rg, const uint32_t nparams, FuncComposition * comp)
{
    const uint32_t nstages = rg.randomInt<uint32_t>(1, 3);

    for (uint32_t i = 0; i < nstages; i++)
    {
        const uint32_t arity = i == 0 ? nparams : 1;
        /// A function name composes only if its number of arguments is fixed
        const auto name_filter
            = [arity](const CHFunction & f) { return f.lambda_kind == LambdaKind::None && f.min_args == arity && f.max_args == arity; };
        const auto call_filter
            = [arity](const CHFunction & f) { return f.lambda_kind == LambdaKind::None && f.min_args <= arity + 1 && arity <= f.max_args; };
        ComposeStage * stage = comp->add_stages();
        const uint32_t nopt = rg.nextSmallNumber();

        if (arity == 1 && nopt < 2)
        {
            /// Leave the stage empty for the identity placeholder `_`
        }
        else if (const CHFunction * named = nopt < 5 ? pickFunc(rg, det_funcs, name_filter) : nullptr)
        {
            stage->set_func_name(named->fname);
        }
        else if (const CHFunction * called = nopt < 8 ? pickFunc(rg, det_funcs, call_filter) : nullptr)
        {
            const CHFunction & func = *called;
            PlaceholderCall * call = stage->mutable_call();
            const bool positional = rg.nextBool();
            DB::Strings args;

            for (uint32_t j = 1; j <= arity; j++)
            {
                args.emplace_back(positional ? ("_" + std::to_string(j)) : "_");
            }
            if (positional)
            {
                std::shuffle(args.begin(), args.end(), rg.generator);
            }
            /// A constant argument next to the placeholders, required when the function takes one more
            if (func.max_args > arity && (func.min_args > arity || rg.nextBool()))
            {
                args.insert(args.begin() + rg.randomInt<uint32_t>(0, arity), std::to_string(rg.randomInt<int32_t>(-10, 10)));
            }
            call->set_func(func.fname);
            for (const auto & arg : args)
            {
                call->add_args(arg);
            }
        }
        else
        {
            generateLambdaCall(rg, arity, stage->mutable_lambda());
        }
    }
}

void StatementGenerator::generateFuncCall(RandomGenerator & rg, const bool allow_funcs, const bool allow_aggr, SQLFuncCall * func_call)
{
    const bool nallow_funcs = allow_funcs && (!allow_aggr || rg.nextSmallNumber() < (this->inside_projection ? 3 : 7));
    uint32_t generated_params = 0;
    bool has_lambda = false;
    uint32_t min_args = 0;
    uint32_t max_args = 0;
    const uint32_t avail_width = remainingWidth();
    /// Sometimes the non-deterministic functions, rarely the common ones, otherwise the deterministic ones
    const auto func_source = [&]() -> const std::vector<CHFunction> &
    {
        return this->allow_not_deterministic && !nondet_funcs.empty() && rg.nextSmallNumber() < 4
            ? this->nondet_funcs
            : (rg.nextMediumNumber() < 10 && !common_funcs.empty() ? this->common_funcs : this->det_funcs);
    };

    chassert(nallow_funcs || allow_aggr);
    if (allow_aggr && (!nallow_funcs || rg.nextSmallNumber() < 7))
    {
        /// Aggregate
        const CHAggregate & agg = rg.pickRandomly(
            this->allow_not_deterministic && !nondet_aggrs.empty() && rg.nextSmallNumber() < 4 ? this->nondet_aggrs : this->det_aggrs);
        const uint32_t ncombinators = rg.nextSmallNumber() < 4 ? std::min(avail_width, rg.randomInt<uint32_t>(1, 3)) : 0;
        const bool prev_inside_aggregate = this->levels[this->current_level].inside_aggregate;
        const bool prev_allow_window_funcs = this->levels[this->current_level].allow_window_funcs;
        std::uniform_int_distribution<uint32_t> comb_range(
            1, static_cast<uint32_t>(this->allow_not_deterministic ? SQLFuncCall::AggregateCombinator_MAX : SQLFuncCall::Tuple));
        uint32_t min_params = 0;
        uint32_t max_params = 0;

        if (rg.nextLargeNumber() < 21)
        {
            /// Go random
            min_params = rg.randomInt<uint32_t>(0, 3);
            max_params = std::min(avail_width, min_params + rg.randomInt<uint32_t>(0, 3));
            min_args = rg.randomInt<uint32_t>(0, 3);
            max_args = std::min(avail_width, min_args + rg.randomInt<uint32_t>(0, 3));
        }
        else
        {
            min_params = agg.min_params;
            const uint32_t max_possible_params = std::min(agg.max_params, UINT32_C(5));
            max_params = std::min(avail_width, max_possible_params);
            min_args = agg.min_args;
            const uint32_t max_possible_args = std::min(agg.max_args, UINT32_C(5));
            max_args = std::min(avail_width, max_possible_args);
        }
        /// Most of the times disallow nested aggregates, and window functions inside aggregates
        this->levels[this->current_level].inside_aggregate = rg.nextSmallNumber() < 9;
        this->levels[this->current_level].allow_window_funcs = rg.nextSmallNumber() < 3;
        if (agg.fname == "estimateCompressionRatio" && rg.nextSmallNumber() < 9)
        {
            func_call->add_params()->mutable_lit_val()->set_no_quote_str("'" + generateNextCodecString(rg, true) + "'");
            if (rg.nextBool())
            {
                func_call->add_params()->mutable_lit_val()->set_no_quote_str(
                    rg.nextSmallNumber() < 3 ? std::to_string(rg.nextRandomUInt64()) : rg.pickRandomly(blockSizes));
            }
        }
        else
        {
            generated_params += generateArgList(rg, min_params, max_params, [&]() { return func_call->add_params(); });
            /// Parameters are mostly sizes, levels and counts, so sometimes make one a big integer, often a boundary one
            if (func_call->params_size() > 0 && rg.nextSmallNumber() < 3)
            {
                Expr * param = func_call->mutable_params(rg.randomInt<int>(0, func_call->params_size() - 1));

                param->Clear();
                param->mutable_lit_val()->mutable_int_lit()->set_uint_lit(rg.nextRandomUInt64());
            }
        }
        generated_params += generateArgList(rg, min_args, max_args, [&]() { return func_call->add_args()->mutable_expr(); });

        /// -Tuple must be applied before any combinator that appends a scalar argument: only
        /// <base>TupleIf is supported (not <base>IfTuple), and -Tuple wraps every existing
        /// argument in tuple(...), which would corrupt an already-appended condition/key.
        constexpr uint32_t scalar_tail_combinators
            = (1u << static_cast<uint32_t>(SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_If))
            | (1u << static_cast<uint32_t>(SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_ArgMin))
            | (1u << static_cast<uint32_t>(SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_ArgMax));
        uint32_t used_comb_mask = 0;
        for (uint32_t i = 0; i < ncombinators; i++)
        {
            const SQLFuncCall_AggregateCombinator comb = static_cast<SQLFuncCall_AggregateCombinator>(comb_range(rg.generator));
            const uint32_t comb_bit = 1u << static_cast<uint32_t>(comb);

            if (used_comb_mask & comb_bit)
            {
                continue;
            }
            used_comb_mask |= comb_bit;
            switch (comb)
            {
                case SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_If:
                    if (rg.nextSmallNumber() < 9)
                    {
                        this->generatePredicate(rg, func_call->add_args()->mutable_expr());
                    }
                    else
                    {
                        this->generateExpression(rg, func_call->add_args()->mutable_expr());
                    }
                    this->width++;
                    generated_params++;
                    break;
                case SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_ArgMin:
                case SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_ArgMax:
                    this->generateExpression(rg, func_call->add_args()->mutable_expr());
                    this->width++;
                    generated_params++;
                    break;
                case SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_Resample:
                    this->generateExpression(rg, func_call->add_params());
                    this->width++;
                    this->generateExpression(rg, func_call->add_params());
                    this->width++;
                    this->generateExpression(rg, func_call->add_params());
                    this->width++;
                    this->generateExpression(rg, func_call->add_args()->mutable_expr());
                    this->width++;
                    generated_params += 4;
                    break;
                case SQLFuncCall_AggregateCombinator::SQLFuncCall_AggregateCombinator_Tuple:
                    /// -Tuple needs at least one argument (each must be a Tuple of the same size).
                    /// A zero-arg base aggregate like count would emit an invalid countTuple(), so skip it.
                    /// It must also come before If/ArgMin/ArgMax: only <base>TupleIf is supported, not
                    /// <base>IfTuple, and wrapping their scalar tail would emit e.g. sumIfTuple(tuple(x), tuple(cond)).
                    if (func_call->args_size() == 0 || (used_comb_mask & scalar_tail_combinators))
                    {
                        continue;
                    }
                    /// The combinator requires every argument to be a Tuple of the same size, so most
                    /// of the times wrap each argument in a 1-element tuple to make the call valid.
                    if (rg.nextSmallNumber() < 9)
                    {
                        for (int j = 0; j < func_call->args_size(); j++)
                        {
                            SQLFuncArg & arg = *func_call->mutable_args(j);

                            if (arg.has_expr())
                            {
                                Expr prev;

                                prev.Swap(arg.mutable_expr());
                                SQLFuncCall * tup = arg.mutable_expr()->mutable_comp_expr()->mutable_func_call();
                                tup->mutable_func()->set_catalog_func("tuple");
                                tup->add_args()->mutable_expr()->Swap(&prev);
                            }
                        }
                    }
                    break;
                default: break;
            }
            func_call->add_combinators(comb);
        }
        this->levels[this->current_level].inside_aggregate = prev_inside_aggregate;
        this->levels[this->current_level].allow_window_funcs = prev_allow_window_funcs;

        func_call->set_distinct(func_call->args_size() > 0 && rg.nextSmallNumber() < 4);
        if (agg.support_nulls_clause && rg.nextSmallNumber() < 7)
        {
            func_call->set_fnulls(rg.nextBool() ? FuncNulls::NRESPECT : FuncNulls::NIGNORE);
        }
        func_call->mutable_func()->set_catalog_func(agg.fname);
    }
    else
    {
        /// Function
        SQLFuncName * sfn = func_call->mutable_func();

        if (!this->functions.empty() && this->peer_query != PeerQuery::ClickHouseOnly && this->allow_not_deterministic
            && rg.nextSmallNumber() < 3)
        {
            /// Use a function from the user
            const SQLFunction & func = rg.pickValueRandomlyFromMap(this->functions);

            min_args = max_args = (rg.nextLargeNumber() < 21 ? rg.randomInt<uint32_t>(0, 3) : func.nargs);
            func.setName(sfn->mutable_function());
        }
        else
        {
            /// Use a default catalog function
            const CHFunction & func = rg.pickRandomly(func_source());

            has_lambda = func.lambda_kind == LambdaKind::Required || (func.lambda_kind == LambdaKind::Optional && rg.nextBool());
            if (rg.nextLargeNumber() < 21)
            {
                /// Go random
                min_args = rg.randomInt<uint32_t>(0, 3);
                max_args = std::min(avail_width, min_args + rg.randomInt<uint32_t>(0, 3));
            }
            else
            {
                min_args = func.min_args;
                const uint32_t max_possible_args = std::min(func.max_args, UINT32_C(5));
                max_args = std::min(avail_width, max_possible_args);
                if (has_lambda && func.lambda_kind == LambdaKind::Required && min_args > 0)
                    min_args--;
                if (has_lambda && max_args > 0)
                    max_args--;
            }
            sfn->set_catalog_func(func.fname);
        }

        const uint32_t nfunc_args
            = (max_args > 0 && max_args >= min_args) ? std::uniform_int_distribution<uint32_t>(min_args, max_args)(rg.generator) : min_args;

        if (has_lambda)
        {
            const uint32_t lambda_arity = std::max(nfunc_args, UINT32_C(1));
            const auto arity_filter = [lambda_arity](const CHFunction & f)
            { return f.lambda_kind == LambdaKind::None && f.min_args <= lambda_arity && lambda_arity <= f.max_args; };

            if (rg.nextSmallNumber() < 3)
            {
                generateFuncComposition(rg, lambda_arity, func_call->add_args()->mutable_composition());
            }
            else if (const CHFunction * named = rg.nextBool() ? pickFunc(rg, func_source(), arity_filter) : nullptr)
            {
                func_call->add_args()->set_func_name(named->fname);
            }
            else
            {
                generateLambdaCall(rg, lambda_arity, func_call->add_args()->mutable_lambda());
            }
            this->width++;
            generated_params++;
        }
        for (uint32_t i = 0; i < nfunc_args; i++)
        {
            this->generateExpression(rg, func_call->add_args()->mutable_expr());
            this->width++;
            generated_params++;
        }
    }
    this->width -= generated_params;
}

uint32_t StatementGenerator::generateArgList(
    RandomGenerator & rg, const uint32_t min_args, const uint32_t max_args, const std::function<Expr *()> & next_arg)
{
    /// Between `min_args` and `max_args` expressions, or `min_args` literals when the range is empty.
    /// Returns the width the expressions take, to give back once the call is done
    if (max_args > 0 && max_args >= min_args)
    {
        const uint32_t nargs = rg.randomInt<uint32_t>(min_args, max_args);

        for (uint32_t i = 0; i < nargs; i++)
        {
            this->generateExpression(rg, next_arg());
            this->width++;
        }
        return nargs;
    }
    for (uint32_t i = 0; i < min_args; i++)
    {
        generateLiteralValue(rg, true, next_arg());
    }
    return 0;
}

/// Don't forget to clear levels!
void StatementGenerator::generateTableFuncCall(RandomGenerator & rg, SQLTableFuncCall * tfunc_call)
{
    const size_t funcs_size = CHTableFuncs.size();
    std::uniform_int_distribution<size_t> next_dist(0, funcs_size - 1);
    const CHTableFunction & func = CHTableFuncs[next_dist(rg.generator)];
    uint32_t min_args = 0;
    uint32_t max_args = 0;

    tfunc_call->set_func(static_cast<SQLTableFunc>(func.fnum));
    if (rg.nextBool())
    {
        /// Completely random
        min_args = rg.randomInt<uint32_t>(0, 2);
        max_args = std::min(remainingWidth(), min_args + rg.randomInt<uint32_t>(0, 2));
    }
    else
    {
        min_args = func.min_args;
        max_args = std::min(remainingWidth(), func.max_args);
    }
    this->width -= generateArgList(rg, min_args, max_args, [&]() { return tfunc_call->add_args()->mutable_expr(); });
}

void StatementGenerator::generateFrameBound(RandomGenerator & rg, Expr * expr)
{
    if (rg.nextBool())
    {
        expr->mutable_lit_val()->mutable_int_lit()->set_int_lit(static_cast<int64_t>(rg.nextLargeNumber()));
    }
    else
    {
        withoutOuterScope([&]() { this->generateExpression(rg, expr); });
    }
}

void StatementGenerator::generateWindowDefinition(RandomGenerator & rg, WindowDefn * wdef)
{
    if (this->width < this->fc.max_width && rg.nextSmallNumber() < 4)
    {
        const uint32_t nclauses = std::min(remainingWidth(), rg.randomInt<uint32_t>(1, 4));

        for (uint32_t i = 0; i < nclauses; i++)
        {
            this->generateExpression(rg, wdef->add_partition_exprs());
            this->width++;
        }
        this->width -= nclauses;
    }
    if (!this->allow_not_deterministic || (this->width < this->fc.max_width && rg.nextSmallNumber() < 4))
    {
        generateOrderBy(rg, 0, true, true, wdef->mutable_order_by());
    }
    if (this->width < this->fc.max_width && rg.nextSmallNumber() < 4)
    {
        ExprFrameSpec * efs = wdef->mutable_frame_spec();
        FrameSpecSubLeftExpr * fssle = efs->mutable_left_expr();
        std::uniform_int_distribution<uint32_t> fspec_range1(1, static_cast<uint32_t>(FrameSpecSubLeftExpr_Which_Which_MAX));
        const FrameSpecSubLeftExpr_Which fspec = static_cast<FrameSpecSubLeftExpr_Which>(fspec_range1(rg.generator));

        efs->set_range_rows(rg.nextBool() ? ExprFrameSpec_RangeRows_RANGE : ExprFrameSpec_RangeRows_ROWS);
        fssle->set_which(fspec);
        if (fspec > FrameSpecSubLeftExpr_Which_UNBOUNDED_PRECEDING)
        {
            this->generateFrameBound(rg, fssle->mutable_expr());
        }
        if (rg.nextBool())
        {
            FrameSpecSubRightExpr * fsslr = efs->mutable_right_expr();
            std::uniform_int_distribution<uint32_t> fspec_range2(1, static_cast<uint32_t>(FrameSpecSubRightExpr_Which_Which_MAX));
            const FrameSpecSubRightExpr_Which fspec2 = static_cast<FrameSpecSubRightExpr_Which>(fspec_range2(rg.generator));

            fsslr->set_which(fspec2);
            if (fspec2 > FrameSpecSubRightExpr_Which_UNBOUNDED_FOLLOWING)
            {
                this->generateFrameBound(rg, fsslr->mutable_expr());
            }
        }
    }
}

static const auto has_rel_name_lambda = [](const SQLRelation & rel) { return !rel.name.empty(); };

void StatementGenerator::generateExpression(RandomGenerator & rg, Expr * expr)
{
    ExprColAlias * eca = nullptr;
    const bool allTables = rg.nextMediumNumber() < 4;
    const auto & level_rels = this->levels[this->current_level].rels;
    const auto has_dictionary_lambda
        = [&](const SQLDictionary & d) { return d.isAttached() && (d.isDeterministic() || this->allow_not_deterministic); };
    const auto has_join_table_lambda = [&](const SQLTable & t)
    { return t.isAttached() && (allTables || t.isJoinEngine()) && (t.isDeterministic() || this->allow_not_deterministic); };

    /// expMask[static_cast<size_t>(ExpOp::Literal)] = true;
    /// expMask[static_cast<size_t>(ExpOp::ColumnRef)] = true;
    expMask[static_cast<size_t>(ExpOp::Predicate)] = this->fc.max_depth > this->depth;
    expMask[static_cast<size_t>(ExpOp::CastExpr)] = this->fc.max_depth > this->depth;
    expMask[static_cast<size_t>(ExpOp::UnaryExpr)] = this->fc.max_depth > this->depth;
    expMask[static_cast<size_t>(ExpOp::IntervalExpr)] = this->fc.max_depth > this->depth;
    expMask[static_cast<size_t>(ExpOp::ColumnsExpr)]
        = this->fc.max_depth > this->depth && (this->allow_not_deterministic || this->levels[this->current_level].inside_aggregate);
    expMask[static_cast<size_t>(ExpOp::CondExpr)] = this->fc.max_depth > this->depth && this->fc.max_width > this->width;
    expMask[static_cast<size_t>(ExpOp::CaseExpr)] = this->fc.max_depth > this->depth && this->fc.max_width > this->width;
    expMask[static_cast<size_t>(ExpOp::SubqueryExpr)] = this->fc.max_depth > this->depth && this->allow_subqueries;
    expMask[static_cast<size_t>(ExpOp::BinaryExpr)] = this->fc.max_depth > this->depth && this->fc.max_width > (this->width + 1);
    expMask[static_cast<size_t>(ExpOp::ArrayTupleExpr)] = this->fc.max_depth > this->depth && this->fc.max_width > this->width;
    expMask[static_cast<size_t>(ExpOp::FuncExpr)] = this->fc.max_depth > this->depth;
    expMask[static_cast<size_t>(ExpOp::WindowFuncExpr)] = this->fc.max_depth > this->depth
        && this->levels[this->current_level].allow_window_funcs && !this->levels[this->current_level].inside_aggregate;
    expMask[static_cast<size_t>(ExpOp::TableStarExpr)]
        = (this->allow_not_deterministic || this->levels[this->current_level].inside_aggregate)
        && std::find_if(level_rels.begin(), level_rels.end(), has_rel_name_lambda) != level_rels.end();
    expMask[static_cast<size_t>(ExpOp::LambdaExpr)] = this->fc.max_depth > this->depth && this->fc.max_width > this->width;
    expMask[static_cast<size_t>(ExpOp::ProjectionExpr)] = this->inside_projection;
    expMask[static_cast<size_t>(ExpOp::DictExpr)] = this->fc.max_depth > this->depth && collectionHas<SQLDictionary>(has_dictionary_lambda);
    expMask[static_cast<size_t>(ExpOp::JoinExpr)] = this->fc.max_depth > this->depth && collectionHas<SQLTable>(has_join_table_lambda);
    expMask[static_cast<size_t>(ExpOp::StarExpr)] = this->allow_not_deterministic || this->levels[this->current_level].inside_aggregate;
    /// expMask[static_cast<size_t>(ExpOp::LitAggrState)] = true;
    /// expMask[static_cast<size_t>(ExpOp::LitReinterpret)] = true;
    /// expMask[static_cast<size_t>(ExpOp::LitAccurateCast)] = true;
    expGen.setEnabled(expMask);

    if (rg.nextSmallNumber() < 3)
    {
        eca = expr->mutable_comp_expr()->mutable_alias_expr();
        expr = eca->mutable_expr();
    }

    /// A shaped query reaches the replicas only if it runs: keep most of its expressions plain column references
    const auto next_op = this->shapes.enabled && rg.nextMediumNumber() < 71 ? ExpOp::ColumnRef : static_cast<ExpOp>(expGen.nextOp());

    switch (next_op) /// drifts over time
    {
        case ExpOp::Literal:
            if (rg.nextMediumNumber() < 16)
            {
                /// The same value as a full column instead of a const one, which the functions and transforms see per block
                SQLFuncCall * fcall = expr->mutable_comp_expr()->mutable_func_call();

                fcall->mutable_func()->set_catalog_func("materialize");
                expr = fcall->add_args()->mutable_expr();
            }
            generateLiteralValue(rg, true, expr);
            break;
        case ExpOp::ColumnRef: generateColRef(rg, expr); break;
        case ExpOp::Predicate: generatePredicate(rg, expr); break;
        case ExpOp::CastExpr: {
            CastExpr * casexpr = expr->mutable_comp_expr()->mutable_cast_expr();

            casexpr->set_simple(rg.nextMediumNumber() < 16);
            this->depth++;
            randomNextTypeWithMask(rg, fc.type_mask & ~allow_nested, casexpr->mutable_type_name()->mutable_type());
            this->generateExpression(rg, casexpr->mutable_expr());
            this->depth--;
        }
        break;
        case ExpOp::UnaryExpr: {
            UnaryExpr * uexpr = expr->mutable_comp_expr()->mutable_unary_expr();
            std::uniform_int_distribution<uint32_t> op_range(1, static_cast<uint32_t>(UnaryOperator::UNOP_PLUS));

            this->depth++;
            uexpr->set_paren(rg.nextMediumNumber() < 96);
            uexpr->set_unary_op(static_cast<UnaryOperator>(op_range(rg.generator)));
            this->generateExpression(rg, uexpr->mutable_expr());
            this->depth--;
        }
        break;
        case ExpOp::IntervalExpr: {
            IntervalExpr * inter = expr->mutable_comp_expr()->mutable_interval();
            std::uniform_int_distribution<uint32_t> int_range(1, static_cast<uint32_t>(IntervalExpr::Interval_MAX));

            inter->set_interval(static_cast<IntervalExpr_Interval>(int_range(rg.generator)));
            this->depth++;
            this->generateExpression(rg, inter->mutable_expr());
            this->depth--;
            inter->set_use_extract(rg.nextBool());
        }
        break;
        case ExpOp::ColumnsExpr: {
            String ret;
            const uint32_t nopt2 = rg.nextSmallNumber();

            if (nopt2 < 6)
            {
                ret = std::to_string(rg.nextSmallNumber() - 1);
            }
            else if (nopt2 < 10)
            {
                const uint32_t first = rg.nextSmallNumber() - 1;
                const uint32_t second = std::max(rg.nextSmallNumber() - 1, first);

                ret = fmt::format("[{}-{}]", first, second);
            }
            expr->mutable_comp_expr()->set_columns(ret);
        }
        break;
        case ExpOp::CondExpr: {
            CondExpr * conexpr = expr->mutable_comp_expr()->mutable_expr_cond();

            conexpr->set_paren(rg.nextMediumNumber() < 96);
            this->depth++;
            this->generateExpression(rg, conexpr->mutable_expr1());
            this->width++;
            this->generateExpression(rg, conexpr->mutable_expr2());
            this->width++;
            this->generateExpression(rg, conexpr->mutable_expr3());
            this->width -= 2;
            this->depth--;
        }
        break;
        case ExpOp::CaseExpr: {
            ExprCase * caseexp = expr->mutable_comp_expr()->mutable_expr_case();
            const uint32_t nwhen = std::min(remainingWidth(), rg.randomInt<uint32_t>(1, 3));

            this->depth++;
            if (rg.nextSmallNumber() < 5)
            {
                this->generateExpression(rg, caseexp->mutable_expr());
            }
            for (uint32_t i = 0; i < nwhen; i++)
            {
                ExprWhenThen * wt = i == 0 ? caseexp->mutable_when_then() : caseexp->add_extra_when_thens();

                this->generateExpression(rg, wt->mutable_when_expr());
                this->generateExpression(rg, wt->mutable_then_expr());
                this->width++;
            }
            this->width -= nwhen;
            if (rg.nextSmallNumber() < 5)
            {
                this->generateExpression(rg, caseexp->mutable_else_expr());
            }
            this->depth--;
        }
        break;
        case ExpOp::SubqueryExpr:
            this->depth++;
            generateSubquery(rg, expr->mutable_comp_expr()->mutable_subquery());
            this->depth--;
            break;
        case ExpOp::BinaryExpr: {
            BinaryExpr * bexpr = expr->mutable_comp_expr()->mutable_binary_expr();
            /// Mostly arithmetic, `MOD` rarely as it parses like `%`
            static const auto arithmetic_ops
                = {BinaryOperator::BINOP_CONCAT,
                   BinaryOperator::BINOP_STAR,
                   BinaryOperator::BINOP_SLASH,
                   BinaryOperator::BINOP_PERCENT,
                   BinaryOperator::BINOP_PLUS,
                   BinaryOperator::BINOP_MINUS,
                   BinaryOperator::BINOP_DIV};

            bexpr->set_op(
                rg.nextSmallNumber() < 9
                    ? (rg.nextMediumNumber() < 96 ? rg.pickRandomly(arithmetic_ops) : BinaryOperator::BINOP_MOD)
                    : static_cast<BinaryOperator>(rg.randomInt<uint32_t>(1, static_cast<uint32_t>(BinaryOperator_MAX))));
            this->depth++;
            this->generateExpression(rg, bexpr->mutable_lhs());
            this->width++;
            this->generateExpression(rg, bexpr->mutable_rhs());
            this->width--;
            this->depth--;
        }
        break;
        case ExpOp::ArrayTupleExpr: {
            const bool has_tuple = rg.nextBool();
            ExprList * elist = has_tuple ? expr->mutable_comp_expr()->mutable_tuple() : expr->mutable_comp_expr()->mutable_array();
            const uint32_t nvalues = std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 8));
            const bool tuple_cols = has_tuple && rg.nextSmallNumber() < 5;

            this->depth++;
            for (uint32_t i = 0; i < nvalues; i++)
            {
                Expr * next = i == 0 ? elist->mutable_expr() : elist->add_extra_exprs();

                if (tuple_cols)
                {
                    generateColRef(rg, next);
                }
                else
                {
                    generateExpression(rg, next);
                }
                this->width++;
            }
            this->depth--;
            this->width -= nvalues;
        }
        break;
        case ExpOp::FuncExpr: {
            /// Function call
            const bool allow_aggr
                = (!this->levels[this->current_level].inside_aggregate && this->levels[this->current_level].allow_aggregates
                   && (!this->levels[this->current_level].gcols.empty() || this->levels[this->current_level].global_aggregate))
                || rg.nextSmallNumber() < (this->inside_projection ? 8 : 3);

            this->depth++;
            generateFuncCall(rg, true, allow_aggr, expr->mutable_comp_expr()->mutable_func_call());
            this->depth--;
        }
        break;
        case ExpOp::WindowFuncExpr: {
            /// Window func
            WindowFuncCall * wfc = expr->mutable_comp_expr()->mutable_window_call();
            const bool prev_allow_window_funcs = this->levels[this->current_level].allow_window_funcs;

            this->depth++;
            /// Most of the times disallow nested window functions
            this->levels[this->current_level].allow_window_funcs = rg.nextSmallNumber() < 3;
            if (rg.nextSmallNumber() < 7)
            {
                generateFuncCall(rg, false, true, wfc->mutable_agg_func());
            }
            else
            {
                uint32_t nargs = 0;
                SQLWindowCall * wc = wfc->mutable_win_func();

                chassert(this->ids.empty());
                if (remainingWidth() > 1)
                {
                    this->ids.emplace_back(static_cast<uint32_t>(WINnth_value));
                }
                if (remainingWidth() > 0)
                {
                    this->ids.emplace_back(static_cast<uint32_t>(WINfirst_value));
                    this->ids.emplace_back(static_cast<uint32_t>(WINlast_value));
                    this->ids.emplace_back(static_cast<uint32_t>(WINntile));
                    this->ids.emplace_back(static_cast<uint32_t>(WINlag));
                    this->ids.emplace_back(static_cast<uint32_t>(WINlagInFrame));
                    this->ids.emplace_back(static_cast<uint32_t>(WINlead));
                    this->ids.emplace_back(static_cast<uint32_t>(WINleadInFrame));
                }
                this->ids.emplace_back(static_cast<uint32_t>(WINcume_dist));
                this->ids.emplace_back(static_cast<uint32_t>(WINdense_rank));
                this->ids.emplace_back(static_cast<uint32_t>(WINpercent_rank));
                this->ids.emplace_back(static_cast<uint32_t>(WINrank));
                this->ids.emplace_back(static_cast<uint32_t>(WINrow_number));
                const WindowFuncs wfs = static_cast<WindowFuncs>(rg.pickRandomly(this->ids));

                this->ids.clear();
                switch (wfs)
                {
                    case WINfirst_value:
                    case WINlast_value:
                        if (rg.nextSmallNumber() < 7)
                        {
                            wc->set_fnulls(rg.nextBool() ? FuncNulls::NRESPECT : FuncNulls::NIGNORE);
                        }
                        nargs = 1;
                        break;
                    case WINntile: nargs = 1; break;
                    case WINnth_value: nargs = 2; break;
                    case WINlag:
                    case WINlagInFrame:
                    case WINlead:
                    case WINleadInFrame: nargs = std::min(remainingWidth(), rg.randomInt<uint32_t>(1, 3)); break;
                    default: break;
                }
                wc->set_func(wfs);
                if (rg.nextLargeNumber() < 21)
                {
                    /// Generate random arguments for window function
                    nargs = rg.randomInt<uint32_t>(0, 3);
                }
                for (uint32_t i = 0; i < nargs; i++)
                {
                    this->generateExpression(rg, wc->add_args());
                    this->width++;
                }
                this->width -= nargs;
            }
            if (this->levels[this->current_level].window_counter > 0 && rg.nextBool())
            {
                std::uniform_int_distribution<uint32_t> w_range(0, this->levels[this->current_level].window_counter - 1);

                wfc->mutable_window()->set_window("w" + std::to_string(w_range(rg.generator)));
            }
            else
            {
                generateWindowDefinition(rg, wfc->mutable_win_defn());
            }
            this->depth--;
            this->levels[this->current_level].allow_window_funcs = prev_allow_window_funcs;
        }
        break;
        case ExpOp::TableStarExpr:
            filtered_relations.clear();
            for (const auto & entry : level_rels)
            {
                if (has_rel_name_lambda(entry))
                {
                    filtered_relations.emplace_back(std::ref(entry));
                }
            }
            expr->mutable_comp_expr()->mutable_table()->set_value(rg.pickRandomly(filtered_relations).get().name);
            break;
        case ExpOp::LambdaExpr: {
            const uint32_t nexprs = std::min(remainingWidth(), rg.randomInt<uint32_t>(0, 3));

            this->depth++;
            generateLambdaCall(rg, nexprs, expr->mutable_comp_expr()->mutable_lambda());
            this->depth--;
        }
        break;
        case ExpOp::ProjectionExpr: {
            /// Use count(*) in projections more often
            SQLFuncCall * sfc = expr->mutable_comp_expr()->mutable_func_call();

            sfc->mutable_func()->set_catalog_func("count");
        }
        break;
        case ExpOp::DictExpr: {
            /// Dictionary functions
            SQLFuncCall * sfc = expr->mutable_comp_expr()->mutable_func_call();
            const SQLDictionary & d = rg.pickRandomly(filterCollection<SQLDictionary>(has_dictionary_lambda));
            const auto dfunc = rg.pickRandomly(dictFuncs);

            sfc->mutable_func()->set_catalog_func(dfunc);
            sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str("'" + d.getFullName(true) + "'");
            /// `dictHas` and the hierarchy functions take a key, not an attribute name
            static const std::unordered_set<String> key_only_funcs
                = {"dictGetChildren", "dictGetDescendants", "dictGetHierarchy", "dictGetRoot", "dictHas", "dictIsIn"};
            /// These also take a tuple of attribute names and return a tuple
            static const std::unordered_set<String> multi_attribute_funcs = {"dictGet", "dictGetAll", "dictGetOrDefault", "dictGetOrNull"};
            size_t nattributes = 1;
            if (!key_only_funcs.contains(dfunc))
            {
                flatTableColumnPath(
                    flat_tuple | flat_nested | flat_json | to_table_entries | collect_generated,
                    d.cols,
                    [](const SQLColumn &) { return true; });
                if (multi_attribute_funcs.contains(dfunc) && this->table_entries.size() > 1 && rg.nextSmallNumber() < 4)
                {
                    String names = "(";

                    nattributes = rg.randomInt<size_t>(2, std::min<size_t>(this->table_entries.size(), 4));
                    std::shuffle(this->table_entries.begin(), this->table_entries.end(), rg.generator);
                    for (size_t i = 0; i < nattributes; i++)
                    {
                        names += (i == 0 ? "" : ", ") + this->table_entries[i].columnPathRef("'");
                    }
                    sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str(names + ")");
                }
                else
                {
                    sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str(
                        rg.pickRandomly(this->table_entries).columnPathRef("'"));
                }
                this->table_entries.clear();
            }
            this->depth++;
            /// May break total width
            for (uint32_t i = 0; i < dictFuncs.at(dfunc); i++)
            {
                if (dfunc == "dictGetOrDefault" && i == 1 && nattributes > 1)
                {
                    /// One default per attribute
                    SQLFuncCall * defaults = sfc->add_args()->mutable_expr()->mutable_comp_expr()->mutable_func_call();

                    defaults->mutable_func()->set_catalog_func("tuple");
                    for (size_t j = 0; j < nattributes; j++)
                    {
                        this->generateExpression(rg, defaults->add_args()->mutable_expr());
                    }
                }
                else
                {
                    this->generateExpression(rg, sfc->add_args()->mutable_expr());
                }
            }
            if (dfunc == "dictGetAll" && rg.nextBool())
            {
                /// Optional limit of each returned array
                sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str(std::to_string(rg.randomInt<uint32_t>(0, 10)));
            }
            this->depth--;
        }
        break;
        case ExpOp::JoinExpr: {
            /// Join table functions
            SQLFuncCall * sfc = expr->mutable_comp_expr()->mutable_func_call();
            const SQLTable & t = rg.pickRandomly(filterCollection<SQLTable>(has_join_table_lambda));
            const uint32_t nkeys = std::max<uint32_t>(1, std::min<uint32_t>(remainingWidth(), rg.randomInt<uint32_t>(1, 3)));

            sfc->mutable_func()->set_catalog_func(rg.nextBool() ? "joinGet" : "joinGetOrNull");
            sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str("'" + t.getFullName(true) + "'");
            flatTableColumnPath(
                flat_tuple | flat_nested | flat_json | to_table_entries | collect_generated,
                t.cols,
                [](const SQLColumn &) { return true; });
            sfc->add_args()->mutable_expr()->mutable_lit_val()->set_no_quote_str(rg.pickRandomly(this->table_entries).columnPathRef("'"));
            this->table_entries.clear();
            this->depth++;
            for (uint32_t i = 0; i < nkeys; i++)
            {
                this->generateExpression(rg, sfc->add_args()->mutable_expr());
            }
            this->depth--;
        }
        break;
        case ExpOp::StarExpr:
            /// Star expression
            expr->mutable_lit_val()->mutable_special_val()->set_val(SpecialVal_SpecialValEnum_VAL_STAR);
            break;
        case ExpOp::LitAggrState: {
            /// Exercise finalizeAggregation + CAST(unhex(...), 'AggregateFunction(...)') as in issue #97370.
            ///
            /// Three orthogonal dimensions:
            ///  1. Function: broad list including complex-state functions (uniqExact, quantileExact, …)
            ///  2. Modifier: plain AggregateFunction, SimpleAggregateFunction (different serialization path),
            ///               or -If combinator (wraps state with a condition flag)
            ///  3. Mode: valid round-trip (catches serialization bugs) or random bytes (tests
            ///           deserializer robustness against garbage input)

            /// Functions whose state is compatible with SimpleAggregateFunction
            static const std::vector<std::string> simple_funcs = {
                "any",
                "anyLast",
                "groupBitAnd",
                "groupBitOr",
                "groupBitXor",
                "max",
                "min",
                "sum",
                "sumWithOverflow",
            };

            /// Full list for plain AggregateFunction / -If combinator
            static const std::vector<std::string> aggr_funcs = {
                "any",
                "anyLast",
                "avg",
                "count",
                "entropy",
                "groupBitAnd",
                "groupBitmap",
                "groupBitOr",
                "groupBitXor",
                "groupUniqArray",
                "kurtSamp",
                "max",
                "min",
                "quantileExact",
                "quantileExactLow",
                "quantileExactHigh",
                "skewSamp",
                "stddevSamp",
                "sum",
                "sumCount",
                "sumKahan",
                "sumWithOverflow",
                "uniq",
                "uniqCombined",
                "uniqCombined64",
                "uniqExact",
                "varSamp",
            };
            /// Combine the state with copies of itself before finalizing it. The intersection is exact for the set-like
            /// states (`uniqExact`, `groupUniqArray`, `groupBitmap` ...) and rejected for the others, `+` merges two states,
            /// and `* k` merges the state with itself k times, 0 gives the empty state
            const auto finalize_state = [&rg](const String & state)
            {
                static const DB::Strings multipliers = {"0", "1", "2", "3", "10"};
                const uint32_t nopt = rg.nextSmallNumber();
                String combined = state;

                if (nopt < 3)
                {
                    combined = fmt::format("intersectAggregations({0}, {0}{1})", state, rg.nextSmallNumber() < 4 ? ", " + state : "");
                }
                else if (nopt < 5)
                {
                    combined = fmt::format("({0} + {0})", state);
                }
                else if (nopt < 7)
                {
                    combined = fmt::format("({} * {})", state, rg.pickRandomly(multipliers));
                }
                return fmt::format("finalizeAggregation({})", combined);
            };

            /// Dimension 2: modifier
            const uint32_t modifier = rg.nextSmallNumber(); /// 1-10
            const bool use_simple = modifier < 2; /// 10%: SimpleAggregateFunction
            const bool use_if = !use_simple && modifier < 5; /// 30%: -If combinator
            const std::string aggr = use_simple ? rg.pickRandomly(simple_funcs) : rg.pickRandomly(aggr_funcs);
            /// Dimension 3: mode. SimpleAggregateFunction stores the plain value, so it has no state bytes to corrupt
            String hex_bytes;
            const bool use_random_bytes = !use_simple && rg.nextBool();

            if (use_random_bytes)
            {
                const uint32_t nchunks = rg.randomInt<uint32_t>(1, 20);
                for (uint32_t i = 0; i < nchunks; i++)
                    hex_bytes += fmt::format("{:016x}", rg.nextInFullRange());
            }

            if (!use_simple && !use_if && aggr == "count")
            {
                /// count has no subtype
                expr->mutable_lit_val()->set_no_quote_str(finalize_state(
                    use_random_bytes ? fmt::format("CAST(unhex('{}'), 'AggregateFunction(count)')", hex_bytes)
                                     : "CAST(unhex(hex(initializeAggregation('countState', 1))), 'AggregateFunction(count)')"));
            }
            else if (use_simple && aggr == "sum")
            {
                /// `sum` returns a wider type than its argument, and SimpleAggregateFunction needs the two to match
                static const std::vector<String> sum_types
                    = {"Int64",
                       "UInt64",
                       "Float64",
                       "Int128",
                       "UInt128",
                       "Int256",
                       "UInt256",
                       "Int512",
                       "UInt512",
                       "Nullable(Int64)",
                       "Nullable(Float64)"};
                const String & type_name = rg.pickRandomly(sum_types);

                expr->mutable_lit_val()->set_no_quote_str(fmt::format(
                    "CAST(initializeAggregation('sum', CAST({}, '{}')), 'SimpleAggregateFunction(sum, {})')",
                    rg.nextInFullRange(),
                    type_name,
                    type_name));
            }
            else
            {
                /// Scalar type mask: no nested/aggregate types; nullable + low-cardinality allowed
                /// to cover cases like LowCardinality(Nullable(Float32)) from the issue.
                constexpr uint64_t scalar_mask = allow_unsigned_int | allow_int8 | allow_int16 | allow_int64 | allow_float32 | allow_float64
                    | allow_strings | allow_dates | allow_datetimes | allow_decimals | allow_nullable | allow_low_cardinality;
                constexpr uint64_t non_numeric = allow_strings | allow_dates | allow_datetimes;
                static const std::unordered_set<String> integer_funcs = {"groupBitAnd", "groupBitmap", "groupBitOr", "groupBitXor"};
                static const std::unordered_set<String> numeric_funcs
                    = {"kurtSamp", "skewSamp", "stddevSamp", "sum", "sumCount", "sumKahan", "sumWithOverflow", "varSamp"};
                static const std::unordered_set<String> no_string_funcs = {"avg", "quantileExact", "quantileExactLow", "quantileExactHigh"};
                uint64_t arg_mask = scalar_mask & this->fc.type_mask;

                if (integer_funcs.contains(aggr))
                {
                    arg_mask &= ~(non_numeric | allow_float32 | allow_float64 | allow_decimals);
                }
                else if (numeric_funcs.contains(aggr))
                {
                    arg_mask &= ~non_numeric;
                }
                else if (no_string_funcs.contains(aggr))
                {
                    arg_mask &= ~allow_strings;
                }
                uint32_t col_counter = 0;
                this->depth++;
                const auto subtype = this->randomNextType(rg, arg_mask, col_counter, nullptr);
                this->depth--;
                const String type_name = subtype->typeName(true, false);
                const String value = fmt::format("CAST({}, '{}')", subtype->appendRandomRawValue(rg, *this), type_name);

                if (use_simple)
                {
                    /// SimpleAggregateFunction stores the value directly, and `finalizeAggregation` doesn't accept it
                    expr->mutable_lit_val()->set_no_quote_str(fmt::format(
                        "CAST(initializeAggregation('{}', {}), 'SimpleAggregateFunction({}, {})')", aggr, value, aggr, type_name));
                }
                else
                {
                    /// -If combinator: funcIf(val, condition) with AggregateFunction(funcIf, T, UInt8). The `State`
                    /// suffix makes `initializeAggregation` return the state instead of the final value
                    const String func_name = aggr + (use_if ? "If" : "");
                    /// The `uniq` state is versioned: without the version the CAST reads it with the old serialization
                    const String aggr_type = fmt::format(
                        "AggregateFunction({}{}, {}{})", aggr == "uniq" ? "1, " : "", func_name, type_name, use_if ? ", UInt8" : "");

                    expr->mutable_lit_val()->set_no_quote_str(finalize_state(
                        use_random_bytes ? fmt::format("CAST(unhex('{}'), '{}')", hex_bytes, aggr_type)
                                         : fmt::format(
                                               "CAST(unhex(hex(initializeAggregation('{}State', {}{}))), '{}')",
                                               func_name,
                                               value,
                                               use_if ? ", CAST(1, 'UInt8')" : "",
                                               aggr_type)));
                }
            }
        }
        break;
        case ExpOp::LitReinterpret: {
            /// Exercise reinterpretAs* functions on raw bytes, stressing binary reinterpretation
            /// across all numeric, date, UUID, and variable-length String types.
            String target_type;
            uint32_t byte_count = {};

            /// String and FixedString accept any byte size — pick randomly to exercise different lengths.
            /// Other types have fixed sizes dictated by their binary representation.
            if (rg.nextSmallNumber() < 4)
            {
                target_type = rg.nextBool() ? "FixedString" : "String";
                byte_count = rg.randomInt<uint32_t>(1, 1024);
            }
            else
            {
                static const std::vector<std::pair<String, uint32_t>> reinterpret_targets = {
                    {"UInt8", 1},
                    {"UInt16", 2},
                    {"UInt32", 4},
                    {"UInt64", 8},
                    {"UInt128", 16},
                    {"UInt256", 32},
                    {"UInt512", 64},
                    {"Int8", 1},
                    {"Int16", 2},
                    {"Int32", 4},
                    {"Int64", 8},
                    {"Int128", 16},
                    {"Int256", 32},
                    {"Int512", 64},
                    {"Float32", 4},
                    {"Float64", 8},
                    {"Date", 2},
                    {"DateTime", 4},
                    {"UUID", 16},
                };

                /// `pickRandomly` would return only the key of a pair
                std::tie(target_type, byte_count) = reinterpret_targets[rg.randomInt<size_t>(0, reinterpret_targets.size() - 1)];
            }

            if (this->allow_not_deterministic && rg.nextBool())
            {
                /// Non-deterministic: randomString(N) generates a fresh random byte string each call
                expr->mutable_lit_val()->set_no_quote_str(fmt::format("reinterpretAs{}(randomString({}))", target_type, byte_count));
            }
            else
            {
                /// Deterministic: fixed random bytes embedded as hex — same value on every replay
                String hex;
                for (uint32_t i = 0; i < byte_count; i++)
                    hex += fmt::format("{:02x}", rg.randomInt<uint8_t>(0, 255));
                expr->mutable_lit_val()->set_no_quote_str(fmt::format("reinterpretAs{}(unhex('{}'))", target_type, hex));
            }
        }
        break;
        case ExpOp::LitAccurateCast: {
            /// Exercise accurateCast / accurateCastOrNull across overflow-prone integer/float conversions.
            /// accurateCast throws on out-of-range; accurateCastOrNull returns NULL.
            struct AccurateTarget
            {
                String name;
                /// The limits of the type and the values just past them
                DB::Strings bounds;
            };
            static const std::vector<AccurateTarget> targets = {
                {"UInt8", {"0", "255", "-1", "256"}},
                {"UInt16", {"0", "65535", "-1", "65536"}},
                {"UInt32", {"0", "4294967295", "-1", "4294967296"}},
                {"UInt64", {"0", "18446744073709551615", "-1", "18446744073709551616"}},
                {"Int8", {"-128", "127", "-129", "128"}},
                {"Int16", {"-32768", "32767", "-32769", "32768"}},
                {"Int32", {"-2147483648", "2147483647", "-2147483649", "2147483648"}},
                {"Int64", {"-9223372036854775808", "9223372036854775807", "-9223372036854775809", "9223372036854775808"}},
                {"Float32", {"-3.4028234663852886e38", "3.4028234663852886e38", "-3.5e38", "3.5e38", "1.401298464324817e-45", "1e-46"}},
                {"Float64", {"-1.7976931348623157e308", "1.7976931348623157e308", "-inf", "inf", "5e-324"}},
            };
            static const DB::Strings specials
                = {"0", "-1", "-2", "-100", "0.5", "-0.5", "255.5", "-0.0", "nan", "-nan", "1e20", "-1e20", "1e-40"};
            static const std::vector<uint32_t> int_widths = {8, 16, 32, 64, 128, 256, 512};
            const AccurateTarget & target = rg.pickRandomly(targets);
            const uint32_t nopt = rg.nextSmallNumber();
            String value;

            if (nopt < 4)
            {
                value = rg.pickRandomly(target.bounds);
            }
            else if (nopt < 6)
            {
                /// A value of any integer type, its limits included
                value = IntType(rg.pickRandomly(int_widths), rg.nextBool()).appendRandomRawValue(rg, *this);
            }
            else if (nopt < 8)
            {
                value = rg.pickRandomly(specials);
            }
            else
            {
                value = rg.nextBool() ? std::to_string(rg.nextInFullRange()) : std::to_string(rg.nextRandomInt64());
            }
            expr->mutable_lit_val()->set_no_quote_str(
                fmt::format("accurateCast{}({}, '{}')", rg.nextBool() ? "OrNull" : "", value, target.name));
        }
        break;
    }

    addFieldAccess(rg, expr, 6);
    if (eca && this->allow_in_expression_alias && !this->inside_projection && rg.nextSmallNumber() < 4)
    {
        SQLRelation rel("");
        const String ncname = this->getNextAlias(rg);

        rel.cols.emplace_back(SQLRelationCol("", {ncname}));
        this->levels[this->current_level].rels.emplace_back(rel);
        eca->mutable_col_alias()->set_column(ncname);
        this->levels[this->current_level].projections.emplace_back(ncname);
        eca->set_use_parenthesis(rg.nextMediumNumber() < 98);
    }
}

}
