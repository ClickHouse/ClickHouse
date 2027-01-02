#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/**
 * This pass tries to do optimizations on logical expression:
 *
 * 0. Pushes NOT down, before everything else, where the result is better for the optimizations below and for
 * whatever reads the filter. Controlled by `optimize_push_down_not`.
 * NOT of a disjunction is a conjunction of negations (De Morgan's law), whose operands are handled one by one.
 * NOT of a function with a negation in its name is the function without it, and NOT of an order comparison is the other
 * order comparison, but only for types whose values are all ordered (both `a < b` and `a >= b` are false for a NaN).
 * NOT of a conjunction, and of `equals`, `in` and the like, stays as it is.
 * -------------------------------
 * SELECT * FROM table WHERE NOT (a = 1 OR b NOT IN (2, 3) OR c < 5);
 * SELECT * FROM table WHERE NOT (a <= 5 OR NOT (a < 3));
 *
 * will be transformed into
 *
 * SELECT * FROM table WHERE NOT (a = 1) AND b IN (2, 3) AND c >= 5;
 * SELECT * FROM table WHERE a > 5 AND a < 3; -- which is `false` by the optimization 8
 * -------------------------------
 *
 * 1. Replaces chains of equality functions inside an OR with a single IN operator.
 * The replacement is done if:
 *  - one of the operands  of the equality function is a constant
 *  - length of chain is at least 'optimize_min_equality_disjunction_chain_length' long OR the expression has type of LowCardinality
 *
 * E.g. (optimize_min_equality_disjunction_chain_length = 2)
 * -------------------------------
 * SELECT *
 * FROM table
 * WHERE a = 1 OR b = 'test' OR a = 2;
 *
 * will be transformed into
 *
 * SELECT *
 * FROM TABLE
 * WHERE b = 'test' OR a IN (1, 2);
 * -------------------------------
 *
 * 2. Removes duplicate OR checks
 * -------------------------------
 * SELECT *
 * FROM table
 * WHERE a = 1 OR b = 'test' OR a = 1;
 *
 * will be transformed into
 *
 * SELECT *
 * FROM TABLE
 * WHERE a = 1 OR b = 'test';
 * -------------------------------
 *
 * 3. Replaces chains of inequality functions inside an AND with a single NOT IN operator.
 * The replacement is done if:
 *  - one of the operands of the inequality function is a constant
 *  - length of chain is at least 'optimize_min_inequality_conjunction_chain_length' long OR the expression has type of LowCardinality
 *
 * E.g. (optimize_min_inequality_conjunction_chain_length = 2)
 * -------------------------------
 * SELECT *
 * FROM table
 * WHERE a <> 1 AND a <> 2;
 *
 * will be transformed into
 *
 * SELECT *
 * FROM TABLE
 * WHERE a NOT IN (1, 2);
 * -------------------------------
 *
 * 4. Remove unnecessary IS NULL checks in JOIN ON clause
 *   - equality check with explicit IS NULL check replaced with <=> operator
 * -------------------------------
 * SELECT * FROM t1 JOIN t2 ON a = b OR (a IS NULL AND b IS NULL)
 * SELECT * FROM t1 JOIN t2 ON a <=> b OR (a IS NULL AND b IS NULL)
 *
 * will be transformed into
 *
 * SELECT * FROM t1 JOIN t2 ON a <=> b
 * -------------------------------
 *
 * 5. Remove redundant equality checks on boolean functions.
 *  - these redundant checks cause the primary index to not be used when if the query involves any primary key columns
 * -------------------------------
 * SELECT * FROM t1 WHERE a IN (n) = 1
 * SELECT * FROM t1 WHERE a IN (n) = 0
 *
 * will be transformed into
 *
 * SELECT * FROM t1 WHERE a IN (n)
 * SELECT * FROM t1 WHERE NOT a IN (n)
 * -------------------------------
 *
 * 6. Extract common subexpressions from AND expressions of a single OR expression only in WHERE and ON expressions.
 * If possible, AND and OR expressions will be flattened during performing this.
 * This might break some lazily evaluated expressions, but this optimization can be turned off by optimize_extract_common_expressions = 0.
 * -------------------------------
 * SELECT * FROM t1 WHERE a AND ((b AND c) OR (b AND d) OR (b AND e))
 * SELECT * FROM t1 WHERE a AND ((b AND c) OR ((b AND d) OR (b AND e))) -- needs flattening
 * SELECT * FROM t1 WHERE (a AND b AND c) OR (a AND b AND d)
 * SELECT * FROM t1 WHERE (a AND b) OR (a AND b AND c)
 *
 * will be transformed into
 *
 * SELECT * FROM t1 WHERE a AND b AND (c OR d AND e)
 * SELECT * FROM t1 WHERE a AND b AND (c OR d AND e)
 * SELECT * FROM t1 WHERE a AND b AND (c OR d)
 * SELECT * FROM t1 WHERE a AND b
 * -------------------------------
 * In WHERE and PREWHERE, the disjuncts that several conjuncts share are also taken out of them,
 * if what is left of the conjuncts is always false, or if one of the conjuncts has nothing left.
 * The conjuncts are kept otherwise: they serve PREWHERE and index analysis better than their combination.
 * -------------------------------
 * SELECT * FROM t1 WHERE (a > 5 OR c) AND (a < 3 OR c)
 * SELECT * FROM t1 WHERE c AND (a OR c)
 *
 * will be transformed into
 *
 * SELECT * FROM t1 WHERE c
 * SELECT * FROM t1 WHERE c
 * -------------------------------
 *
 * 7. Populate constant comparison in AND chains. Support operators <, <=, >, >=, = and mix of them.
 * -------------------------------
 * SELECT * FROM table WHERE a < b AND b < c AND c < 5;
 *
 * will be transformed into
 *
 * SELECT * FROM table WHERE a < b AND b < c AND c < 5 AND b < 5 AND a < 5;
 * -------------------------------
 *
 * 8. Prune redundant comparisons and detect conflicting comparison conditions on the same expression
 *     within AND chains.  Controlled by `optimize_redundant_comparisons`, except an always-false `equals` pair.
 *     Handles all six comparison operators (=, !=, <, <=, >, >=) and their combinations:
 *     duplicate removal, contradiction detection, and range tightening.
 * -------------------------------
 * SELECT * FROM table WHERE a = 1 AND a = 1;
 * -- duplicate: same condition twice
 * will be transformed into
 * SELECT * FROM table WHERE a = 1;
 *
 * SELECT * FROM table WHERE a = 1 AND a = 2;
 * -- conflict: equals with different constants
 * will be transformed into
 * SELECT * FROM table WHERE false;
 *
 * SELECT * FROM table WHERE a = 3 AND a < 5;
 * -- redundant: a < 5 is implied by a = 3
 * will be transformed into
 * SELECT * FROM table WHERE a = 3;
 *
 * SELECT * FROM table WHERE a = 3 AND a > 5;
 * -- conflict: no value satisfies both
 * will be transformed into
 * SELECT * FROM table WHERE false;
 *
 * SELECT * FROM table WHERE a < 5 AND a < 3;
 * -- tighter bound wins
 * will be transformed into
 * SELECT * FROM table WHERE a < 3;
 *
 * SELECT * FROM table WHERE u > 255 AND i > 0;  -- u is UInt8
 * -- out of range: UInt8 cannot exceed 255
 * will be transformed into
 * SELECT * FROM table WHERE false;
 *
 * SELECT * FROM table WHERE a != 3 AND a <= 3;
 * -- strengthen: `!=` combined with inclusive range tightens to strict
 * will be transformed into
 * SELECT * FROM table WHERE a < 3;
 * -------------------------------
 *     The same within OR chains, for expressions of a type whose values are all ordered (not a float, not Nullable):
 *     `a OR b` is `NOT (NOT a AND NOT b)`, so the negated comparisons go through the analysis above.
 * -------------------------------
 * SELECT * FROM table WHERE a < 3 OR a < 7;
 * -- the wider bound covers the other
 * will be transformed into
 * SELECT * FROM table WHERE a < 7;
 *
 * SELECT * FROM table WHERE a > 5 OR a <= 5;
 * -- every value satisfies one of the conditions
 * will be transformed into
 * SELECT * FROM table WHERE true;
 *
 * SELECT * FROM table WHERE a < 3 OR a = 3;
 * -- widen: `=` at the bound of a strict range makes it inclusive
 * will be transformed into
 * SELECT * FROM table WHERE a <= 3;
 * -------------------------------
 */

class LogicalExpressionOptimizerPass final : public IQueryTreePass
{
public:
    String getName() override { return "LogicalExpressionOptimizer"; }

    String getDescription() override
    {
        return "Transforms chains of logical expressions if possible, i.e. "
            "replace chains of equality functions inside an OR with a single IN operator";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
