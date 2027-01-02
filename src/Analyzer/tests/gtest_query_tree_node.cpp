#include <gtest/gtest.h>

#include <DataTypes/DataTypesNumber.h>

#include <Analyzer/Identifier.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ListNode.h>

using namespace DB;

class SourceNode final : public ITableExpressionNode
{
public:
    SourceNode() : ITableExpressionNode(QueryTreeNodeType::TABLE, 0 /*children_size*/) {}

    void dumpTreeImpl(WriteBuffer &, FormatState &, size_t) const override
    {
    }

    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode &, CompareOptions) const override
    {
        return true;
    }

    void updateTreeHashImpl(HashState &, CompareOptions) const override
    {
    }

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override
    {
        return std::make_shared<SourceNode>();
    }

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & /* options */) const override
    {
        return nullptr;
    }
};

TEST(QueryTreeNode, Clone)
{
    {
        auto source_node = std::make_shared<SourceNode>();

        NameAndTypePair column_name_and_type("value", DB::make_intrusive<DataTypeUInt64>());
        auto column_node = std::make_shared<ColumnNode>(column_name_and_type, source_node);

        ASSERT_EQ(column_node->getColumnSource().get(), source_node.get());

        auto cloned_column_node = column_node->clone();

        /// If in subtree source was not cloned, source pointer must remain same
        ASSERT_NE(column_node.get(), cloned_column_node.get());
        ASSERT_EQ(cloned_column_node->as<ColumnNode &>().getColumnSource().get(), source_node.get());
    }
    {
        auto root_node = std::make_shared<ListNode>();
        auto source_node = std::make_shared<SourceNode>();

        NameAndTypePair column_name_and_type("value", DB::make_intrusive<DataTypeUInt64>());
        auto column_node = std::make_shared<ColumnNode>(column_name_and_type, source_node);

        root_node->getNodes().push_back(source_node);
        root_node->getNodes().push_back(column_node);

        ASSERT_EQ(column_node->getColumnSource().get(), source_node.get());

        auto cloned_root_node = std::static_pointer_cast<ListNode>(root_node->clone());
        auto cloned_source_node = cloned_root_node->getNodes()[0];
        auto cloned_column_node = std::static_pointer_cast<ColumnNode>(cloned_root_node->getNodes()[1]);

        /** If in subtree source was cloned.
          * Source pointer for node that was cloned must remain same.
          * Source pointer for cloned node must be updated.
          */
        ASSERT_NE(column_node.get(), cloned_column_node.get());
        ASSERT_NE(source_node.get(), cloned_source_node.get());
        ASSERT_EQ(column_node->getColumnSource().get(), source_node.get());
        ASSERT_EQ(cloned_column_node->getColumnSource().get(), cloned_source_node.get());
    }
}

/// The correspondence between the column sources of two compared trees must be one-to-one,
/// so that `isEqual` agrees with `getTreeHash`.
TEST(QueryTreeNode, ColumnSourcesCorrespondenceInIsEqual)
{
    /// Two different column sources with the same content.
    auto source_a = std::make_shared<SourceNode>();
    auto source_b = std::make_shared<SourceNode>();

    NameAndTypePair column_name_and_type("value", DB::make_intrusive<DataTypeUInt64>());

    auto make_column = [&](const std::shared_ptr<SourceNode> & source)
    {
        return std::make_shared<ColumnNode>(column_name_and_type, source);
    };

    auto make_list = [](QueryTreeNodes nodes)
    {
        auto list = std::make_shared<ListNode>();
        list->getNodes() = std::move(nodes);
        return list;
    };

    auto check_equal = [](const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
    {
        ASSERT_TRUE(lhs->isEqual(*rhs));
        ASSERT_TRUE(rhs->isEqual(*lhs));
        ASSERT_EQ(lhs->getTreeHash(), rhs->getTreeHash());
    };

    auto check_not_equal = [](const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
    {
        ASSERT_FALSE(lhs->isEqual(*rhs));
        ASSERT_FALSE(rhs->isEqual(*lhs));
        ASSERT_NE(lhs->getTreeHash(), rhs->getTreeHash());
    };

    /// A column of a different source with the same content is equal.
    check_equal(make_column(source_a), make_column(source_b));
    check_equal(
        make_list({make_column(source_a), make_column(source_a)}),
        make_list({make_column(source_b), make_column(source_b)}));
    check_equal(
        make_list({make_column(source_a), make_column(source_b)}),
        make_list({make_column(source_b), make_column(source_a)}));

    /// (a, a) and (a, b): no node is shared between the trees.
    check_not_equal(
        make_list({make_column(source_a), make_column(source_a)}),
        make_list({make_column(source_a), make_column(source_b)}));
    check_not_equal(
        make_list({make_column(source_a), make_column(source_a)}),
        make_list({make_column(source_b), make_column(source_a)}));

    /// (a, a) and (a, b): the column node of `a` is shared between the trees.
    {
        auto shared_column = make_column(source_a);

        check_not_equal(
            make_list({shared_column, shared_column}),
            make_list({shared_column, make_column(source_b)}));
        check_not_equal(
            make_list({shared_column, shared_column}),
            make_list({make_column(source_b), shared_column}));
        check_not_equal(
            make_list({shared_column, make_column(source_a)}),
            make_list({shared_column, make_column(source_b)}));
        check_not_equal(
            make_list({make_column(source_a), shared_column}),
            make_list({make_column(source_b), shared_column}));

        check_equal(
            make_list({shared_column, make_column(source_a)}),
            make_list({shared_column, make_column(source_a)}));
    }

    /// The same, but the shared node is a subtree that contains the column.
    {
        auto shared_subtree = make_list({make_column(source_a)});

        check_not_equal(
            make_list({shared_subtree, make_column(source_a)}),
            make_list({shared_subtree, make_column(source_b)}));
        check_not_equal(
            make_list({make_column(source_a), shared_subtree}),
            make_list({make_column(source_b), shared_subtree}));

        check_equal(
            make_list({shared_subtree, make_column(source_a)}),
            make_list({shared_subtree, make_column(source_a)}));
    }
}

/// `isEqualLocal` compares the column sources by identity, except the column sources that are inside of the compared trees.
TEST(QueryTreeNode, LocalComparisonOfColumnSources)
{
    NameAndTypePair column_name_and_type("value", DB::make_intrusive<DataTypeUInt64>());

    auto make_column = [&](const std::shared_ptr<SourceNode> & source)
    {
        return std::make_shared<ColumnNode>(column_name_and_type, source);
    };

    auto make_list = [](QueryTreeNodes nodes)
    {
        auto list = std::make_shared<ListNode>();
        list->getNodes() = std::move(nodes);
        return list;
    };

    auto check_equal_local = [](const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
    {
        ASSERT_TRUE(lhs->isEqualLocal(*rhs));
        ASSERT_TRUE(rhs->isEqualLocal(*lhs));
        ASSERT_EQ(lhs->getTreeHashLocal(), rhs->getTreeHashLocal());
    };

    auto check_not_equal_local = [](const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
    {
        ASSERT_FALSE(lhs->isEqualLocal(*rhs));
        ASSERT_FALSE(rhs->isEqualLocal(*lhs));
    };

    /// Two different column sources with the same content, outside of the compared trees.
    auto source_a = std::make_shared<SourceNode>();
    auto source_b = std::make_shared<SourceNode>();

    /// Columns of the same column source are equal.
    check_equal_local(make_column(source_a), make_column(source_a));
    check_equal_local(
        make_list({make_column(source_a), make_column(source_b)}),
        make_list({make_column(source_a), make_column(source_b)}));

    /// Columns of different column sources are equal only by content.
    ASSERT_TRUE(make_column(source_a)->isEqual(*make_column(source_b)));
    check_not_equal_local(make_column(source_a), make_column(source_b));
    check_not_equal_local(
        make_list({make_column(source_a), make_column(source_b)}),
        make_list({make_column(source_b), make_column(source_a)}));

    /// A clone of an expression refers to the same column source.
    {
        auto expression = make_list({make_column(source_a), make_column(source_b)});
        check_equal_local(expression, expression->clone());
    }

    /// Column sources inside of the compared trees are different nodes, and they are paired with each other.
    {
        auto make_tree_with_sources = [&](bool second_column_from_second_source)
        {
            auto first_source = std::make_shared<SourceNode>();
            auto second_source = std::make_shared<SourceNode>();
            return make_list({
                first_source,
                second_source,
                make_column(first_source),
                make_column(second_column_from_second_source ? second_source : first_source)});
        };

        check_equal_local(make_tree_with_sources(true), make_tree_with_sources(true));
        check_equal_local(make_tree_with_sources(false), make_tree_with_sources(false));
        check_not_equal_local(make_tree_with_sources(true), make_tree_with_sources(false));

        /// A clone of a tree with its column sources.
        auto tree = make_tree_with_sources(true);
        check_equal_local(tree, tree->clone());
    }

    /// A column source inside of the tree is paired with the column source at the same position of the other tree:
    /// `SELECT l.x FROM t AS l JOIN t AS r` is not equal to `SELECT r.x FROM t AS l JOIN t AS r`.
    {
        auto make_tree_with_column_from = [&](size_t source_index)
        {
            std::vector<std::shared_ptr<SourceNode>> sources = {std::make_shared<SourceNode>(), std::make_shared<SourceNode>()};
            return make_list({sources[0], sources[1], make_column(sources[source_index])});
        };

        check_equal_local(make_tree_with_column_from(0), make_tree_with_column_from(0));
        check_equal_local(make_tree_with_column_from(1), make_tree_with_column_from(1));
        check_not_equal_local(make_tree_with_column_from(0), make_tree_with_column_from(1));

        /// The same holds for the comparison by content.
        ASSERT_TRUE(make_tree_with_column_from(0)->isEqual(*make_tree_with_column_from(0)));
        ASSERT_FALSE(make_tree_with_column_from(0)->isEqual(*make_tree_with_column_from(1)));
        ASSERT_FALSE(make_tree_with_column_from(1)->isEqual(*make_tree_with_column_from(0)));
    }

    /// A column source inside of one tree is not equal to a column source outside of the other tree.
    {
        auto inner_source = std::make_shared<SourceNode>();
        check_not_equal_local(
            make_list({inner_source, make_column(inner_source)}),
            make_list({std::make_shared<SourceNode>(), make_column(source_a)}));
    }

    /// A destroyed column source is still different from another destroyed column source.
    {
        auto first_source = std::make_shared<SourceNode>();
        auto second_source = std::make_shared<SourceNode>();

        auto first_column = make_column(first_source);
        auto another_first_column = make_column(first_source);
        auto second_column = make_column(second_source);

        first_source.reset();
        second_source.reset();

        check_equal_local(first_column, another_first_column);
        check_not_equal_local(first_column, second_column);
    }

    /// The alias of a column source outside of the tree is a part of the local hash,
    /// so the columns with the same name of different table expressions have different hashes.
    {
        IQueryTreeNode::CompareOptions without_aliases{.compare_aliases = false};

        auto make_source = [](const String & alias)
        {
            auto source = std::make_shared<SourceNode>();
            source->setAlias(alias);
            return source;
        };

        auto source_l = make_source("l");
        auto source_r = make_source("r");

        check_equal_local(make_column(source_l), make_column(source_l));
        check_not_equal_local(make_column(source_l), make_column(source_r));
        ASSERT_NE(make_column(source_l)->getTreeHashLocal(), make_column(source_r)->getTreeHashLocal());
        ASSERT_NE(make_column(source_l)->getTreeHashLocal(), make_column(source_a)->getTreeHashLocal());

        /// Also when the aliases are not compared: it is the same column source for equal columns.
        ASSERT_TRUE(make_column(source_l)->isEqualLocal(*make_column(source_l), without_aliases));
        ASSERT_EQ(make_column(source_l)->getTreeHashLocal(without_aliases), make_column(source_l)->getTreeHashLocal(without_aliases));
        ASSERT_FALSE(make_column(source_l)->isEqualLocal(*make_column(source_r), without_aliases));
        ASSERT_NE(make_column(source_l)->getTreeHashLocal(without_aliases), make_column(source_r)->getTreeHashLocal(without_aliases));

        /// The order of the column sources matters.
        ASSERT_NE(
            make_list({make_column(source_l), make_column(source_r)})->getTreeHashLocal(),
            make_list({make_column(source_r), make_column(source_l)})->getTreeHashLocal());

        /// Column sources inside of the trees are compared as nodes at the same position, with their aliases or without them.
        /// Their aliases are not hashed for the columns: the trees with different aliases are equal without the comparison of aliases.
        auto make_tree = [&](const String & alias)
        {
            auto source = make_source(alias);
            return make_list({source, make_column(source)});
        };

        check_equal_local(make_tree("l"), make_tree("l"));
        check_not_equal_local(make_tree("l"), make_tree("r"));

        ASSERT_TRUE(make_tree("l")->isEqualLocal(*make_tree("r"), without_aliases));
        ASSERT_EQ(make_tree("l")->getTreeHashLocal(without_aliases), make_tree("r")->getTreeHashLocal(without_aliases));

        /// The same when the column precedes its column source in the tree.
        auto make_tree_with_column_first = [&](const String & alias)
        {
            auto source = make_source(alias);
            return make_list({make_column(source), source});
        };

        check_equal_local(make_tree_with_column_first("l"), make_tree_with_column_first("l"));
        ASSERT_TRUE(make_tree_with_column_first("l")->isEqualLocal(*make_tree_with_column_first("r"), without_aliases));
        ASSERT_EQ(
            make_tree_with_column_first("l")->getTreeHashLocal(without_aliases),
            make_tree_with_column_first("r")->getTreeHashLocal(without_aliases));
    }
}

/// With `hash_table_expression_positions`, `getTreeHash` distinguishes columns referring to
/// different content-equal table expressions inside the tree even when aliases are ignored or empty.
TEST(QueryTreeNode, HashTableExpressionPositions)
{
    NameAndTypePair column_name_and_type("value", DB::make_intrusive<DataTypeUInt64>());

    auto make_column = [&](const std::shared_ptr<SourceNode> & source)
    {
        return std::make_shared<ColumnNode>(column_name_and_type, source);
    };

    auto make_list = [](QueryTreeNodes nodes)
    {
        auto list = std::make_shared<ListNode>();
        list->getNodes() = std::move(nodes);
        return list;
    };

    auto make_source = [](const String & alias)
    {
        auto source = std::make_shared<SourceNode>();
        if (!alias.empty())
            source->setAlias(alias);
        return source;
    };

    const IQueryTreeNode::CompareOptions legacy_no_aliases{
        .compare_aliases = false,
        .ignore_cte = true,
        .hash_table_expression_positions = false,
    };
    const IQueryTreeNode::CompareOptions position_aware_no_aliases{
        .compare_aliases = false,
        .ignore_cte = true,
        .hash_table_expression_positions = true,
    };

    /// Column visited before its table expression in LIFO traversal (last child is popped first).
    {
        auto make_tree = [&](size_t source_index, const String & alias_0, const String & alias_1)
        {
            std::vector<std::shared_ptr<SourceNode>> sources = {make_source(alias_0), make_source(alias_1)};
            return make_list({sources[0], sources[1], make_column(sources[source_index])});
        };

        auto left_tree = make_tree(0, "l", "r");
        auto right_tree = make_tree(1, "l", "r");
        auto left_tree_other_aliases = make_tree(0, "a", "b");

        ASSERT_EQ(left_tree->getTreeHash(legacy_no_aliases), right_tree->getTreeHash(legacy_no_aliases));
        ASSERT_NE(left_tree->getTreeHash(position_aware_no_aliases), right_tree->getTreeHash(position_aware_no_aliases));
        ASSERT_EQ(left_tree->getTreeHash(position_aware_no_aliases), left_tree_other_aliases->getTreeHash(position_aware_no_aliases));
    }

    /// Column visited after its table expression in LIFO traversal.
    {
        auto make_tree = [&](size_t source_index, const String & alias_0, const String & alias_1)
        {
            std::vector<std::shared_ptr<SourceNode>> sources = {make_source(alias_0), make_source(alias_1)};
            return make_list({make_column(sources[source_index]), sources[0], sources[1]});
        };

        auto left_tree = make_tree(0, "l", "r");
        auto right_tree = make_tree(1, "l", "r");
        auto left_tree_other_aliases = make_tree(0, "a", "b");

        ASSERT_EQ(left_tree->getTreeHash(legacy_no_aliases), right_tree->getTreeHash(legacy_no_aliases));
        ASSERT_NE(left_tree->getTreeHash(position_aware_no_aliases), right_tree->getTreeHash(position_aware_no_aliases));
        ASSERT_EQ(left_tree->getTreeHash(position_aware_no_aliases), left_tree_other_aliases->getTreeHash(position_aware_no_aliases));
    }

    /// Unaliased content-equal table expressions collide even when `compare_aliases = true`.
    {
        const IQueryTreeNode::CompareOptions legacy_with_aliases{
            .compare_aliases = true,
            .ignore_cte = true,
            .hash_table_expression_positions = false,
        };
        const IQueryTreeNode::CompareOptions position_aware_with_aliases{
            .compare_aliases = true,
            .ignore_cte = true,
            .hash_table_expression_positions = true,
        };

        auto make_unaliased = [&](size_t source_index)
        {
            std::vector<std::shared_ptr<SourceNode>> sources = {make_source(""), make_source("")};
            return make_list({sources[0], sources[1], make_column(sources[source_index])});
        };

        auto left_tree = make_unaliased(0);
        auto right_tree = make_unaliased(1);

        ASSERT_EQ(left_tree->getTreeHash(legacy_with_aliases), right_tree->getTreeHash(legacy_with_aliases));
        ASSERT_NE(left_tree->getTreeHash(position_aware_with_aliases), right_tree->getTreeHash(position_aware_with_aliases));
    }
}
