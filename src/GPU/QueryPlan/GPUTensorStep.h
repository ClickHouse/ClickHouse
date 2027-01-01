#pragma once

#include "config.h"

#if USE_GPU && USE_TENSOR_ENGINE

#include <Columns/IColumn.h>
#include <Core/NamesAndTypes.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ITransformingStep.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{

/// A constant matrix, of which Tensor Engine keeps a copy on the device until this is gone.
class GPUMatrix;

/// The products of a column of vectors and a constant matrix, and the elements of them that are used, each as a column of its own.
struct GPUMatmul
{
    struct Element
    {
        /// From 0.
        size_t index;
        String name;
    };

    NameAndTypePair tensors;
    std::shared_ptr<const GPUMatrix> matrix;
    TensorLayoutPtr result;
    std::vector<Element> elements;
};

/// Functions of tensors and numbers that are computed at once, and the elements of their result that are used.
struct GPUTensorGraph
{
    std::shared_ptr<const TensorGraphOnGPU> graph;
    /// The columns of the device it takes, in the order of its arguments.
    std::vector<NameAndTypePair> columns;
    std::vector<GPUMatmul::Element> elements;
};

/// The products and the other functions of tensors that the expressions of a query use. An expression uses an element of a product, a vector, as
/// `einsum('k,kj->j', tensors, matrix)[index]` with a constant index, also after a `CAST` of the product to an `Array` of its elements.
/// The matrix can also be transposed, like in `k,jk->j`, or a vector, like in `k,k->`, whose result is a number.
/// All other expressions of functions like `einsum`, `plus` and `arrayMap` of tensors of `Float32` are graphs.
class GPUTensorExpressions
{
public:
    /// The column of the element that `node` is, if it is one, which is added to `products` or `graphs`.
    std::optional<NameAndTypePair> add(const ActionsDAG::Node & node);

    bool empty() const { return products.empty() && graphs.empty(); }

    /// The columns of the device they take.
    std::vector<NameAndTypePair> getColumns() const;

    std::vector<GPUMatmul> products;
    std::vector<GPUTensorGraph> graphs;

private:
    std::optional<NameAndTypePair> addProduct(const ActionsDAG::Node & node);
    std::optional<NameAndTypePair> addGraph(const ActionsDAG::Node & node);
};

/// Computes on the device, by Tensor Engine: the columns of its input, then the elements of each product and graph. The tensors
/// and the results stay on the device. The rows that a filter masked out are dropped first, and not computed.
class GPUTensorStep : public ITransformingStep
{
public:
    GPUTensorStep(SharedHeader input_header_, GPUTensorExpressions expressions_);

    String getName() const override { return "GPUTensor"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override;

    const GPUTensorExpressions expressions;
};

}

#endif
