#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionMLMethod.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnVector.h>
#include <IO/ArraysLittleEndian.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>

#include <array>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}

namespace
{
    using FuncLinearRegression = AggregateFunctionMLMethod<LinearModelData, NameLinearRegression>;
    using FuncLogisticRegression = AggregateFunctionMLMethod<LinearModelData, NameLogisticRegression>;
    template <typename Method>
    AggregateFunctionPtr createAggregateFunctionMLMethod(
        const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
    {
        if (parameters.size() > 4)
            throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                "Aggregate function {} requires at most four parameters: "
                "learning_rate, l2_regularization_coef, mini-batch size and weights_updater method", name);

        if (argument_types.size() < 2)
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION,
                "Aggregate function {} requires at least two arguments: target and model's parameters", name);

        for (size_t i = 0; i < argument_types.size(); ++i)
        {
            if (!isNativeNumber(argument_types[i]))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "Argument {} of type {} must be numeric for aggregate function {}",
                                i, argument_types[i]->getName(), name);
        }

        /// Such default parameters were picked because they did good on some tests,
        /// though it still requires to fit parameters to achieve better result
        auto learning_rate = static_cast<Float64>(1.0);
        auto l2_reg_coef = static_cast<Float64>(0.5);
        UInt64 batch_size = 15;

        std::string weights_updater_name = "Adam";
        std::unique_ptr<IGradientComputer> gradient_computer;

        if (!parameters.empty())
        {
            learning_rate = applyVisitor(FieldVisitorConvertToNumber<Float64>(), parameters[0]);
        }
        if (parameters.size() > 1)
        {
            l2_reg_coef = applyVisitor(FieldVisitorConvertToNumber<Float64>(), parameters[1]);
        }
        if (parameters.size() > 2)
        {
            batch_size = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), parameters[2]);
        }
        if (parameters.size() > 3)
        {
            weights_updater_name = parameters[3].safeGet<String>();
            if (weights_updater_name != "SGD" && weights_updater_name != "Momentum" && weights_updater_name != "Nesterov" && weights_updater_name != "Adam")
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Invalid parameter for weights updater. "
                                "The only supported are 'SGD', 'Momentum' and 'Nesterov'");
        }

        if constexpr (std::is_same_v<Method, FuncLinearRegression>)
        {
            gradient_computer = std::make_unique<LinearRegression>();
        }
        else if constexpr (std::is_same_v<Method, FuncLogisticRegression>)
        {
            gradient_computer = std::make_unique<LogisticRegression>();
        }
        else
        {
            []<bool flag = false>() {static_assert(flag, "Such gradient computer is not implemented yet");}(); // delay static_assert in constexpr if until template instantiation
        }

        return std::make_shared<Method>(
            argument_types.size() - 1,
            std::move(gradient_computer),
            weights_updater_name,
            learning_rate,
            l2_reg_coef,
            batch_size,
            argument_types,
            parameters);
    }

    /// Adds `weight * column[offset + row_num]` to `results[row_num]` for each row of `results`. Dispatches on the type of
    /// the column once per block: the virtual `getFloat64` would be an indirect call for each value.
    template <typename T, typename... Ts>
    void addWeightedColumn(VectorWithMemoryTracking<Float64> & results, const IColumn & column, Float64 weight, size_t offset)
    {
        if (const auto * typed_column = typeid_cast<const ColumnVector<T> *>(&column))
        {
            const auto & data = typed_column->getData();
            for (size_t row_num = 0; row_num < results.size(); ++row_num)
                results[row_num] += weight * static_cast<Float64>(data[offset + row_num]);
        }
        else if constexpr (sizeof...(Ts) > 0)
        {
            addWeightedColumn<Ts...>(results, column, weight, offset);
        }
        else if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
        {
            const Float64 value = const_column->getFloat64(0);
            for (Float64 & result : results)
                result += weight * value;
        }
        else
        {
            for (size_t row_num = 0; row_num < results.size(); ++row_num)
                results[row_num] += weight * column.getFloat64(offset + row_num);
        }
    }

    void addWeightedColumnOfAnyType(VectorWithMemoryTracking<Float64> & results, const IColumn & column, Float64 weight, size_t offset)
    {
        addWeightedColumn<UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64>(results, column, weight, offset);
    }

    ALWAYS_INLINE void addWeightedColumn(VectorWithMemoryTracking<Float64> & results, const IColumn & column, Float64 weight, size_t offset)
    {
        /// With a nonconstant model column, `ColumnAggregateFunction::predictValues` predicts row by row, and one value
        /// is cheaper to read with `getFloat64` (inline, without a call) than to dispatch on the type for.
        if (results.size() == 1)
            results[0] += weight * column.getFloat64(offset);
        else
            addWeightedColumnOfAnyType(results, column, weight, offset);
    }
}

void registerAggregateFunctionMLMethod(AggregateFunctionFactory & factory);
void registerAggregateFunctionMLMethod(AggregateFunctionFactory & factory)
{
    AggregateFunctionProperties properties = {.is_order_dependent = true};

    // stochasticLinearRegression documentation
    FunctionDocumentation::Description description_linear = R"(
This function implements stochastic linear regression.
It supports custom parameters for:
- learning rate
- L2 regularization coefficient
- mini-batch size

It also has a few methods for updating weights:
- Adam (used by default)
- simple SGD
- Momentum
- Nesterov

**Usage**

The function is used in two steps: fitting the model and predicting on new data.

1. Fitting

For fitting a query like this can be used:

```sql
CREATE TABLE IF NOT EXISTS train_data
(
    target Float64,
    x1 Float64,
    x2 Float64
) ENGINE = Memory;

INSERT INTO train_data VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0), (5, 5, 0), (6, 6, 0);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model ENGINE = Memory AS SELECT
stochasticLinearRegressionState(0.1, 0.0, 5, 'SGD')(target, x1, x2)
AS state FROM train_data;
```

Here, we also need to insert data into the `train_data` table.
The number of parameters is not fixed, it depends only on the number of arguments passed into `linearRegressionState`.
They all must be numeric values.
Note that the column with target value (which we would like to learn to predict) is inserted as the first argument.

2. Predicting

After saving a state into the table, we may use it multiple times for prediction or even merge with other states and create new, even better models.

```sql
CREATE TABLE IF NOT EXISTS test_data
(
    x1 Float64,
    x2 Float64
) ENGINE = Memory;

INSERT INTO test_data VALUES (10, 0), (20, 0);

WITH (SELECT state FROM your_model) AS model SELECT
evalMLMethod(model, x1, x2) FROM test_data
```

The query will return a column of predicted values.
Note that first argument of `evalMLMethod` is `AggregateFunctionState` object, next are columns of features.

`test_data` is a table like `train_data` but may not contain target value.

**Notes**

1. To merge two models user may create such query:

```sq;
SELECT state1 + state2 FROM your_models
```

where the `your_models` table contains both models.
This query will return a new `AggregateFunctionState` object.

2. You may fetch weights of the created model for its own purposes without saving the model if no `-State` combinator is used.

```sql
SELECT stochasticLinearRegression(0.01)(target, x1, x2)
FROM train_data
```

A query like this will fit the model and return its weights - first are weights, which correspond to the parameters of the model, the last one is bias.
So in the example above the query will return a column with 3 values.

**Getting a good model**

Training makes one pass over the rows and does not check whether the model has converged.
A bad model is returned without an error, so always test the model on rows that were not used for training.

- Leave out constant features before you standardize. Their `stddevPop` is `0`, and the division makes all weights `nan`. In `train_data` above, `x2` is such a feature.
- Standardize the other features: subtract the average and divide by `stddevPop`. Features with different scales can make the weights infinite.
- Before you predict, standardize the new rows with the average and `stddevPop` of the training data. Pass the features in the same order as in training. Otherwise the predictions are wrong, and no error is reported.
- Set `learning_rate` and `l2_regularization_coef` explicitly, and compare several values. The defaults often give a poor model.
- Read the rows in random order. A table sorted by the target gives a biased model.
- Use many more rows than `mini_batch_size`. If no thread reads at least `mini_batch_size` rows, all weights stay zero.
- For a small table, make several passes: `FROM numbers(100) AS n CROSS JOIN train_data`.

The result can depend on `max_threads`: each thread trains on a part of the rows, and then the weights are averaged.

**When to train outside of ClickHouse**

These functions work best for many rows with a small number of features.
Training in another tool, such as scikit-learn, is often more practical in these cases:

- The features are a long vector, such as an embedding. Every feature is a separate argument, and arrays are not accepted. A query with thousands of features can exceed `max_ast_elements`.
- The data set is small. A solver that runs until it converges is faster than many passes, and has no learning rate to tune.
- You need more than two classes, or class weights.

You can still predict in ClickHouse with a linear model or a binary logistic model. Pass the trained weights to [`dotProduct`](/reference/functions/regular-functions/tuple-functions#dotProduct):

```sql
WITH [0.5, -1.2] AS weights, 0.3 AS bias
SELECT dotProduct([x1, x2], weights) + bias FROM test_data
```

For logistic regression, apply `sigmoid` to the result to get the probability.
)";
    FunctionDocumentation::Syntax syntax_linear = "stochasticLinearRegression([learning_rate, l2_regularization_coef, mini_batch_size, method])(target, x1, x2, ...)";
    FunctionDocumentation::Arguments arguments_linear = {
        {"learning_rate", "The coefficient on step length when gradient descent step is performed. A learning rate that is too big may cause infinite weights of the model. Default is `0.00001`.", {"Float64"}},
        {"l2_regularization_coef", "L2 regularization coefficient which may help to prevent overfitting. Default is `0.1`.", {"Float64"}},
        {"mini_batch_size", "Sets the number of elements which gradients will be computed and summed to perform one step of gradient descent. Pure stochastic descent uses one element, however having small batches (about 10 elements) makes gradient steps more stable. Default is `15`.", {"UInt64"}},
        {"method", "Method for updating weights: `Adam` (by default), `SGD`, `Momentum`, `Nesterov`. `Momentum` and `Nesterov` require slightly more computations and memory, however they happen to be useful in terms of speed of convergence and stability of stochastic gradient methods.", {"const String"}},
        {"target", "Target value (dependent variable) to learn to predict. Must be numeric.", {"Float*"}},
        {"x1, x2, ...", "Feature values (independent variables). All must be numeric.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_linear = {"Returns the trained linear regression model weights. First values correspond to the parameters of the model, the last one is bias. Use `evalMLMethod` for predictions.", {"Array(Float64)"}};
    FunctionDocumentation::Examples examples_linear = {
    {
        "Training a model",
        R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0), (5, 5, 0), (6, 6, 0);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model
ENGINE = Memory
AS SELECT
stochasticLinearRegressionState(0.1, 0.0, 5, 'SGD')(target, x1, x2)
AS state FROM train_data;

SELECT count() FROM your_model
        )",
        "1"
    },
    {
        "Making predictions",
         R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0), (5, 5, 0), (6, 6, 0);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model
ENGINE = Memory
AS SELECT
stochasticLinearRegressionState(0.1, 0.0, 5, 'SGD')(target, x1, x2)
AS state FROM train_data;

DROP TABLE IF EXISTS test_data;

CREATE TABLE test_data (x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO test_data VALUES (10, 0), (20, 0);

WITH (SELECT state FROM your_model) AS model SELECT
evalMLMethod(model, x1, x2) > 0 FROM test_data
        )",
        R"(
1
1
        )"
    },
    {
        "Getting model weights",
        R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0), (5, 5, 0), (6, 6, 0);

SELECT length(stochasticLinearRegression(0.01)(target, x1, x2)) FROM train_data
        )",
        "3"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_linear = {20, 1};
    FunctionDocumentation::Category category_linear = FunctionDocumentation::Category::MachineLearning;
    FunctionDocumentation documentation_linear = {description_linear, syntax_linear, arguments_linear, {}, returned_value_linear, examples_linear, introduced_in_linear, category_linear};

    factory.registerFunction("stochasticLinearRegression", {createAggregateFunctionMLMethod<FuncLinearRegression>, documentation_linear, properties});

    // stochasticLogisticRegression documentation
    FunctionDocumentation::Description description_logistic = R"(
This function implements stochastic logistic regression.
It can be used for binary classification problem, supports the same custom parameters as [`stochasticLinearRegression`](/reference/functions/aggregate-functions/stochasticLinearRegression) and works the same way.

The advice there on getting a good model, and on when to train outside of ClickHouse, also applies to this function.

**Usage**

The function is used in two steps:

1. Fitting

For fitting a query like this can be used:

```sql
CREATE TABLE IF NOT EXISTS train_data
(
    target Float64,
    x1 Float64,
    x2 Float64
) ENGINE = Memory;

INSERT INTO train_data VALUES (-1, 1, 1), (-1, 2, 1), (-1, 3, 2), (1, 8, 9), (1, 9, 8), (1, 10, 10);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model ENGINE = Memory AS SELECT
stochasticLogisticRegressionState(0.1, 0.0, 2, 'SGD')(target, x1, x2)
AS state FROM numbers(100) AS n CROSS JOIN train_data;
```

Here, we also need to insert data into the `train_data` table.
The number of parameters is not fixed, it depends only on the number of arguments passed into `logisticRegressionState`.
They all must be numeric values.
Note that the column with target value (which we would like to learn to predict) is inserted as the first argument.

The labels must be exactly `-1` and `1`.
The model learns nothing from rows with the label `0`, and no error is reported.
Convert the labels `0` and `1` with `if(label = 1, 1, -1)`.

The table in this example is very small, so the query reads it 100 times.

2. Predicting

Using saved state we can predict the probability of an object having label `1`.

```sql
CREATE TABLE IF NOT EXISTS test_data
(
    x1 Float64,
    x2 Float64
) ENGINE = Memory;

INSERT INTO test_data VALUES (1, 1), (9, 9);

WITH (SELECT state FROM your_model) AS model SELECT
evalMLMethod(model, x1, x2) FROM test_data
```

The query will return a column of probabilities.
Note that first argument of `evalMLMethod` is an `AggregateFunctionState` object, next are columns of features.

We can also set a bound of probability, which assigns elements to different labels.

```sql
SELECT result < 1.1 AND result > 0.5 FROM
(WITH (SELECT state FROM your_model) AS model SELECT
evalMLMethod(model, x1, x2) AS result FROM test_data)
```

Then the result will be labels.

`test_data` is a table like `train_data` but may not contain target value.
)";
    FunctionDocumentation::Syntax syntax_logistic = "stochasticLogisticRegression([learning_rate, l2_regularization_coef, mini_batch_size, method])(target, x1, x2, ...)";
    FunctionDocumentation::Arguments arguments_logistic = {
        {"learning_rate", "The coefficient on step length when gradient descent step is performed. A learning rate that is too big may cause infinite weights of the model. Default is `0.00001`.", {"Float64"}},
        {"l2_regularization_coef", "L2 regularization coefficient which may help to prevent overfitting. Default is `0.1`.", {"Float64"}},
        {"mini_batch_size", "Sets the number of elements which gradients will be computed and summed to perform one step of gradient descent. Pure stochastic descent uses one element, however having small batches (about 10 elements) makes gradient steps more stable. Default is `15`.", {"UInt64"}},
        {"method", "Method for updating weights: `Adam` (by default), `SGD`, `Momentum`, `Nesterov`. `Momentum` and `Nesterov` require a little bit more computations and memory, however they happen to be useful in terms of speed of convergence and stability of stochastic gradient methods.", {"String"}},
        {"target", "Target binary classification labels. Must be exactly `-1` or `1`. The model learns nothing from rows with the label `0`.", {"Float"}},
        {"x1, x2, ...", "Feature values (independent variables). All must be numeric.", {"Float"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_logistic = {"Returns the trained logistic regression model weights. Use `evalMLMethod` for predictions which returns probabilities of object having label `1`.", {"Array(Float64)"}};
    FunctionDocumentation::Examples examples_logistic = {
    {
        "Training a model",
        R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (-1, 1, 1), (-1, 2, 1), (-1, 3, 2), (1, 8, 9), (1, 9, 8), (1, 10, 10);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model
ENGINE = MergeTree
ORDER BY tuple()
AS SELECT
stochasticLogisticRegressionState(0.1, 0.0, 2, 'SGD')(target, x1, x2)
AS state FROM numbers(100) AS n CROSS JOIN train_data;

SELECT count() FROM your_model
        )",
        "1"
    },
    {
        "Making predictions",
        R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (-1, 1, 1), (-1, 2, 1), (-1, 3, 2), (1, 8, 9), (1, 9, 8), (1, 10, 10);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model
ENGINE = MergeTree
ORDER BY tuple()
AS SELECT
stochasticLogisticRegressionState(0.1, 0.0, 2, 'SGD')(target, x1, x2)
AS state FROM numbers(100) AS n CROSS JOIN train_data;

DROP TABLE IF EXISTS test_data;

CREATE TABLE test_data (x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO test_data VALUES (1, 1), (9, 9);

WITH (SELECT state FROM your_model) AS model
SELECT
evalMLMethod(model, x1, x2) BETWEEN 0 AND 1
FROM test_data
        )",
        R"(
1
1
        )"
    },
    {
        "Classification with threshold",
        R"(
DROP TABLE IF EXISTS train_data;

CREATE TABLE train_data (target Float64, x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO train_data VALUES (-1, 1, 1), (-1, 2, 1), (-1, 3, 2), (1, 8, 9), (1, 9, 8), (1, 10, 10);

DROP TABLE IF EXISTS your_model;

CREATE TABLE your_model
ENGINE = MergeTree
ORDER BY tuple()
AS SELECT
stochasticLogisticRegressionState(0.1, 0.0, 2, 'SGD')(target, x1, x2)
AS state FROM numbers(100) AS n CROSS JOIN train_data;

DROP TABLE IF EXISTS test_data;

CREATE TABLE test_data (x1 Float64, x2 Float64) ENGINE = Memory;
INSERT INTO test_data VALUES (1, 1), (9, 9);

SELECT result < 1.1 AND result > 0.5
FROM (
WITH (SELECT state FROM your_model) AS model SELECT
evalMLMethod(model, x1, x2) AS result FROM test_data)
        )",
        R"(
0
1
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_logistic = {20, 1};
    FunctionDocumentation::Category category_logistic = FunctionDocumentation::Category::MachineLearning;
    FunctionDocumentation documentation_logistic = {description_logistic, syntax_logistic, arguments_logistic, {}, returned_value_logistic, examples_logistic, introduced_in_logistic, category_logistic};

    factory.registerFunction("stochasticLogisticRegression", {createAggregateFunctionMLMethod<FuncLogisticRegression>, documentation_logistic, properties});
}

LinearModelData::LinearModelData(
    Float64 learning_rate_,
    Float64 l2_reg_coef_,
    UInt64 param_num_,
    UInt64 batch_capacity_,
    std::shared_ptr<DB::IGradientComputer> gradient_computer_,
    std::shared_ptr<DB::IWeightsUpdater> weights_updater_)
    : learning_rate(learning_rate_)
    , l2_reg_coef(l2_reg_coef_)
    , batch_capacity(batch_capacity_)
    , batch_size(0)
    , gradient_computer(std::move(gradient_computer_))
    , weights_updater(std::move(weights_updater_))
{
    weights.resize(param_num_, Float64{0.0});
    gradient_batch.resize(param_num_ + 1, Float64{0.0});
}

void LinearModelData::updateState()
{
    if (batch_size == 0)
        return;

    weights_updater->update(batch_size, weights, bias, learning_rate, gradient_batch);
    batch_size = 0;
    ++iter_num;
    gradient_batch.assign(gradient_batch.size(), Float64{0.0});
}

void LinearModelData::predict(
    ColumnVector<Float64>::Container & container,
    const ColumnsWithTypeAndName & arguments,
    size_t offset,
    size_t limit,
    ContextPtr context) const
{
    gradient_computer->predict(container, arguments, offset, limit, weights, bias, context);
}

void LinearModelData::returnWeights(IColumn & to) const
{
    size_t size = weights.size() + 1;

    ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
    ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

    size_t old_size = offsets_to.back();
    offsets_to.push_back(old_size + size);

    typename ColumnFloat64::Container & val_to
            = assert_cast<ColumnFloat64 &>(arr_to.getData()).getData();

    val_to.reserve(old_size + size);
    for (size_t i = 0; i + 1 < size; ++i)
        val_to.push_back(weights[i]);

    val_to.push_back(bias);
}

void LinearModelData::read(ReadBuffer & buf, UInt64 expected_param_num)
{
    readBinaryLittleEndian(bias, buf);
    readVectorLittleEndian(weights, buf, expected_param_num);
    readBinaryLittleEndian(iter_num, buf);
    readVectorLittleEndian(gradient_batch, buf, expected_param_num + 1);
    readBinaryLittleEndian(batch_size, buf);

    if (weights.size() != expected_param_num)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed state of a machine learning aggregate function: it has {} weights, "
            "while the type declares {} features",
            weights.size(), expected_param_num);

    /// The gradient holds one value per weight plus one for the bias. The weights updaters rely on
    /// that, so a state where the two disagree would make them read past the end of the gradient.
    if (gradient_batch.size() != weights.size() + 1)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed state of a machine learning aggregate function: it has {} weights and a gradient of {} values",
            weights.size(), gradient_batch.size());

    /// The updaters keep their own vectors of the gradient size and index them by the weight
    /// number as well, so they check the deserialized vectors against the same size.
    weights_updater->read(buf, weights.size() + 1);
}

void LinearModelData::write(WriteBuffer & buf) const
{
    writeBinaryLittleEndian(bias, buf);
    writeVectorLittleEndian(weights, buf);
    writeBinaryLittleEndian(iter_num, buf);
    writeVectorLittleEndian(gradient_batch, buf);
    writeBinaryLittleEndian(batch_size, buf);
    weights_updater->write(buf);
}

void LinearModelData::merge(const DB::LinearModelData & rhs)
{
    if (iter_num == 0 && rhs.iter_num == 0)
        return;

    updateState();
    /// can't update rhs state because it's constant

    UInt64 merged_iter_num = 0;
    if (common::addOverflow(iter_num, rhs.iter_num, merged_iter_num))
        throw Exception(
            ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Cannot merge states of a machine learning aggregate function: the number of iterations ({} + {}) does not fit into UInt64",
            iter_num,
            rhs.iter_num);

    /// squared mean is more stable (in sense of quality of prediction) when two states with quietly different number of learning steps are merged
    Float64 iter_num_double = static_cast<Float64>(iter_num);
    Float64 rhs_iter_num_double = static_cast<Float64>(rhs.iter_num);
    Float64 frac = (iter_num_double * iter_num_double) / (iter_num_double * iter_num_double + rhs_iter_num_double * rhs_iter_num_double);

    for (size_t i = 0; i < weights.size(); ++i)
    {
        weights[i] = weights[i] * frac + rhs.weights[i] * (1 - frac);
    }
    bias = bias * frac + rhs.bias * (1 - frac);

    iter_num = merged_iter_num;
    weights_updater->merge(*rhs.weights_updater, frac, 1 - frac);
}

void LinearModelData::add(const IColumn ** columns, size_t row_num)
{
    /// first column stores target; features start from (columns + 1)
    Float64 target = (*columns[0]).getFloat64(row_num);

    /// Here we have columns + 1 as first column corresponds to target value, and others - to features
    weights_updater->addToBatch(
        gradient_batch, *gradient_computer, weights, bias, l2_reg_coef, target, columns + 1, row_num);

    ++batch_size;
    if (batch_size == batch_capacity)
    {
        updateState();
    }
}

namespace
{
    /// The updater vectors hold one value per weight plus one for the bias, like the gradient.
    /// An empty vector is also valid: versions before 23.2 serialized the vectors empty until
    /// the first update, and the updaters treat an empty vector as "no accumulated data".
    void checkUpdaterVectorSize(size_t size, UInt64 expected_size)
    {
        if (size != 0 && size != expected_size)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Malformed state of a machine learning aggregate function: the weights updater holds "
                "a vector of {} values, while {} are expected",
                size, expected_size);
    }
}

/// Weights updaters

void Adam::write(WriteBuffer & buf) const
{
    writeVectorLittleEndian(average_gradient, buf);
    writeVectorLittleEndian(average_squared_gradient, buf);
}

void Adam::read(ReadBuffer & buf, UInt64 expected_size)
{
    readVectorLittleEndian(average_gradient, buf, expected_size);
    readVectorLittleEndian(average_squared_gradient, buf, expected_size);
    checkUpdaterVectorSize(average_gradient.size(), expected_size);
    checkUpdaterVectorSize(average_squared_gradient.size(), expected_size);

    /// The two vectors are read and written together, so they must agree with each other as well.
    if (average_gradient.size() != average_squared_gradient.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed state of a machine learning aggregate function: the weights updater holds "
            "an average gradient of {} values and an average squared gradient of {} values",
            average_gradient.size(), average_squared_gradient.size());
}

void Adam::merge(const IWeightsUpdater & rhs, Float64 frac, Float64 rhs_frac)
{
    const auto & adam_rhs = static_cast<const Adam &>(rhs);

    if (adam_rhs.average_gradient.empty())
        return;

    average_gradient.resize(adam_rhs.average_gradient.size(), Float64{0.0});
    average_squared_gradient.resize(adam_rhs.average_squared_gradient.size(), Float64{0.0});

    for (size_t i = 0; i < average_gradient.size(); ++i)
    {
        average_gradient[i] = average_gradient[i] * frac + adam_rhs.average_gradient[i] * rhs_frac;
        average_squared_gradient[i] = average_squared_gradient[i] * frac + adam_rhs.average_squared_gradient[i] * rhs_frac;
    }
    beta1_powered *= adam_rhs.beta1_powered;
    beta2_powered *= adam_rhs.beta2_powered;
}

void Adam::update(
    UInt64 batch_size, VectorWithMemoryTracking<Float64> & weights, Float64 & bias, Float64 learning_rate, const VectorWithMemoryTracking<Float64> & batch_gradient)
{
    average_gradient.resize(batch_gradient.size(), Float64{0.0});
    average_squared_gradient.resize(batch_gradient.size(), Float64{0.0});

    for (size_t i = 0; i != average_gradient.size(); ++i)
    {
        Float64 normed_gradient = batch_gradient[i] / static_cast<Float64>(batch_size);
        average_gradient[i] = beta1 * average_gradient[i] + (1 - beta1) * normed_gradient;
        average_squared_gradient[i] = beta2 * average_squared_gradient[i] +
                (1 - beta2) * normed_gradient * normed_gradient;
    }

    for (size_t i = 0; i < weights.size(); ++i)
    {
        weights[i] += (learning_rate * average_gradient[i]) /
                ((1 - beta1_powered) * (sqrt(average_squared_gradient[i] / (1 - beta2_powered)) + eps));
    }
    bias += (learning_rate * average_gradient[weights.size()]) /
            ((1 - beta1_powered) * (sqrt(average_squared_gradient[weights.size()] / (1 - beta2_powered)) + eps));

    beta1_powered *= beta1;
    beta2_powered *= beta2;
}

void Adam::addToBatch(
    VectorWithMemoryTracking<Float64> & batch_gradient,
    IGradientComputer & gradient_computer,
    const VectorWithMemoryTracking<Float64> & weights,
    Float64 bias,
    Float64 l2_reg_coef,
    Float64 target,
    const IColumn ** columns,
    size_t row_num)
{
    if (average_gradient.empty())
    {
        average_gradient.resize(batch_gradient.size(), Float64{0.0});
        average_squared_gradient.resize(batch_gradient.size(), Float64{0.0});
    }
    gradient_computer.compute(batch_gradient, weights, bias, l2_reg_coef, target, columns, row_num);
}

namespace
{

/// One value per feature: on the stack for up to 64 features, otherwise in a vector.
class RowValues
{
public:
    explicit RowValues(size_t size) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        : heap_values(size > stack_size ? size : 0)
    {
    }

    [[nodiscard]] Float64 * data() { return heap_values.empty() ? stack_values.data() : heap_values.data(); }

private:
    static constexpr size_t stack_size = 64;
    std::array<Float64, stack_size> stack_values;
    VectorWithMemoryTracking<Float64> heap_values;
};

}

void Nesterov::read(ReadBuffer & buf, UInt64 expected_size)
{
    readVectorLittleEndian(accumulated_gradient, buf, expected_size);
    checkUpdaterVectorSize(accumulated_gradient.size(), expected_size);
}

void Nesterov::write(WriteBuffer & buf) const
{
    writeVectorLittleEndian(accumulated_gradient, buf);
}

void Nesterov::merge(const IWeightsUpdater & rhs, Float64 frac, Float64 rhs_frac)
{
    const auto & nesterov_rhs = static_cast<const Nesterov &>(rhs);

    if (nesterov_rhs.accumulated_gradient.empty())
        return;

    accumulated_gradient.resize(nesterov_rhs.accumulated_gradient.size(), Float64{0.0});

    for (size_t i = 0; i < accumulated_gradient.size(); ++i)
    {
        accumulated_gradient[i] = accumulated_gradient[i] * frac + nesterov_rhs.accumulated_gradient[i] * rhs_frac;
    }
}

void Nesterov::update(
    UInt64 batch_size, VectorWithMemoryTracking<Float64> & weights, Float64 & bias, Float64 learning_rate, const VectorWithMemoryTracking<Float64> & batch_gradient)
{
    accumulated_gradient.resize(batch_gradient.size(), Float64{0.0});

    for (size_t i = 0; i < batch_gradient.size(); ++i)
    {
        accumulated_gradient[i] = accumulated_gradient[i] * alpha + (learning_rate * batch_gradient[i]) / static_cast<Float64>(batch_size);
    }
    for (size_t i = 0; i < weights.size(); ++i)
    {
        weights[i] += accumulated_gradient[i];
    }
    bias += accumulated_gradient[weights.size()];
}

void Nesterov::addToBatch(
    VectorWithMemoryTracking<Float64> & batch_gradient,
    IGradientComputer & gradient_computer,
    const VectorWithMemoryTracking<Float64> & weights,
    Float64 bias,
    Float64 l2_reg_coef,
    Float64 target,
    const IColumn ** columns,
    size_t row_num)
{
    if (accumulated_gradient.empty())
    {
        accumulated_gradient.resize(batch_gradient.size(), Float64{0.0});
    }

    RowValues row_values(weights.size());
    const std::span<Float64> shifted_weights(row_values.data(), weights.size());
    for (size_t i = 0; i != shifted_weights.size(); ++i)
    {
        shifted_weights[i] = weights[i] + accumulated_gradient[i] * alpha;
    }
    auto shifted_bias = bias + accumulated_gradient[weights.size()] * alpha;

    gradient_computer.compute(batch_gradient, shifted_weights, shifted_bias, l2_reg_coef, target, columns, row_num);
}

void Momentum::read(ReadBuffer & buf, UInt64 expected_size)
{
    readVectorLittleEndian(accumulated_gradient, buf, expected_size);
    checkUpdaterVectorSize(accumulated_gradient.size(), expected_size);
}

void Momentum::write(WriteBuffer & buf) const
{
    writeVectorLittleEndian(accumulated_gradient, buf);
}

void Momentum::merge(const IWeightsUpdater & rhs, Float64 frac, Float64 rhs_frac)
{
    const auto & momentum_rhs = static_cast<const Momentum &>(rhs);

    if (momentum_rhs.accumulated_gradient.empty())
        return;

    accumulated_gradient.resize(momentum_rhs.accumulated_gradient.size(), Float64{0.0});
    for (size_t i = 0; i < accumulated_gradient.size(); ++i)
    {
        accumulated_gradient[i] = accumulated_gradient[i] * frac + momentum_rhs.accumulated_gradient[i] * rhs_frac;
    }
}

void Momentum::update(
    UInt64 batch_size, VectorWithMemoryTracking<Float64> & weights, Float64 & bias, Float64 learning_rate, const VectorWithMemoryTracking<Float64> & batch_gradient)
{
    /// batch_size is already checked to be greater than 0
    accumulated_gradient.resize(batch_gradient.size(), Float64{0.0});

    for (size_t i = 0; i < batch_gradient.size(); ++i)
    {
        accumulated_gradient[i] = accumulated_gradient[i] * alpha + (learning_rate * batch_gradient[i]) / static_cast<Float64>(batch_size);
    }
    for (size_t i = 0; i < weights.size(); ++i)
    {
        weights[i] += accumulated_gradient[i];
    }
    bias += accumulated_gradient[weights.size()];
}

void StochasticGradientDescent::update(
    UInt64 batch_size, VectorWithMemoryTracking<Float64> & weights, Float64 & bias, Float64 learning_rate, const VectorWithMemoryTracking<Float64> & batch_gradient)
{
    /// batch_size is already checked to be greater than  0
    for (size_t i = 0; i < weights.size(); ++i)
    {
        weights[i] += (learning_rate * batch_gradient[i]) / static_cast<Float64>(batch_size);
    }
    bias += (learning_rate * batch_gradient[weights.size()]) / static_cast<Float64>(batch_size);
}

void IWeightsUpdater::addToBatch(
    VectorWithMemoryTracking<Float64> & batch_gradient,
    IGradientComputer & gradient_computer,
    const VectorWithMemoryTracking<Float64> & weights,
    Float64 bias,
    Float64 l2_reg_coef,
    Float64 target,
    const IColumn ** columns,
    size_t row_num)
{
    gradient_computer.compute(batch_gradient, weights, bias, l2_reg_coef, target, columns, row_num);
}

/// Gradient computers

void LogisticRegression::predict(
    ColumnVector<Float64>::Container & container,
    const ColumnsWithTypeAndName & arguments,
    size_t offset,
    size_t limit,
    const VectorWithMemoryTracking<Float64> & weights,
    Float64 bias,
    ContextPtr /*context*/) const
{
    if (weights.size() + 1 != arguments.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "In predict function number of arguments differs from the size of weights vector");

    size_t rows_num = arguments.front().column->size();

    if (offset > rows_num || offset + limit > rows_num)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid offset and limit for LogisticRegression::predict. "
                        "Block has {} rows, but offset is {} and limit is {}",
                        rows_num, offset, toString(limit));

    VectorWithMemoryTracking<Float64> results(limit, bias);

    for (size_t i = 1; i < arguments.size(); ++i)
    {
        const ColumnWithTypeAndName & cur_col = arguments[i];

        if (!isNativeNumber(cur_col.type))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prediction arguments must have numeric type");

        addWeightedColumn(results, *cur_col.column, weights[i - 1], offset);
    }

    container.reserve(container.size() + limit);
    for (size_t row_num = 0; row_num < limit; ++row_num)
        container.emplace_back(1 / (1 + exp(-results[row_num])));
}

void LogisticRegression::compute(
    VectorWithMemoryTracking<Float64> & batch_gradient,
    std::span<const Float64> weights,
    Float64 bias,
    Float64 l2_reg_coef,
    Float64 target,
    const IColumn ** columns,
    size_t row_num)
{
    Float64 derivative = bias;

    RowValues row_values(weights.size());
    Float64 * const values = row_values.data();

    for (size_t i = 0; i < weights.size(); ++i)
    {
        values[i] = (*columns[i]).getFloat64(row_num);
    }

    for (size_t i = 0; i < weights.size(); ++i)
    {
        derivative += weights[i] * values[i];
    }
    derivative *= target;
    derivative = exp(derivative);

    batch_gradient[weights.size()] += target / (derivative + 1);
    for (size_t i = 0; i < weights.size(); ++i)
    {
        batch_gradient[i] += target * values[i] / (derivative + 1) - 2 * l2_reg_coef * weights[i];
    }
}

void LinearRegression::predict(
    ColumnVector<Float64>::Container & container,
    const ColumnsWithTypeAndName & arguments,
    size_t offset,
    size_t limit,
    const VectorWithMemoryTracking<Float64> & weights,
    Float64 bias,
    ContextPtr /*context*/) const
{
    if (weights.size() + 1 != arguments.size())
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "In predict function number of arguments differs from the size of weights vector");
    }

    size_t rows_num = arguments.front().column->size();

    if (offset > rows_num || offset + limit > rows_num)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid offset and limit for LogisticRegression::predict. "
                        "Block has {} rows, but offset is {} and limit is {}",
                        rows_num, offset, toString(limit));

    VectorWithMemoryTracking<Float64> results(limit, bias);

    for (size_t i = 1; i < arguments.size(); ++i)
    {
        const ColumnWithTypeAndName & cur_col = arguments[i];

        if (!isNativeNumber(cur_col.type))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prediction arguments must have numeric type");

        auto features_column = cur_col.column;

        if (!features_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpectedly cannot dynamically cast features column {}", i);

        addWeightedColumn(results, *features_column, weights[i - 1], offset);
    }

    container.reserve(container.size() + limit);
    for (size_t row_num = 0; row_num < limit; ++row_num)
        container.emplace_back(results[row_num]);
}

void LinearRegression::compute(
    VectorWithMemoryTracking<Float64> & batch_gradient,
    std::span<const Float64> weights,
    Float64 bias,
    Float64 l2_reg_coef,
    Float64 target,
    const IColumn ** columns,
    size_t row_num)
{
    Float64 derivative = (target - bias);

    RowValues row_values(weights.size());
    Float64 * const values = row_values.data();


    for (size_t i = 0; i < weights.size(); ++i)
    {
        values[i] = (*columns[i]).getFloat64(row_num);
    }

    for (size_t i = 0; i < weights.size(); ++i)
    {
        derivative -= weights[i] * values[i];
    }
    derivative *= 2;

    batch_gradient[weights.size()] += derivative;
    for (size_t i = 0; i < weights.size(); ++i)
    {
        batch_gradient[i] += derivative * values[i] - 2 * l2_reg_coef * weights[i];
    }
}

}
