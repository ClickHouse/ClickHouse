#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/geometryFunctions.h>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int ILLEGAL_COLUMN;
}

class FunctionFlipCoordinates final : public IFunction
{
public:
    static constexpr auto name = "flipCoordinates";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionFlipCoordinates>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    /// Handle the `Geometry` `Variant` here so its type name is preserved; the generic
    /// `FunctionBaseVariantAdaptor` rebuilds a bare `Variant` and drops the custom name. Every other
    /// `Variant` still goes through the adaptor, keeping its `variant_throw_on_type_mismatch` handling.
    [[nodiscard]] bool useDefaultImplementationForVariantWithCustomName(const DataTypePtr & type) const override
    {
        return type->getName() != "Geometry";
    }

    /// The signature returns the argument type verbatim, so a custom type name such as `Geometry`
    /// survives return-type inference just like the legacy `getReturnTypeImpl` it replaced.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(T) -> T";
    }

    /// A `String` with WKT or WKB is a geometry as well, and the result for it is `Geometry`, which the signature
    /// cannot say. It is NULL for a NULL string: the default implementation for `Nullable` gives an empty string
    /// in its place, and `parseGeometryColumn` takes it as NULL.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() == 1 && isGeometryText(arguments[0].type))
            return GeometryResultColumn::getDataType({});
        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (isGeometryText(arguments[0].type))
        {
            ColumnsWithTypeAndName geometries{{parseGeometryColumn(arguments[0], input_rows_count, getName()), result_type, arguments[0].name}};
            return executeImpl(geometries, result_type, input_rows_count);
        }

        const ColumnWithTypeAndName & arg = arguments[0];

        ColumnPtr column = arg.column;
        bool is_const = false;
        size_t const_size = 0;

        if (const auto * const_column = checkAndGetColumn<ColumnConst>(column.get()))
        {
            column = const_column->getDataColumnPtr();
            is_const = true;
            const_size = const_column->size();
        }

        ColumnPtr result;

        if (const auto * variant_type = checkAndGetDataType<DataTypeVariant>(arg.type.get()))
        {
            /// Only `Geometry` is handled here; `build` sends every other `Variant` through
            /// `FunctionBaseVariantAdaptor`, which calls this function per alternative.
            if (arg.type->getName() != "Geometry")
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument of function {}. Expected Geometry",
                    arg.type->getName(),
                    getName());

            result = executeForVariant(column, variant_type);
        }
        else if (checkAndGetDataType<DataTypeTuple>(arg.type.get()))
        {
            result = executeForPoint(column);
        }
        else if (const auto * array_type = checkAndGetDataType<DataTypeArray>(arg.type.get()))
        {
            result = executeForArray(column, array_type);
        }
        else
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}. Expected Point (Tuple), Ring (Array(Point)), Polygon (Array(Ring)), or MultiPolygon (Array(Polygon))",
                arg.type->getName(),
                getName());
        }

        if (is_const)
            return ColumnConst::create(result, const_size);

        return result;
    }

private:
    /// Flipping never moves a row between alternatives (a `Point` stays a `Point`), so the
    /// discriminators, offsets and mapping are reused verbatim and the result keeps the input type.
    ColumnPtr executeForVariant(const ColumnPtr & column, const DataTypeVariant * variant_type) const
    {
        const auto * column_variant = checkAndGetColumn<ColumnVariant>(column.get());
        if (!column_variant)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", column->getName(), getName());

        const auto & variant_types = variant_type->getVariants();
        /// A `Variant` may declare at most `ColumnVariant::MAX_NESTED_COLUMNS` alternatives, which is
        /// `Discriminator`'s maximum, so the count always fits a `Discriminator`.
        const auto num_variants = static_cast<ColumnVariant::Discriminator>(column_variant->getNumVariants());

        Columns new_variants;
        new_variants.reserve(num_variants);

        for (ColumnVariant::Discriminator local_discr = 0; local_discr < num_variants; ++local_discr)
        {
            const ColumnPtr & sub_column = column_variant->getVariantPtrByLocalDiscriminator(local_discr);
            const DataTypePtr & sub_type = variant_types[column_variant->globalDiscriminatorByLocal(local_discr)];

            /// `ColumnVariant` keeps an empty subcolumn for every declared alternative, even ones with
            /// no rows in the current block. Such arms carry no data to flip, so push them unchanged.
            if (sub_column->empty())
            {
                new_variants.push_back(sub_column);
                continue;
            }

            ColumnPtr flipped;
            if (checkAndGetDataType<DataTypeTuple>(sub_type.get()))
            {
                flipped = executeForPoint(sub_column);
            }
            else if (const auto * array_type = checkAndGetDataType<DataTypeArray>(sub_type.get()))
            {
                flipped = executeForArray(sub_column, array_type);
            }
            else
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal variant type {} of argument of function {}",
                    sub_type->getName(),
                    getName());
            }

            new_variants.push_back(std::move(flipped));
        }

        return ColumnVariant::create(
            column_variant->getLocalDiscriminatorsPtr(),
            column_variant->getOffsetsPtr(),
            new_variants,
            column_variant->getLocalToGlobalDiscriminatorsMapping());
    }

    [[nodiscard]] ColumnPtr executeForPoint(const ColumnPtr & column) const
    {
        const auto * column_tuple = checkAndGetColumn<ColumnTuple>(column.get());
        if (!column_tuple)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", column->getName(), getName());

        const auto & tuple_columns = column_tuple->getColumns();

        if (tuple_columns.size() != 2)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} expects all Tuple elements to have exactly 2 values (x, y), but found a Tuple with {} elements",
                getName(),
                tuple_columns.size());

        for (size_t i = 0; i < 2; ++i)
        {
            const auto * float_col = checkAndGetColumn<ColumnFloat64>(tuple_columns[i].get());
            const auto * const_float_col = checkAndGetColumnConstData<ColumnFloat64>(tuple_columns[i].get());

            if (!float_col && !const_float_col)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} expects tuple elements to be Float64, but element {} has type {}",
                    getName(),
                    i + 1,
                    tuple_columns[i]->getName());
        }

        Columns new_columns = {tuple_columns[1], tuple_columns[0]};
        return ColumnTuple::create(new_columns);
    }

    ColumnPtr executeForArray(const ColumnPtr & column, const DataTypeArray * array_type) const
    {
        const auto * column_array = checkAndGetColumn<ColumnArray>(column.get());
        if (!column_array)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", column->getName(), getName());

        const auto & nested_type = array_type->getNestedType();
        const auto & nested_column = column_array->getDataPtr();

        ColumnPtr result_nested;

        if (checkAndGetDataType<DataTypeTuple>(nested_type.get()))
        {
            result_nested = executeForPoint(nested_column);
        }
        else if (const auto * nested_array = checkAndGetDataType<DataTypeArray>(nested_type.get()))
        {
            result_nested = executeForArray(nested_column, nested_array);
        }
        else if (const auto * nested_variant = checkAndGetDataType<DataTypeVariant>(nested_type.get());
            nested_variant && array_type->getCustomName() && array_type->getCustomName()->getName() == "GeometryCollection")
        {
            /// The members of a `GeometryCollection` are a `Variant` of the other geometries: each of them is flipped.
            result_nested = executeForVariant(nested_column, nested_variant);
        }
        else
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal nested type {} of argument of function {}",
                nested_type->getName(),
                getName());
        }

        auto offsets_column = column_array->getOffsetsPtr();
        auto result = ColumnArray::create(result_nested, offsets_column);
        return result;
    }
};

REGISTER_FUNCTION(FlipCoordinates)
{
    FunctionDocumentation::Description description = R"(
Flips the x and y coordinates of geometric objects. This operation swaps latitude and longitude, which is useful for converting between different coordinate systems or correcting coordinate order.

For a Point, it swaps the x and y coordinates. For complex geometries (MultiPoint, LineString, Polygon, MultiPolygon, Ring, MultiLineString, GeometryCollection), it recursively applies the transformation to each coordinate pair.

The function supports both individual geometry types (Point, MultiPoint, Ring, Polygon, MultiPolygon, LineString, MultiLineString, GeometryCollection) and the Geometry variant type.
A `String` with WKT or WKB is taken as a geometry too, and the result for it is `Geometry`.
)";
    FunctionDocumentation::Syntax syntax = "flipCoordinates(geometry)";
    FunctionDocumentation::Arguments arguments = {
        {"geometry", "The geometry to transform. Supported types: Point (Tuple(Float64, Float64)), MultiPoint (Array(Point)), Ring (Array(Point)), Polygon (Array(Ring)), MultiPolygon (Array(Polygon)), LineString (Array(Point)), MultiLineString (Array(LineString)), or Geometry (a variant containing any of these types)."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The geometry with flipped coordinates. The return type matches the input type.", {"Point", "MultiPoint", "Ring", "Polygon", "MultiPolygon", "LineString", "MultiLineString", "Geometry"}};
    FunctionDocumentation::Examples examples = {
        {"basic_point",
         "SELECT flipCoordinates((1.0, 2.0));",
         "(2,1)"},
        {"ring",
         "SELECT flipCoordinates([(1.0, 2.0), (3.0, 4.0)]);",
         "[(2,1),(4,3)]"},
        {"polygon",
         "SELECT flipCoordinates([[(1.0, 2.0), (3.0, 4.0)], [(5.0, 6.0), (7.0, 8.0)]]);",
         "[[(2,1),(4,3)],[(6,5),(8,7)]]"},
        {"geometry_wkt",
         "SELECT flipCoordinates(readWkt('POINT(10 20)'));",
         "(20,10)"},
        {"geometry_polygon_wkt",
         "SELECT flipCoordinates(readWkt('POLYGON((0 0, 5 0, 5 5, 0 5, 0 0))'));",
         "[[(0,0),(0,5),(5,5),(5,0),(0,0)]]"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 11};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;

    FunctionDocumentation function_documentation = {
        .description = description,
        .syntax = syntax,
        .arguments = arguments,
        .returned_value = returned_value,
        .examples = examples,
        .introduced_in = introduced_in,
        .category = category
    };

    factory.registerFunction<FunctionFlipCoordinates>(function_documentation);
    registerPostGISAliases(factory, FunctionFlipCoordinates::name, {"ST_FlipCoordinates"});
}

}
