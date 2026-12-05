//! num_nulls and num_nonnulls, Postgres's: how many of the arguments, of any types, are NULL or
//! not. A VARIADIC array's elements are arguments here (pgcatalog::spread_variadic).

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct Count {
    nulls: bool,
    signature: Signature,
}

/// num_nulls, and num_nonnulls.
pub fn udfs() -> [ScalarUDF; 2] {
    [true, false].map(|nulls| {
        ScalarUDF::new_from_impl(Count {
            nulls,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
    })
}

impl ScalarUDFImpl for Count {
    fn name(&self) -> &str {
        match self.nulls {
            true => "num_nulls",
            false => "num_nonnulls",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        // Logical: a NULL literal's NullArray has no null buffer.
        let nulls: Vec<_> = (ColumnarValue::values_to_arrays(&args.args)?.iter())
            .map(|a| a.logical_nulls())
            .collect();
        let counts: Int32Array = (0..args.number_rows)
            .map(|row| {
                let nulls = (nulls.iter())
                    .filter(|n| n.as_ref().is_some_and(|n| n.is_null(row)))
                    .count();
                Some(match self.nulls {
                    true => nulls,
                    false => args.args.len() - nulls,
                } as i32)
            })
            .collect();
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&counts, 0)?),
            false => ColumnarValue::Array(Arc::new(counts)),
        })
    }
}
