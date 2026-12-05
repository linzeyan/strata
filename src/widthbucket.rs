//! width_bucket, as Postgres 17's three: of float8s, of numerics, and of an array of thresholds.
//! Function resolution (resolution.rs) has already cast the arguments to the chosen one's types:
//! float8s, numeric's text, or an operand and a list of one element type.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, ListArray, make_comparator};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int32Type};
use datafusion::common::{DataFusionError, Result as DfResult, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::numeric::Num;
use crate::server::Refusal;

#[derive(Debug, PartialEq, Eq, Hash)]
struct WidthBucket {
    signature: Signature,
}

pub fn udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(WidthBucket {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ScalarUDFImpl for WidthBucket {
    fn name(&self) -> &str {
        "width_bucket"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match types {
            // float8s, as resolution made the arguments of the float8 one.
            [DataType::Float64, DataType::Float64, DataType::Float64, _] => Ok(vec![
                DataType::Float64,
                DataType::Float64,
                DataType::Float64,
                DataType::Int32,
            ]),
            // The numeric one's: numeric's text, or a literal's or a numeric(p, s)'s decimal,
            // whose text keeps its scale.
            [_, _, _, _] => Ok(vec![
                DataType::Utf8,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Int32,
            ]),
            [_, DataType::List(_) | DataType::Null] => Ok(types.to_vec()),
            _ => plan_err!("width_bucket of {types:?}"),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        // numeric[]'s thresholds, numeric's text, compared by their keys: by value.
        let numeric = (args.arg_fields.get(1))
            .is_some_and(|f| crate::pgtypes::is_numeric_list(f.data_type()));
        let out = match arrays.as_slice() {
            [operand, thresholds] if numeric => {
                let lists = thresholds.as_list::<i32>();
                let keys = ListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Binary, true)),
                    lists.offsets().clone(),
                    crate::numeric::keys(lists.values())?,
                    lists.nulls().cloned(),
                )?;
                of_thresholds(
                    &crate::numeric::keys(operand)?,
                    &(Arc::new(keys) as ArrayRef),
                )?
            }
            [operand, thresholds] => of_thresholds(operand, thresholds)?,
            [operand, b1, b2, count] if *operand.data_type() == DataType::Utf8 => {
                of_numerics([operand, b1, b2], count)?
            }
            [operand, b1, b2, count] => of_floats([operand, b1, b2], count)?,
            _ => return plan_err!("width_bucket takes 2 or 4 arguments"),
        };
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&out, 0)?)
            }
            false => ColumnarValue::Array(Arc::new(out)),
        })
    }
}

/// width_bucket_float8: the quotient computed in floats, halved where the span overflows, and
/// truncated; one that rounds to `count` is the last bucket.
fn float_bucket(operand: f64, b1: f64, b2: f64, count: i32) -> Result<i32, Refusal> {
    let refuse = |m: &str| Err(Refusal::new("2201G", m));
    if count <= 0 {
        return refuse("count must be greater than zero");
    }
    if operand.is_nan() || b1.is_nan() || b2.is_nan() {
        return refuse("operand, lower bound, and upper bound cannot be NaN");
    }
    if b1.is_infinite() || b2.is_infinite() {
        return refuse("lower and upper bounds must be finite");
    }
    let past = || {
        count
            .checked_add(1)
            .ok_or_else(|| Refusal::new("22003", "integer out of range"))
    };
    let (from, to, x) = if b1 < b2 {
        if operand < b1 {
            return Ok(0);
        }
        if operand >= b2 {
            return past();
        }
        (b1, b2, operand)
    } else if b1 > b2 {
        if operand > b1 {
            return Ok(0);
        }
        if operand <= b2 {
            return past();
        }
        // Reversed: the distance from b1 down, over the span down to b2.
        (-b1, -b2, -operand)
    } else {
        return refuse("lower bound cannot equal upper bound");
    };
    let quotient = match (to - from).is_infinite() {
        false => f64::from(count) * ((x - from) / (to - from)),
        true => f64::from(count) * ((x / 2.0 - from / 2.0) / (to / 2.0 - from / 2.0)),
    };
    Ok((quotient as i32).min(count - 1) + 1)
}

fn of_floats(bounds: [&ArrayRef; 3], count: &ArrayRef) -> DfResult<Int32Array> {
    let [operand, b1, b2] = bounds.map(|a| a.as_primitive::<Float64Type>());
    let count = count.as_primitive::<Int32Type>();
    (0..operand.len())
        .map(|i| {
            if operand.is_null(i) || b1.is_null(i) || b2.is_null(i) || count.is_null(i) {
                return Ok(None);
            }
            float_bucket(operand.value(i), b1.value(i), b2.value(i), count.value(i)).map(Some)
        })
        .collect::<Result<_, _>>()
        .map_err(refusal)
}

fn of_numerics(bounds: [&ArrayRef; 3], count: &ArrayRef) -> DfResult<Int32Array> {
    let [operand, b1, b2] = bounds.map(|a| a.as_string::<i32>());
    let count = count.as_primitive::<Int32Type>();
    (0..operand.len())
        .map(|i| {
            if operand.is_null(i) || b1.is_null(i) || b2.is_null(i) || count.is_null(i) {
                return Ok(None);
            }
            let [operand, b1, b2] = [operand, b1, b2].map(|a| Num::parse(a.value(i)));
            crate::numeric::width_bucket(&operand?, &b1?, &b2?, count.value(i)).map(Some)
        })
        .collect::<Result<_, _>>()
        .map_err(refusal)
}

/// width_bucket_array: how many of the thresholds, in ascending order, are at most the operand,
/// by a binary search in the element type's order (floats' NaN last, as Postgres's).
fn of_thresholds(operand: &ArrayRef, thresholds: &ArrayRef) -> DfResult<Int32Array> {
    let Some(lists) = thresholds.as_list_opt::<i32>() else {
        // NULL::int[]: every bucket is NULL.
        return Ok(Int32Array::new_null(operand.len()));
    };
    if matches!(lists.value_type(), DataType::List(_)) {
        return Err(refusal(Refusal::new(
            "2202E",
            "thresholds must be one-dimensional array",
        )));
    }
    let mut out = Int32Array::builder(operand.len());
    for i in 0..operand.len() {
        if operand.is_null(i) || lists.is_null(i) {
            out.append_null();
            continue;
        }
        let values = lists.value(i);
        if values.null_count() > 0 {
            return Err(refusal(Refusal::new(
                "22004",
                "thresholds array must not contain NULLs",
            )));
        }
        let compare = make_comparator(operand.as_ref(), values.as_ref(), SortOptions::default())?;
        let (mut left, mut right) = (0, values.len());
        while left < right {
            let mid = (left + right) / 2;
            match compare(i, mid).is_lt() {
                true => right = mid,
                false => left = mid + 1,
            }
        }
        out.append_value(left as i32);
    }
    Ok(out.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Postgres 17's answers: the last bucket where the quotient rounds to count, the halved span
    // where it overflows, reversed bounds.
    #[test]
    fn float_buckets_are_postgres() {
        assert_eq!(float_bucket(5.35, 0.024, 10.06, 5).ok(), Some(3));
        assert_eq!(float_bucket(5.0, 10.0, 0.0, 5).ok(), Some(3));
        assert_eq!(float_bucket(10.0, 10.0, 0.0, 5).ok(), Some(1));
        assert_eq!(float_bucket(0.0, 10.0, 0.0, 5).ok(), Some(6));
        assert_eq!(float_bucket(1e300, -1e308, 1e308, 10).ok(), Some(6));
        assert_eq!(float_bucket(f64::INFINITY, 0.0, 1.0, 5).ok(), Some(6));
        assert!(float_bucket(2.0, 0.0, 1.0, i32::MAX).is_err());
    }
}
