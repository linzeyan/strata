//! repeat, lpad and rpad over DataFusion's, which build the strings of a whole batch of rows at
//! once: what they come to is known before any is made, and refused past what a string column
//! holds. Postgres makes one row's at a time, and refuses one past its allocation limit.

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion::prelude::SessionContext;

use crate::server::Refusal;

/// MaxAllocSize, the most bytes of one value.
pub const VALUE: usize = 0x3fff_ffff;

/// The most bytes of a batch's strings: what an i32 offset reaches.
const BATCH: usize = i32::MAX as usize;

/// Refuses a batch of `rows` rows whose strings come to `bytes`.
pub fn batch(function: &str, bytes: usize, rows: usize) -> Result<(), Refusal> {
    match bytes <= BATCH {
        true => Ok(()),
        false => Err(Refusal::new("53200", "out of memory").detail(format!(
            "Failed on {function}: {rows} rows computed at once come to more than {BATCH} bytes."
        ))),
    }
}

/// The refusal of a batch whose strings some other function made too long.
pub fn too_long() -> Refusal {
    Refusal::new("53200", "out of memory").detail(format!(
        "The strings of the rows computed at once come to more than {BATCH} bytes."
    ))
}

pub fn install(ctx: &SessionContext) -> DfResult<()> {
    use datafusion::execution::FunctionRegistry;
    for name in ["repeat", "lpad", "rpad"] {
        let inner = FunctionRegistry::udf(ctx, name)?;
        ctx.register_udf(ScalarUDF::new_from_impl(Padded { inner }));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Padded {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for Padded {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.inner.coerce_types(types)
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let repeat = self.name() == "repeat";
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let mut total = 0_usize;
        for row in 0..rows {
            let (Some(string), Some(count)) = (text(&args.args[0], row), int(&args.args[1], row))
            else {
                continue;
            };
            let count = usize::try_from(count).unwrap_or(0);
            let bytes = if repeat {
                string.len().saturating_mul(count)
            } else {
                let widest = match args.args.get(2) {
                    Some(fill) => text(fill, row)
                        .and_then(|f| f.chars().map(char::len_utf8).max())
                        .unwrap_or(0),
                    None => 1,
                };
                match count <= string.len() {
                    true => string.len().min(count * 4),
                    false => string.len() + count.saturating_mul(widest),
                }
            };
            // lpad and rpad allow for the widest character at each place.
            let asked = if repeat {
                bytes
            } else {
                count.saturating_mul(4)
            };
            if asked > VALUE - 4 {
                return Err(refusal(Refusal::new("54000", "requested length too large")));
            }
            total = total.saturating_add(bytes);
        }
        batch(self.name(), total, rows).map_err(refusal)?;
        self.inner.invoke_with_args(args)
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn text(value: &ColumnarValue, row: usize) -> Option<&str> {
    let array = match value {
        ColumnarValue::Scalar(scalar) => return scalar.try_as_str().flatten(),
        ColumnarValue::Array(array) => array,
    };
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(array.as_string_view().value(row)),
        _ => None,
    }
}

fn int(value: &ColumnarValue, row: usize) -> Option<i64> {
    use datafusion::common::ScalarValue;
    match value {
        ColumnarValue::Scalar(ScalarValue::Int64(n)) => *n,
        ColumnarValue::Scalar(_) => None,
        ColumnarValue::Array(array) => {
            let array = array.as_primitive_opt::<Int64Type>()?;
            array.is_valid(row).then(|| array.value(row))
        }
    }
}
