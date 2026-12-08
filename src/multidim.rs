//! Multidimensional arrays (15e): an n-dimensional array is n nested Lists, its dimensions the
//! plan's type where Postgres's are each value's own. Clients get the element type's array type,
//! one dimension or many: RowDescription from the innermost list, the text with array_out's
//! braces (pgtypes write_array), the binary with array_send's dimension each.

use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::kernels::cmp::not_distinct;
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::compute::{cast, filter, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::types::ToSqlText;
use tokio_postgres::types::ToSql;

/// The dimensions of a list type: nested lists' depth, 0 for a scalar.
pub fn ndims(ty: &DataType) -> usize {
    match ty {
        DataType::List(item) => 1 + ndims(item.data_type()),
        _ => 0,
    }
}

/// A list of lists' field as the one-dimensional list of its innermost elements, keeping its name
/// and metadata: the type clients are told it has.
pub fn flat_field(field: &FieldRef) -> FieldRef {
    let mut item = match field.data_type() {
        DataType::List(item) => item,
        _ => return Arc::clone(field),
    };
    while let DataType::List(inner) = item.data_type() {
        item = inner;
    }
    Arc::new(
        Field::new(
            field.name(),
            DataType::List(Arc::clone(item)),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
    )
}

/// A list of lists' type as the one-dimensional list of its innermost elements.
pub fn flat_type(ty: &DataType) -> DataType {
    flat_field(&Arc::new(Field::new("", ty.clone(), true)))
        .data_type()
        .clone()
}

/// `field`, a one-dimensional list's, as an `ndims`-dimensional one's: the lists DataFusion's
/// make_array nests, keeping the field's name and metadata.
pub fn nested_field(field: &FieldRef, ndims: usize) -> FieldRef {
    let ty = nested_type(field.data_type(), ndims);
    Arc::new(
        Field::new(field.name(), ty, field.is_nullable()).with_metadata(field.metadata().clone()),
    )
}

/// `ty`, a one-dimensional list type, as the `ndims`-dimensional one.
pub fn nested_type(ty: &DataType, ndims: usize) -> DataType {
    let mut ty = ty.clone();
    for _ in 1..ndims {
        ty = DataType::List(Arc::new(Field::new_list_field(ty, true)));
    }
    ty
}

/// `flat`'s rows, lists of their elements in row-major order, as `ndims` nested lists, each
/// row's of the lengths `dims` gives: none for an empty or NULL row.
pub fn nest(flat: ArrayRef, dims: &[Vec<usize>], ndims: usize) -> DfResult<ArrayRef> {
    if ndims < 2 {
        return Ok(flat);
    }
    let flat = flat.as_list::<i32>();
    // The offsets of the lists each depth down, the rows' first.
    let mut levels: Vec<Vec<i32>> = vec![vec![0]; ndims];
    for dims in dims {
        let mut lists = 1;
        for (depth, offsets) in levels.iter_mut().enumerate() {
            let len = dims.get(depth).copied().unwrap_or(0);
            for _ in 0..lists {
                let end = offsets[offsets.len() - 1] + len as i32;
                offsets.push(end);
            }
            lists *= len;
        }
    }
    let DataType::List(item) = flat.data_type() else {
        unreachable!("nest takes lists");
    };
    let innermost = levels.pop().expect("two levels or more");
    let mut array: ArrayRef = Arc::new(ListArray::try_new(
        Arc::clone(item),
        OffsetBuffer::new(innermost.into()),
        Arc::clone(flat.values()),
        None,
    )?);
    while let Some(offsets) = levels.pop() {
        let nulls = levels.is_empty().then(|| flat.nulls().cloned()).flatten();
        array = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(array.data_type().clone(), true)),
            OffsetBuffer::new(offsets.into()),
            array,
            nulls,
        )?);
    }
    Ok(array)
}

/// `array` as the type its function promised, `ty`: a list's element field carries marks
/// (numeric's text), which a nested list's type holds and some lists' values are made without
/// (numeric.rs strata_numeric_array); DataFusion checks a result's type against the promise.
pub fn as_promised(array: ArrayRef, ty: &DataType) -> DfResult<ArrayRef> {
    Ok(match array.data_type() == ty {
        true => array,
        false => cast(&array, ty)?,
    })
}

/// `array`'s lists, of any dimensions, with `f` of their innermost values in place of them.
pub fn map_elements(
    array: &ArrayRef,
    f: &dyn Fn(&ArrayRef) -> DfResult<ArrayRef>,
) -> DfResult<ArrayRef> {
    let DataType::List(item) = array.data_type() else {
        return f(array);
    };
    let list = array.as_list::<i32>();
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        map_elements(list.values(), f)?,
        list.nulls().cloned(),
    )?))
}

/// `schema` with each multidimensional array's field as its elements' one-dimensional list's.
pub fn flat_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        (schema.fields().iter()).map(flat_field).collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

/// `lists`, n nested lists, as one list of each row's innermost elements in row-major order,
/// and each row's dimensions: an array with no elements has none, as Postgres's empty array.
pub fn flatten(lists: &ListArray) -> DfResult<(ListArray, Vec<Vec<i32>>)> {
    let mut offsets: Vec<usize> = lists.offsets().iter().map(|&o| o as usize).collect();
    let mut dims: Vec<Vec<i32>> = offsets
        .windows(2)
        .map(|w| vec![(w[1] - w[0]) as i32])
        .collect();
    let mut level: ArrayRef = Arc::clone(lists.values());
    while let DataType::List(_) = level.data_type() {
        let inner = level.as_list::<i32>();
        let inner_offsets = inner.offsets();
        for (row, w) in offsets.windows(2).enumerate() {
            if w[1] > w[0] {
                let first = inner_offsets[w[0] + 1] - inner_offsets[w[0]];
                dims[row].push(first);
            }
        }
        offsets = (offsets.iter())
            .map(|&o| inner_offsets[o] as usize)
            .collect();
        level = Arc::clone(inner.values());
    }
    for dims in &mut dims {
        if dims.contains(&0) {
            dims.clear();
        }
    }
    let flat = flat_field(&Arc::new(Field::new("", lists.data_type().clone(), true)));
    let DataType::List(item) = flat.data_type() else {
        unreachable!("a list's flat field is a list");
    };
    let offsets = (offsets.iter())
        .map(|&o| i32::try_from(o).map_err(|e| DataFusionError::External(Box::new(e))))
        .collect::<DfResult<Vec<_>>>()?;
    let flat = ListArray::try_new(
        Arc::clone(item),
        OffsetBuffer::new(offsets.into()),
        level,
        lists.nulls().cloned(),
    )?;
    Ok((flat, dims))
}

/// arrow-pg's binary of one value, which its list encoder writes for each element type.
struct Captured(BytesMut);

impl arrow_pg::encoder::Encoder for Captured {
    type Item = Vec<u8>;

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        value
            .to_sql(pg_field.datatype(), &mut self.0)
            .map(drop)
            .map_err(PgWireError::ApiError)
    }

    fn take_row(&mut self) -> Self::Item {
        self.0.split().to_vec()
    }
}

/// One-dimensional binary arrays of `flat` as the rest of the rows' columns are sent
/// (pgtypes::for_fields, timezone::infinities, arrow-pg), then given `dims`.
fn binary(flat: ListArray, dims: &[Vec<i32>], info: &FieldInfo) -> DfResult<BinaryArray> {
    let field = Field::new("", flat.data_type().clone(), true);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(flat)])?;
    let infos = [info.clone()];
    let batch = crate::pgtypes::for_fields(batch, &infos)?;
    let batch = crate::timezone::infinities(batch, &infos)?;
    let column = batch.column(0);
    let one = |row: usize| -> DfResult<Vec<u8>> {
        if let Some(bytes) = column.as_binary_opt::<i32>() {
            return Ok(bytes.value(row).to_vec());
        }
        let mut captured = Captured(BytesMut::new());
        let value = column.as_list::<i32>().value(row);
        arrow_pg::list_encoder::encode_list(&mut captured, value, info)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(arrow_pg::encoder::Encoder::take_row(&mut captured))
    };
    (0..column.len())
        .map(|row| {
            if column.is_null(row) {
                return Ok(None);
            }
            let bytes = one(row)?;
            // array_send's header: dimensions, has-nulls, element oid, then a length and a
            // lower bound for each dimension; the one-dimensional array's 20 bytes.
            if dims[row].is_empty() {
                // Postgres's empty array has no dimensions: its header alone.
                let mut out = BytesMut::with_capacity(12);
                out.put_i32(0);
                out.put_i32(0);
                out.extend_from_slice(&bytes[8..12]);
                return Ok(Some(out.to_vec()));
            }
            let mut out = BytesMut::with_capacity(bytes.len() + 8 * dims[row].len());
            out.put_i32(dims[row].len() as i32);
            out.extend_from_slice(&bytes[4..12]);
            for &dim in &dims[row] {
                out.put_i32(dim);
                out.put_i32(1);
            }
            out.extend_from_slice(&bytes[20..]);
            Ok(Some(out.to_vec()))
        })
        .collect()
}

/// `batch`'s multidimensional arrays in the form `fields` give: array_out's text, or
/// array_send's binary. A batch without them is sent as it is.
pub fn for_fields(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    // In binary, a one-dimensional column holding an empty array too: arrow-pg sends it as one
    // dimension of length 0, where array_send's has none.
    let empty = |c: &ArrayRef| {
        let list = c.as_list::<i32>();
        (0..list.len()).any(|row| list.is_valid(row) && list.value_length(row) == 0)
    };
    let nested = |i: usize, c: &ArrayRef| match ndims(c.data_type()) {
        0 => false,
        1 => {
            fields
                .get(i)
                .is_some_and(|f| f.format() == FieldFormat::Binary)
                && empty(c)
        }
        _ => true,
    };
    if !batch
        .columns()
        .iter()
        .enumerate()
        .any(|(i, c)| nested(i, c))
    {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut new_fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    let mut columns = batch.columns().to_vec();
    for (i, column) in columns.iter_mut().enumerate() {
        let Some(info) = fields.get(i).filter(|_| nested(i, column)) else {
            continue;
        };
        let (ty, array): (DataType, ArrayRef) = match info.format() {
            FieldFormat::Binary => {
                let (flat, dims) = flatten(column.as_list::<i32>())?;
                (DataType::Binary, Arc::new(binary(flat, &dims, info)?))
            }
            FieldFormat::Text => {
                let options = info.format_options();
                let texts = crate::pgtypes::arrays_in_style(column, options.as_ref())?;
                (DataType::Utf8, Arc::new(texts))
            }
        };
        *column = array;
        new_fields[i] = Arc::new(Field::new(new_fields[i].name(), ty, true));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

/// `strata_array_slice(array, lower, upper, ...)`: Postgres's slice of an array, a lower and an
/// upper bound for each of its first dimensions, the rest whole (the SQL planner's
/// array_subscripts). Each bound is clamped to the array's; a dimension sliced empty, or more
/// bounds than dimensions, is the empty array, and a NULL bound NULL.
pub fn slice_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Slice {
        signature: Signature::variadic_any(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Slice {
    signature: Signature,
}

impl ScalarUDFImpl for Slice {
    fn name(&self) -> &str {
        "strata_array_slice"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(arg_types[0].clone())
    }

    /// The array's field, its marks too (numeric's text, varchar(n)'s).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let array = &args.arg_fields[0];
        Ok(Arc::new(
            Field::new(self.name(), array.data_type().clone(), true)
                .with_metadata(array.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let lists = arrays[0].as_list::<i32>();
        let ndims = ndims(lists.data_type());
        let bounds = (arrays[1..].iter())
            .map(|b| {
                Ok(cast(b, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone())
            })
            .collect::<DfResult<Vec<Int64Array>>>()?;
        let sliced = bounds.len() / 2;
        let (flat, dims) = flatten(lists)?;
        let mut indices: Vec<u64> = Vec::new();
        let mut offsets = vec![0_i32];
        let mut new_dims = Vec::with_capacity(lists.len());
        let mut valid = Vec::with_capacity(lists.len());
        for (row, dims) in dims.iter().enumerate() {
            let null = lists.is_null(row) || bounds.iter().any(|b| b.is_null(row));
            valid.push(!null);
            // Each dimension's first and last subscript, from 1.
            let ranges: Vec<(i64, i64)> = (0..ndims)
                .map(|d| {
                    let len = dims.get(d).copied().unwrap_or(0) as i64;
                    match d < sliced {
                        true => (
                            bounds[2 * d].value(row).max(1),
                            bounds[2 * d + 1].value(row).min(len),
                        ),
                        false => (1, len),
                    }
                })
                .collect();
            if null || dims.is_empty() || sliced > ndims || ranges.iter().any(|(l, u)| l > u) {
                new_dims.push(vec![]);
                offsets.push(offsets[offsets.len() - 1]);
                continue;
            }
            // Row-major: a step in a dimension skips the elements of those after it.
            let strides: Vec<i64> = (0..ndims)
                .map(|d| dims[d + 1..].iter().map(|&n| n as i64).product())
                .collect();
            let start = flat.value_offsets()[row] as i64;
            let mut at: Vec<i64> = ranges.iter().map(|(l, _)| *l).collect();
            'elements: loop {
                let index = start
                    + (at.iter().zip(&strides))
                        .map(|(i, s)| (i - 1) * s)
                        .sum::<i64>();
                indices.push(index as u64);
                for d in (0..ndims).rev() {
                    if at[d] < ranges[d].1 {
                        at[d] += 1;
                        continue 'elements;
                    }
                    at[d] = ranges[d].0;
                }
                break;
            }
            new_dims.push(ranges.iter().map(|(l, u)| (u - l + 1) as usize).collect());
            offsets.push(
                i32::try_from(indices.len()).map_err(|e| DataFusionError::External(Box::new(e)))?,
            );
        }
        let values = take(flat.values(), &UInt64Array::from(indices), None)?;
        let DataType::List(item) = flat.data_type() else {
            unreachable!("a flat array is a list");
        };
        let flat: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::new(offsets.into()),
            values,
            Some(NullBuffer::from(valid)),
        )?);
        let out = nest(flat, &new_dims, ndims)?;
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(ScalarValue::List(Arc::new(out.as_list::<i32>().clone())))
            }
            false => ColumnarValue::Array(out),
        })
    }
}

/// Postgres's array_dims: each dimension's bounds as text, `[1:2][1:3]`, NULL for an empty array,
/// where DataFusion's gives a list of the lengths.
pub fn dims_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Dims {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Dims {
    signature: Signature,
}

impl ScalarUDFImpl for Dims {
    fn name(&self) -> &str {
        "array_dims"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let array = args.args[0].to_array(args.number_rows)?;
        let DataType::List(_) = array.data_type() else {
            return datafusion::common::plan_err!("array_dims takes an array");
        };
        let lists = array.as_list::<i32>();
        let (_, dims) = flatten(lists)?;
        let texts: StringArray = (dims.iter().enumerate())
            .map(|(row, dims)| {
                (lists.is_valid(row) && !dims.is_empty())
                    .then(|| dims.iter().map(|n| format!("[1:{n}]")).collect::<String>())
            })
            .collect();
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&texts, 0)?),
            false => ColumnarValue::Array(Arc::new(texts)),
        })
    }
}

/// Postgres's array_ndims: an integer, NULL for an empty array, where DataFusion's counts the
/// list type's dimensions.
pub fn ndims_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Ndims {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Ndims {
    signature: Signature,
}

impl ScalarUDFImpl for Ndims {
    fn name(&self) -> &str {
        "array_ndims"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let array = args.args[0].to_array(args.number_rows)?;
        let DataType::List(_) = array.data_type() else {
            return datafusion::common::plan_err!("array_ndims takes an array");
        };
        let lists = array.as_list::<i32>();
        let (_, dims) = flatten(lists)?;
        let ndims: Int32Array = (dims.iter().enumerate())
            .map(|(row, dims)| {
                (lists.is_valid(row) && !dims.is_empty()).then_some(dims.len() as i32)
            })
            .collect();
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&ndims, 0)?),
            false => ColumnarValue::Array(Arc::new(ndims)),
        })
    }
}

/// `strata_array_of_arrays(list, aggregated)`: a list of arrays as Postgres's next dimension of
/// them, where DataFusion's list keeps arrays of any lengths. ARRAY[...]'s (`aggregated` false)
/// refuses sub-arrays of other dimensions, a NULL one too, and makes empty ones the empty array;
/// array_agg's refuses a NULL one, an empty one and other dimensions, each in its words.
pub fn arrays_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Arrays {
        signature: Signature::any(2, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Arrays {
    signature: Signature,
}

impl ScalarUDFImpl for Arrays {
    fn name(&self) -> &str {
        "strata_array_of_arrays"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(arg_types[0].clone())
    }

    /// The list's field, its marks too (numeric's text, varchar(n)'s).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let list = &args.arg_fields[0];
        Ok(Arc::new(
            Field::new(self.name(), list.data_type().clone(), true)
                .with_metadata(list.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let aggregated = matches!(
            args.args[1],
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        );
        let array = args.args[0].to_array(args.number_rows)?;
        let lists = array.as_list::<i32>();
        let arrays = lists.values().as_list::<i32>();
        let (_, dims) = flatten(arrays)?;
        let refused = |code: &'static str, message: &'static str| -> DataFusionError {
            DataFusionError::External(Box::new(crate::server::Refusal::new(code, message)))
        };
        let mut keep = Vec::with_capacity(arrays.len());
        let mut offsets = vec![0_i32];
        for (row, w) in lists.offsets().windows(2).enumerate() {
            let (start, end) = (w[0] as usize, w[1] as usize);
            let empty = lists.is_valid(row) && (start..end).all(|i| dims[i].is_empty());
            for i in start..end {
                if arrays.is_null(i) {
                    return Err(match aggregated {
                        true => refused("22004", "cannot accumulate null arrays"),
                        false => refused(
                            "2202E",
                            "multidimensional arrays must have array expressions with matching \
                             dimensions",
                        ),
                    });
                }
                // Postgres's first array sets the dimensions, the rest are compared with them.
                if aggregated && i == start && dims[i].is_empty() {
                    return Err(refused("2202E", "cannot accumulate empty arrays"));
                }
                if dims[i] != dims[start] {
                    return Err(match aggregated {
                        true => refused(
                            "2202E",
                            "cannot accumulate arrays of different dimensionality",
                        ),
                        false => refused(
                            "2202E",
                            "multidimensional arrays must have array expressions with matching \
                             dimensions",
                        ),
                    });
                }
                keep.push(!empty);
            }
            let kept = keep.iter().filter(|&&k| k).count();
            offsets.push(i32::try_from(kept).map_err(|e| DataFusionError::External(Box::new(e)))?);
        }
        let values = filter(arrays, &BooleanArray::from(keep))?;
        let DataType::List(item) = lists.data_type() else {
            unreachable!("a list of arrays is a list");
        };
        let out = ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::new(offsets.into()),
            values,
            lists.nulls().cloned(),
        )?;
        let out: ArrayRef = Arc::new(out);
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(ScalarValue::List(Arc::new(out.as_list::<i32>().clone())))
            }
            false => ColumnarValue::Array(out),
        })
    }
}

/// `strata_array_element(array, i, j, ...)`: Postgres's element of an n-dimensional array, a
/// subscript for each dimension (the SQL planner's array_subscripts), NULL past its bounds. It
/// reads the element from the innermost values, where DataFusion's array_element of an array of
/// constants makes each list anew without its element field's marks.
pub fn element_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Element {
        signature: Signature::variadic_any(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Element {
    signature: Signature,
}

impl ScalarUDFImpl for Element {
    fn name(&self) -> &str {
        "strata_array_element"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        let DataType::List(item) = flat_type(&arg_types[0]) else {
            return datafusion::common::plan_err!("strata_array_element takes an array");
        };
        Ok(item.data_type().clone())
    }

    /// The innermost element field's type and marks (numeric's text).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let DataType::List(item) = flat_type(args.arg_fields[0].data_type()) else {
            return datafusion::common::plan_err!("strata_array_element takes an array");
        };
        Ok(Arc::new(
            Field::new(self.name(), item.data_type().clone(), true)
                .with_metadata(item.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let lists = arrays[0].as_list::<i32>();
        let subscripts = (arrays[1..].iter())
            .map(|s| {
                Ok(cast(s, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone())
            })
            .collect::<DfResult<Vec<Int64Array>>>()?;
        let (flat, dims) = flatten(lists)?;
        let indices: UInt64Array = (dims.iter().enumerate())
            .map(|(row, dims)| {
                if lists.is_null(row) || dims.len() != subscripts.len() {
                    return None;
                }
                // Row-major: a step in a dimension skips the elements of those after it.
                let mut index = flat.value_offsets()[row] as i64;
                let mut stride = 1;
                for (d, &len) in dims.iter().enumerate().rev() {
                    let at = subscripts[d]
                        .is_valid(row)
                        .then(|| subscripts[d].value(row))?;
                    if !(1..=len as i64).contains(&at) {
                        return None;
                    }
                    index += (at - 1) * stride;
                    stride *= len as i64;
                }
                Some(index as u64)
            })
            .collect();
        let out = take(flat.values(), &indices, None)?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// `strata_array_assign(array, element, i, j, ...)`: `array` with its element `[i][j]...` set,
/// which the planner makes of `SET a[i] = …` (vendor's subscript_assignment), as Postgres's
/// array_set_element: a NULL subscript refused (22004), a NULL or empty array made one of the
/// element, a one-dimensional array extended with NULLs past its end, subscripts of a
/// multidimensional one within its bounds (2202E), of each of its dimensions (2202E). Where
/// Postgres's array would have a lower bound other than 1 (`a[0]`, a NULL array's `[3]`) or
/// other dimensions than the column's, strata has no such value (4c-2): not supported.
pub fn assign_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Assign {
        signature: Signature::variadic_any(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Assign {
    signature: Signature,
}

/// Postgres's MaxArraySize, the most elements of an array.
const MAX_ARRAY_SIZE: i64 = 134_217_727;

impl ScalarUDFImpl for Assign {
    fn name(&self) -> &str {
        "strata_array_assign"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let array = &args.arg_fields[0];
        Ok(Arc::new(
            Field::new(self.name(), array.data_type().clone(), true)
                .with_metadata(array.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let lists = arrays[0].as_list::<i32>();
        let n = ndims(lists.data_type());
        let (flat, dims) = flatten(lists)?;
        let DataType::List(item) = flat.data_type() else {
            unreachable!("a list's flat field is a list");
        };
        let element = as_promised(Arc::clone(&arrays[1]), item.data_type())?;
        let null = datafusion::arrow::array::new_null_array(item.data_type(), 1);
        let subscripts = (arrays[2..].iter())
            .map(|s| {
                Ok(cast(s, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone())
            })
            .collect::<DfResult<Vec<Int64Array>>>()?;
        let refused = |code: &'static str, message: String| -> DataFusionError {
            DataFusionError::External(Box::new(crate::server::Refusal::new(code, message)))
        };
        let unsupported = |message: &str| -> DataFusionError {
            DataFusionError::External(Box::new(crate::server::Refusal::unsupported(message)))
        };
        // Each element written: (0, an old one), (1, the row's element) or (2, a NULL).
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut offsets = vec![0_i32];
        let mut shapes: Vec<Vec<usize>> = Vec::with_capacity(rows);
        for (row, dim) in dims.iter().enumerate().take(rows) {
            if subscripts.iter().any(|s| s.is_null(row)) {
                return Err(refused(
                    "22004",
                    "array subscript in assignment must not be null".to_owned(),
                ));
            }
            let at: Vec<i64> = subscripts.iter().map(|s| s.value(row)).collect();
            let start = flat.value_offsets()[row] as usize;
            let mut shape: Vec<usize> = match lists.is_valid(row) {
                true => dim.iter().map(|&d| d as usize).collect(),
                false => Vec::new(),
            };
            if shape.is_empty() {
                if at.len() != n {
                    return Err(unsupported(
                        "arrays of other dimensions than the column's are not supported",
                    ));
                }
                if at.iter().any(|&i| i != 1) {
                    return Err(unsupported("arrays with explicit bounds are not supported"));
                }
                picks.push((1, row));
                shape = vec![1; n];
            } else if at.len() != shape.len() {
                return Err(refused(
                    "2202E",
                    "wrong number of array subscripts".to_owned(),
                ));
            } else if let ([i], [len]) = (at.as_slice(), shape.as_slice()) {
                let (i, len) = (*i, *len);
                if i < 1 {
                    return Err(unsupported("arrays with explicit bounds are not supported"));
                }
                if i > MAX_ARRAY_SIZE {
                    return Err(refused(
                        "54000",
                        format!("array size exceeds the maximum allowed ({MAX_ARRAY_SIZE})"),
                    ));
                }
                let end = len.max(i as usize);
                for k in 0..end {
                    picks.push(match k {
                        k if k == i as usize - 1 => (1, row),
                        k if k < len => (0, start + k),
                        _ => (2, 0),
                    });
                }
                shape = vec![end];
            } else {
                // Row-major: a step in a dimension skips the elements of those after it.
                let mut index = 0;
                for (&i, &len) in at.iter().zip(&shape) {
                    if !(1..=len as i64).contains(&i) {
                        return Err(refused("2202E", "array subscript out of range".to_owned()));
                    }
                    index = index * len + (i as usize - 1);
                }
                let total: usize = shape.iter().product();
                for k in 0..total {
                    picks.push(match k == index {
                        true => (1, row),
                        false => (0, start + k),
                    });
                }
            }
            offsets.push(picks.len() as i32);
            shapes.push(shape);
        }
        let values = datafusion::arrow::compute::interleave(
            &[flat.values().as_ref(), element.as_ref(), null.as_ref()],
            &picks,
        )?;
        let flat = ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::new(offsets.into()),
            values,
            None,
        )?;
        let out = as_promised(nest(Arc::new(flat), &shapes, n)?, lists.data_type())?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// `strata_array_flatten(array)`: an array's elements, of all its dimensions, as one dimension's,
/// as Postgres's unnest and `@>` read them. DataFusion's flatten takes out one dimension, and of
/// an array of constants makes the list anew without its element field's marks.
pub fn flatten_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Flatten {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Flatten {
    signature: Signature,
}

impl ScalarUDFImpl for Flatten {
    fn name(&self) -> &str {
        "strata_array_flatten"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(flat_type(&arg_types[0]))
    }

    /// The innermost elements' list, the array's marks too (varchar(n)'s, numeric's text).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let flat = flat_field(&args.arg_fields[0]);
        Ok(Arc::new(flat.as_ref().clone().with_name(self.name())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let array = args.args[0].to_array(args.number_rows)?;
        let (flat, _) = flatten(array.as_list::<i32>())?;
        let out = as_promised(Arc::new(flat), args.return_field.data_type())?;
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(ScalarValue::List(Arc::new(out.as_list::<i32>().clone())))
            }
            false => ColumnarValue::Array(out),
        })
    }
}

/// Postgres's array_cmp of two arrays of any dimensions, as -1, 0 or 1 for each row (NULL where
/// either is): their elements in row-major order, `cmp` of the one-dimensional lists of them;
/// then the dimensions' count, then their lengths.
pub fn compare(
    left: &ArrayRef,
    right: &ArrayRef,
    cmp: &dyn Fn(&ArrayRef, &ArrayRef) -> DfResult<Int32Array>,
) -> DfResult<Int32Array> {
    let (l, l_dims) = flatten(left.as_list::<i32>())?;
    let (r, r_dims) = flatten(right.as_list::<i32>())?;
    let (l, r): (ArrayRef, ArrayRef) = (Arc::new(l), Arc::new(r));
    let r = cast(&r, l.data_type())?;
    let order = cmp(&l, &r)?;
    Ok((0..order.len())
        .map(|i| {
            let order = order.is_valid(i).then(|| order.value(i))?;
            Some(match order {
                0 => match l_dims[i].len().cmp(&r_dims[i].len()) {
                    std::cmp::Ordering::Equal => l_dims[i].cmp(&r_dims[i]) as i32,
                    other => other as i32,
                },
                order => order,
            })
        })
        .collect())
}

/// `strata_array_cat(left, right)`: Postgres's array_cat (`||` of arrays) where either is
/// multidimensional: a NULL or empty array the other, arrays of the same dimensions one after
/// the other along the first, an array of one dimension fewer an element before or after the
/// other's; any other shapes refused (2202E). DataFusion's would take a NULL for an empty
/// sub-array and make arrays of other shapes, `{{1},{}}`.
pub fn cat_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Cat {
        signature: Signature::any(2, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Cat {
    signature: Signature,
}

impl ScalarUDFImpl for Cat {
    fn name(&self) -> &str {
        "strata_array_cat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match ndims(&arg_types[0]) >= ndims(&arg_types[1]) {
            true => arg_types[0].clone(),
            false => arg_types[1].clone(),
        })
    }

    /// The field of the array of more dimensions, its marks too (numeric's text, varchar(n)'s).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let [left, right] = [&args.arg_fields[0], &args.arg_fields[1]];
        let field = match ndims(left.data_type()) >= ndims(right.data_type()) {
            true => left,
            false => right,
        };
        Ok(Arc::new(field.as_ref().clone().with_name(self.name())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let out_ndims = ndims(args.return_field.data_type());
        let incompatible = |detail: String| -> DataFusionError {
            DataFusionError::External(Box::new(
                crate::server::Refusal::new("2202E", "cannot concatenate incompatible arrays")
                    .detail(detail),
            ))
        };
        let (l_ndims, r_ndims) = (ndims(arrays[0].data_type()), ndims(arrays[1].data_type()));
        if l_ndims.abs_diff(r_ndims) > 1 || l_ndims.min(r_ndims) == 0 {
            return Err(match l_ndims.min(r_ndims) {
                0 => DataFusionError::External(Box::new(crate::server::Refusal::new(
                    "22000",
                    "argument must be empty or one-dimensional array",
                ))),
                _ => incompatible(format!(
                    "Arrays of {l_ndims} and {r_ndims} dimensions are not compatible for \
                     concatenation."
                )),
            });
        }
        let (left, right) = (arrays[0].as_list::<i32>(), arrays[1].as_list::<i32>());
        let (l, l_dims) = flatten(left)?;
        let (r, r_dims) = flatten(right)?;
        let r_values = cast(r.values(), l.values().data_type())?;
        let values = datafusion::arrow::compute::concat(&[l.values().as_ref(), r_values.as_ref()])?;
        let r_start = l.values().len() as u64;
        let mut indices: Vec<u64> = Vec::new();
        let mut offsets = vec![0_i32];
        let mut new_dims = Vec::with_capacity(left.len());
        let mut valid = Vec::with_capacity(left.len());
        for row in 0..left.len() {
            let l_range = l.value_offsets()[row] as u64..l.value_offsets()[row + 1] as u64;
            let r_range = r.value_offsets()[row] as u64..r.value_offsets()[row + 1] as u64;
            let (l_null, r_null) = (left.is_null(row), right.is_null(row));
            let (l_empty, r_empty) = (
                l_null || l_dims[row].is_empty(),
                r_null || r_dims[row].is_empty(),
            );
            // Either array alone, which must have the result's dimensions to be held in it.
            let alone = match (l_empty, r_empty) {
                (true, true) => Some((None, l_null && r_null)),
                (false, true) => Some((Some((l_range.clone(), 0, &l_dims[row])), false)),
                (true, false) => Some((Some((r_range.clone(), r_start, &r_dims[row])), false)),
                (false, false) => None,
            };
            let dims = match alone {
                Some((None, null)) => {
                    valid.push(!null);
                    vec![]
                }
                Some((Some((range, start, dims)), _)) => {
                    if dims.len() != out_ndims {
                        return Err(DataFusionError::External(Box::new(
                            crate::server::Refusal::unsupported(format!(
                                "an array of {} dimensions where {out_ndims} are expected is \
                                 not supported",
                                dims.len()
                            )),
                        )));
                    }
                    valid.push(true);
                    indices.extend(range.map(|i| i + start));
                    dims.iter().map(|&n| n as usize).collect()
                }
                None => {
                    let (ld, rd) = (&l_dims[row], &r_dims[row]);
                    let dims: Vec<i32> = match ld.len().cmp(&rd.len()) {
                        std::cmp::Ordering::Equal if ld[1..] == rd[1..] => {
                            [vec![ld[0] + rd[0]], ld[1..].to_vec()].concat()
                        }
                        std::cmp::Ordering::Equal => {
                            return Err(incompatible(
                                "Arrays with differing element dimensions are not compatible \
                                 for concatenation."
                                    .into(),
                            ));
                        }
                        std::cmp::Ordering::Greater if ld[1..] == rd[..] => {
                            [vec![ld[0] + 1], ld[1..].to_vec()].concat()
                        }
                        std::cmp::Ordering::Less if rd[1..] == ld[..] => {
                            [vec![rd[0] + 1], rd[1..].to_vec()].concat()
                        }
                        _ => {
                            return Err(incompatible(
                                "Arrays with differing dimensions are not compatible for \
                                 concatenation."
                                    .into(),
                            ));
                        }
                    };
                    valid.push(true);
                    indices.extend(l_range);
                    indices.extend(r_range.map(|i| i + r_start));
                    dims.iter().map(|&n| n as usize).collect()
                }
            };
            new_dims.push(dims);
            offsets.push(
                i32::try_from(indices.len()).map_err(|e| DataFusionError::External(Box::new(e)))?,
            );
        }
        let values = take(&values, &UInt64Array::from(indices), None)?;
        let DataType::List(item) = l.data_type() else {
            unreachable!("a flat array is a list");
        };
        let flat: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(item),
            OffsetBuffer::new(offsets.into()),
            values,
            Some(NullBuffer::from(valid)),
        )?);
        let out = nest(flat, &new_dims, out_ndims)?;
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(ScalarValue::List(Arc::new(out.as_list::<i32>().clone())))
            }
            false => ColumnarValue::Array(out),
        })
    }
}

/// The array functions of DataFusion's ArrayFn takes the place of.
pub const ARRAY_FUNCTIONS: [&str; 6] = [
    "array_position",
    "array_positions",
    "array_remove",
    "array_replace",
    "array_append",
    "array_prepend",
];

/// `inner`, one of ARRAY_FUNCTIONS, as Postgres's: of a multidimensional array, which its
/// signature refuses, array_replace element by element and the others refused as Postgres
/// refuses them but of a NULL or empty array; array_position's start as Postgres reads it.
pub fn array_function(inner: Arc<ScalarUDF>) -> ScalarUDF {
    ScalarUDF::new_from_impl(ArrayFn {
        inner,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayFn {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ArrayFn {
    /// The argument that is the array: array_prepend's second, the others' first.
    fn list(&self) -> usize {
        usize::from(self.inner.name() == "array_prepend")
    }

    fn nested(&self, types: &[DataType]) -> bool {
        types.get(self.list()).is_some_and(|ty| ndims(ty) > 1)
    }

    /// Of a multidimensional array: array_replace's elements replaced; the others' result of a
    /// NULL or empty array, which Postgres answers before it looks at the dimensions, any other
    /// refused.
    fn nested_call(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let l = &arrays[self.list()];
        let lists = l.as_list::<i32>();
        let (flat, dims) = flatten(lists)?;
        let refusal = |code, message: &str| {
            DataFusionError::External(Box::new(crate::server::Refusal::new(code, message)))
        };
        let searched = |row: usize| lists.is_valid(row) && !dims[row].is_empty();
        let out: ArrayRef = match self.inner.name() {
            "array_replace" => replace(l, &flat, &arrays[1], &arrays[2])?,
            "array_append" | "array_prepend" => match (0..lists.len()).next() {
                Some(row) if searched(row) => {
                    return Err(refusal(
                        "22000",
                        "argument must be empty or one-dimensional array",
                    ));
                }
                // Postgres's one-dimensional array of the element, which the type is not.
                Some(_) => {
                    return Err(refusal(
                        "0A000",
                        &format!(
                            "an array of 1 dimensions where {} are expected is not supported",
                            ndims(l.data_type())
                        ),
                    ));
                }
                None => Arc::clone(l),
            },
            name => {
                if (0..lists.len()).any(searched) {
                    let doing = match name {
                        "array_remove" => "removing elements from",
                        _ => "searching for elements in",
                    };
                    return Err(refusal(
                        "0A000",
                        &format!("{doing} multidimensional arrays is not supported"),
                    ));
                }
                match name {
                    "array_remove" => Arc::clone(l),
                    "array_positions" => Arc::new(ListArray::try_new(
                        Arc::new(Field::new_list_field(DataType::UInt64, true)),
                        OffsetBuffer::new_zeroed(lists.len()),
                        Arc::new(UInt64Array::from(Vec::<u64>::new())),
                        lists.nulls().cloned(),
                    )?),
                    _ => Arc::new(UInt64Array::new_null(lists.len())),
                }
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

impl ScalarUDFImpl for ArrayFn {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// A multidimensional array's others as its innermost elements (array_position's start
    /// unread: nested_call); DataFusion's coercion otherwise.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        if !self.nested(types) {
            let fields: Vec<FieldRef> = (types.iter())
                .map(|ty| Arc::new(Field::new("", ty.clone(), true)))
                .collect();
            return Ok(fields_with_udf(&fields, self.inner.as_ref())?
                .iter()
                .map(|f| f.data_type().clone())
                .collect());
        }
        let DataType::List(item) = flat_type(&types[self.list()]) else {
            unreachable!("a nested list's flat type is a list");
        };
        Ok((types.iter().enumerate())
            .map(|(i, ty)| match i {
                i if i == self.list() => ty.clone(),
                _ => item.data_type().clone(),
            })
            .collect())
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        if !self.nested(types) {
            return self.inner.return_type(types);
        }
        Ok(match self.inner.name() {
            "array_position" => DataType::UInt64,
            "array_positions" => DataType::new_list(DataType::UInt64, true),
            _ => types[self.list()].clone(),
        })
    }

    /// A multidimensional array's edits of its field, its marks too (numeric's text).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let types: Vec<DataType> = (args.arg_fields.iter())
            .map(|f| f.data_type().clone())
            .collect();
        if !self.nested(&types) {
            return self.inner.return_field_from_args(args);
        }
        Ok(match self.inner.name() {
            "array_position" | "array_positions" => {
                Arc::new(Field::new(self.name(), self.return_type(&types)?, true))
            }
            _ => Arc::new((args.arg_fields[self.list()].as_ref().clone()).with_name(self.name())),
        })
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let types: Vec<DataType> = (args.arg_fields.iter())
            .map(|f| f.data_type().clone())
            .collect();
        if self.nested(&types) {
            return self.nested_call(args);
        }
        if self.inner.name() == "array_position" && args.args.len() == 3 {
            args.args[2] = ColumnarValue::Array(start(&args.args)?);
        }
        self.inner.invoke_with_args(args)
    }
}

/// array_position's start as Postgres reads it where it searches, a non-empty array for an
/// element or a NULL among its elements: a NULL one refused (22004), one before the first element
/// from the first, one past the last finding nothing, where DataFusion's refuses both.
fn start(args: &[ColumnarValue]) -> DfResult<ArrayRef> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let (lists, x) = (arrays[0].as_list::<i32>(), &arrays[1]);
    let start = cast(&arrays[2], &DataType::Int64)?;
    let start = start.as_primitive::<Int64Type>();
    let starts = (0..lists.len())
        .map(|row| {
            let list = (lists.is_valid(row).then(|| lists.value(row)))
                .filter(|l| !l.is_empty() && (x.is_valid(row) || l.null_count() > 0));
            let Some(list) = list else {
                return Ok(1);
            };
            if start.is_null(row) {
                return Err(DataFusionError::External(Box::new(
                    crate::server::Refusal::new("22004", "initial position must not be null"),
                )));
            }
            Ok(start.value(row).clamp(1, list.len() as i64 + 1))
        })
        .collect::<DfResult<Vec<i64>>>()?;
    Ok(Arc::new(Int64Array::from(starts)))
}

/// array_replace of a multidimensional array, `flat` its elements: each element not distinct
/// from its row's x replaced by its y, as Postgres replaces NULLs too.
fn replace(l: &ArrayRef, flat: &ListArray, x: &ArrayRef, y: &ArrayRef) -> DfResult<ArrayRef> {
    let values = flat.values();
    // Each element's row: a NULL row's leftover elements the first's, which they keep unseen.
    let mut rows = vec![0u32; values.len()];
    for (row, w) in flat.offsets().windows(2).enumerate() {
        rows[w[0] as usize..w[1] as usize].fill(row as u32);
    }
    let rows = UInt32Array::from(rows);
    let (x, y) = (take(x, &rows, None)?, take(y, &rows, None)?);
    let hit = not_distinct(values, &x)?;
    let replaced = zip(&hit, &y, values)?;
    map_elements(l, &|_| Ok(Arc::clone(&replaced)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;

    fn ints(values: &[i32]) -> ListArray {
        let item = Arc::new(Field::new_list_field(DataType::Int32, true));
        let offsets = OffsetBuffer::from_lengths([values.len()]);
        ListArray::new(
            item,
            offsets,
            Arc::new(Int32Array::from(values.to_vec())),
            None,
        )
    }

    // A row's elements nested to its dimensions and flattened back are the row as it was, its
    // dimensions those it was given; an empty row has none, in a column of any dimensions.
    #[test]
    fn nested_rows_flatten_to_their_elements() {
        let flat: ArrayRef = Arc::new(ints(&[1, 2, 3, 4, 5, 6]));
        let nested = nest(flat, &[vec![2, 3]], 2).unwrap();
        assert_eq!(ndims(nested.data_type()), 2);
        let first = nested.as_list::<i32>().value(0);
        assert_eq!(first.len(), 2);
        assert_eq!(first.as_list::<i32>().value(1).len(), 3);
        let (back, dims) = flatten(nested.as_list::<i32>()).unwrap();
        assert_eq!(dims, vec![vec![2, 3]]);
        assert_eq!(
            back.value(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .values(),
            &[1, 2, 3, 4, 5, 6]
        );
        let empty = nest(Arc::new(ints(&[])), &[vec![]], 3).unwrap();
        assert_eq!(ndims(empty.data_type()), 3);
        assert_eq!(
            flatten(empty.as_list::<i32>()).unwrap().1,
            vec![Vec::<i32>::new()]
        );
    }
}
