// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use arrow::compute::kernels::cast_utils::{
    IntervalParseConfig, IntervalUnit, parse_interval_month_day_nano_config,
};
use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType, Field, FieldRef, i256,
};
use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, Signed, ToPrimitive};
use datafusion_common::{
    DFSchema, DataFusionError, Result, ScalarValue, internal_datafusion_err,
    not_impl_err, plan_err,
};
use datafusion_expr::expr::{BinaryExpr, Cast, Placeholder, ScalarFunction};
use datafusion_expr::planner::PlannerResult;
use datafusion_expr::{Expr, ExprSchemable, Operator, ReturnFieldArgs, lit};
use log::debug;
use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, Interval, Spanned, UnaryOperator, Value,
    ValueWithSpan,
};
use sqlparser::parser::ParserError::ParserError;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Neg;
use std::str::FromStr;
use std::sync::Arc;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn parse_value(
        &self,
        value: Value,
        param_data_types: &[Option<FieldRef>],
    ) -> Result<Expr> {
        let value_is_hex = matches!(value, Value::HexStringLiteral(_));
        match value {
            Value::Number(n, _) => self.parse_sql_number(&n, false),
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(lit(s)),
            Value::Null => Ok(Expr::Literal(ScalarValue::Null, None)),
            Value::Boolean(n) => Ok(lit(n)),
            Value::Placeholder(param) => {
                match Self::create_placeholder_expr(param, param_data_types)? {
                    Expr::Placeholder(mut p) if p.field.is_none() => {
                        p.field = self.declared(&p.id).or_else(|| {
                            let typed = self.typed_parameters.lock().ok()?;
                            typed.get(&p.id).cloned()
                        });
                        Ok(Expr::Placeholder(p))
                    }
                    e => Ok(e),
                }
            }
            // strata: Postgres's bit string constants, `B'1010'` and `X'1F'`, read by bit_in
            // (strata's bits.rs), which takes the b or x before the digits.
            Value::SingleQuotedByteStringLiteral(s) | Value::HexStringLiteral(s)
                if let Some(bit_in) = self.context_provider.get_function_meta("strata_bit_in") =>
            {
                let prefix = match value_is_hex {
                    true => "x",
                    false => "b",
                };
                Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                    bit_in,
                    vec![lit(format!("{prefix}{s}"))],
                )))
            }
            Value::HexStringLiteral(s) => {
                if let Some(v) = try_decode_hex_literal(&s) {
                    Ok(lit(v))
                } else {
                    plan_err!("Invalid HexStringLiteral '{s}'")
                }
            }
            Value::DollarQuotedString(s) => Ok(lit(s.value)),
            Value::EscapedStringLiteral(s) => Ok(lit(s)),
            _ => plan_err!("Unsupported Value '{value:?}'"),
        }
    }

    /// strata: the type the client declared parameter `id` of in Parse (server.rs's
    /// strata_declared), which Postgres plans it as: `pg_typeof($1)` of an int4 is integer.
    pub(crate) fn declared(&self, id: &str) -> Option<FieldRef> {
        let hook = self.context_provider.get_function_meta("strata_declared")?;
        let id = ScalarValue::from(id);
        let field = (hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &[],
            scalar_arguments: &[Some(&id)],
        }))
        .ok()?;
        (!field.data_type().is_null()).then_some(field)
    }

    /// Parse number in sql string, convert to Expr::Literal
    pub(super) fn parse_sql_number(
        &self,
        unsigned_number: &str,
        negative: bool,
    ) -> Result<Expr> {
        let signed_number: Cow<str> = if negative {
            Cow::Owned(format!("-{unsigned_number}"))
        } else {
            Cow::Borrowed(unsigned_number)
        };

        // Try to parse as i64 first, then u64 if negative is false, then decimal or f64

        if let Ok(n) = signed_number.parse::<i64>() {
            return Ok(lit(n));
        }

        if !negative && let Ok(n) = unsigned_number.parse::<u64>() {
            return Ok(lit(n));
        }

        if self.options.parse_float_as_decimal {
            parse_decimal(unsigned_number, negative)
        } else {
            signed_number.parse::<f64>().map(lit).map_err(|_| {
                DataFusionError::from(ParserError(format!(
                    "Cannot parse {signed_number} as f64"
                )))
            })
        }
    }

    /// Create a placeholder expression
    /// Both named (`$foo`) and positional (`$1`, `$2`, ...) placeholder styles are supported.
    fn create_placeholder_expr(
        param: String,
        param_data_types: &[Option<FieldRef>],
    ) -> Result<Expr> {
        // Try to parse the placeholder as a number. If the placeholder does not have a valid
        // positional value, assume we have a named placeholder.
        let index = param[1..].parse::<usize>();
        let idx = match index {
            Ok(0) => {
                return plan_err!(
                    "Invalid placeholder, zero is not a valid index: {param}"
                );
            }
            Ok(index) => index - 1,
            Err(_) => {
                return if param_data_types.is_empty() {
                    Ok(Expr::Placeholder(Placeholder::new_with_field(param, None)))
                } else {
                    // FIXME: This branch is shared by params from PREPARE and CREATE FUNCTION, but
                    // only CREATE FUNCTION currently supports named params. For now, we rewrite
                    // these to positional params.
                    let named_param_pos = param_data_types.iter().position(|v| {
                        v.as_ref().is_some_and(|field| field.name() == &param[1..])
                    });
                    match named_param_pos {
                        Some(pos) => Ok(Expr::Placeholder(Placeholder::new_with_field(
                            format!("${}", pos + 1),
                            param_data_types.get(pos).and_then(|v| v.clone()),
                        ))),
                        None => plan_err!("Unknown placeholder: {param}"),
                    }
                };
            }
        };
        // Check if the placeholder is in the parameter list
        // FIXME: In the CREATE FUNCTION branch, param_type = None should raise an error
        let param_type = param_data_types.get(idx).and_then(|v| v.clone());
        // Data type of the parameter
        debug!("type of param {param} param_data_types[idx]: {param_type:?}");

        Ok(Expr::Placeholder(Placeholder::new_with_field(
            param, param_type,
        )))
    }

    pub(super) fn sql_array_literal(
        &self,
        elements: Vec<SQLExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // strata: the statement's context, whose outer queries' columns an element may read
        // (`unnest(ARRAY[t.a, t.b])` after t in FROM, `(SELECT ARRAY[o.x])`).
        let spans: Vec<_> = elements.iter().map(|e| e.span()).collect();
        // strata: the `[`s before each element's first, of sub-arrays, or -1 of an ARRAY[...]
        // one (Item::bracketed).
        let brackets: Vec<i64> = (elements.iter())
            .map(|mut e| {
                let mut brackets = 0;
                while let SQLExpr::Array(array) = e
                    && let Some(first) = array.elem.first()
                {
                    if array.named && brackets == 0 {
                        return -1;
                    }
                    (brackets, e) = (brackets + 1, first);
                }
                brackets
            })
            .collect();
        let subs: Vec<bool> = (elements.iter())
            .map(|e| matches!(e, SQLExpr::Array(_)))
            .collect();
        // strata: of no type unless a cast gives it one, as Postgres refuses it (server.rs
        // places it and gives the HINT): `ARRAY[ARRAY[], ARRAY[1]]::int[]`'s first is an
        // int[] of no dimensions.
        let typed = planner_context.typed_array.take();
        if elements.is_empty() {
            let Some(element) = typed else {
                return plan_err!("cannot determine type of empty array");
            };
            let array = self.try_plan_array_literal(vec![], schema)?;
            let list = DataType::List(element);
            return Ok(Expr::Cast(Cast::new(Box::new(array), list)));
        }
        let values = (elements.into_iter().zip(&subs))
            .map(|(element, &sub)| {
                planner_context.typed_array = typed.clone().filter(|_| sub);
                self.sql_expr_to_logical_expr(element, schema, planner_context)
            })
            .collect::<Result<Vec<_>>>();
        planner_context.typed_array = None;
        let values = values?;
        // strata: a sub-array of NULLs a text[], as Postgres types each sub-array alone
        // (`ARRAY[[1.5],[NULL]]` refused at `[NULL]`), not one of the others' type; a cast
        // makes it the others' (`ARRAY[[1],[NULL]]::int[]`).
        let element = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let values: Vec<Expr> = (values.into_iter().zip(subs))
            .map(|(e, sub)| match e.get_type(schema) {
                Ok(t)
                    if sub
                        && crate::values::innermost(&t)
                            .is_some_and(|f| f.data_type().is_null()) =>
                {
                    let to = crate::values::with_element(&t, &element);
                    Expr::Cast(Cast::new(Box::new(e), to))
                }
                _ => e,
            })
            .collect();
        // strata: the elements' common type, as Postgres's (transformArrayExpr): `ARRAY[1, '2']`
        // is an int4[], `ARRAY[d, s]` refused at s.
        let items = (values.iter().zip(spans).zip(brackets))
            .map(|((e, span), brackets)| {
                crate::values::Item::of(e, schema, Some(span))
                    .map(|item| item.bracketed(brackets))
            })
            .collect::<Option<Vec<_>>>();
        let ty = self.common_type_of("ARRAY", items, || None)?;
        // strata: numbers of which one is a numeric or a decimal are a numeric[], each element
        // of its own scale (`ARRAY[1, 2.50]` is {1,2.50}) where Arrow's common decimal would
        // give them one, and marked as one (strata_numeric_array, numeric.rs) for the calls
        // that take the list to be typed by it.
        let fields: Vec<Option<FieldRef>> = (values.iter())
            .map(|e| match crate::values::is_unknown(e) {
                true => None,
                false => crate::values::Item::of(e, schema, None).map(|item| item.field),
            })
            .collect();
        let numeric = crate::values::is_numeric_array(&fields)
            .then(|| {
                self.context_provider
                    .get_function_meta("strata_numeric_array")
            })
            .flatten();
        if let Some(mark) = numeric {
            let field = self.numeric_field()?;
            let values = (values.into_iter())
                .map(|e| {
                    crate::values::as_number(e, &crate::values::Number::Numeric, &field)
                })
                .collect();
            let array = self.try_plan_array_literal(values, schema)?;
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                mark,
                vec![array],
            )));
        }
        // strata: strings of which the first typed is a varchar or a bpchar are its array
        // (`ARRAY['a'::char(3), 'b']` is a character[] of 'a  ' and 'b'), marked on the list,
        // of their length where all have it (`ARRAY[c, c]` is a character(3)[]).
        if let Some((
            to @ (crate::values::Str::Varchar
            | crate::values::Str::Bpchar
            | crate::values::Str::Name),
            _,
        )) = crate::values::common_string(&fields)
        {
            let values = (values.into_iter())
                .map(|e| self.string_item(e, to, schema))
                .collect();
            let array = self.try_plan_array_literal(values, schema)?;
            return Ok(self.as_string_list(
                array,
                to,
                crate::values::common_len(&fields),
            ));
        }
        // strata: numbers of which one is a float and another a numeric or a decimal are a
        // float8[] (or real[]), as Postgres's and VALUES' (common_number): make_array's type
        // before the analyzer's coercion is the decimal's list, which a call typed by it reads
        // as a numeric[] (`array_to_string(ARRAY[1.5::float8, 1e20], ',')` is 1.5,1e+20).
        let known: Vec<Option<FieldRef>> = (fields.iter().cloned())
            .map(|f| f.filter(|f| !f.data_type().is_null()))
            .collect();
        let values: Vec<Expr> = match crate::values::common_number(&known) {
            Some(number @ crate::values::Number::Float(_)) => {
                let field = self.numeric_field()?;
                (values.into_iter())
                    .map(|e| crate::values::as_number(e, &number, &field))
                    .collect()
            }
            _ => values,
        };
        // Its integer literals int4s where they fit, as strata makes them later
        // (types::pg_int_literals): `ARRAY[1, 2]` is an int4[] to the elements' comparisons.
        let depth = |mut t: &DataType| {
            let mut depth = 0;
            while let DataType::List(item) = t {
                (depth, t) = (depth + 1, item.data_type());
            }
            depth
        };
        let values = (values.into_iter())
            .map(|e| match e {
                // Cast to an oid of the others too (as_common).
                Expr::Literal(ScalarValue::Int64(Some(n)), _)
                    if i32::try_from(n).is_ok() =>
                {
                    let int4 = Expr::Literal(ScalarValue::Int32(Some(n as i32)), None);
                    crate::values::as_common(int4, &ty)
                }
                // Sub-arrays of the common array type, as Postgres coerces them
                // (`ARRAY[[1.5],[2]]` a numeric[]), where make_array's coercion would cast
                // numeric's text to the int4s.
                e if let Some(to) = ty
                    .as_ref()
                    .filter(|to| matches!(to.data_type(), DataType::List(_)))
                    && e.get_type(schema).is_ok_and(|t| {
                        t != *to.data_type() && depth(&t) == depth(to.data_type())
                    }) =>
                {
                    Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(to)))
                }
                e => crate::values::as_common(e, &ty),
            })
            .collect();
        let array = self.try_plan_array_literal(values, schema)?;
        // strata: an ARRAY of an oid alias type's values (`ARRAY['pg_class'::regclass]`) is its
        // array, the type's marks on the list's item as a cast to `regclass[]` has them, which
        // make_array's list drops.
        if let Some(item) = crate::values::reg_item(&fields) {
            let list = Field::new("", DataType::List(item), true);
            return Ok(Expr::Cast(Cast::new_from_field(
                Box::new(array),
                Arc::new(list),
            )));
        }
        // strata: reals' array is a real[], its item marked as one (utils::float4_item), which
        // make_array's list drops.
        if ty.as_ref().is_some_and(|f| *f.data_type() == DataType::Float32) {
            let list = DataType::List(crate::utils::float4_item());
            return Ok(Expr::Cast(Cast::new(Box::new(array), list)));
        }
        // strata: json's, jsonb's, uuid's and jsonpath's arrays are marked on the list, as the
        // strings' above (strata_typed).
        if let Some(list) = ty.as_deref().and_then(crate::values::string_list_field) {
            return Ok(self.as_typed(array, &Some(list)));
        }
        // strata: arrays of arrays are the next dimension of them, of one shape (strata's
        // multidim.rs).
        Ok(
            match (
                ty.as_ref().map(|f| f.data_type()),
                self.context_provider
                    .get_function_meta("strata_array_of_arrays"),
            ) {
                (Some(DataType::List(_)), Some(udf)) => {
                    let arrays = Expr::ScalarFunction(ScalarFunction::new_udf(
                        udf,
                        vec![array, lit(false)],
                    ));
                    // Of json[]s, jsonb[]s, uuid[]s or jsonpath[]s: of their type, marked on
                    // the list as theirs are, which make_array's drops.
                    match ty.as_deref().and_then(crate::values::typed_list_element) {
                        Some(_) => self.as_typed(arrays, &ty),
                        None => arrays,
                    }
                }
                _ => array,
            },
        )
    }

    fn try_plan_array_literal(
        &self,
        values: Vec<Expr>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let mut exprs = values;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_array_literal(exprs, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(values) => exprs = values,
            }
        }

        not_impl_err!(
            "Could not plan array literal. Hint: Please try with `nested_expressions` DataFusion feature enabled"
        )
    }

    /// Convert a SQL interval expression to a DataFusion logical plan
    /// expression
    pub(super) fn sql_interval_to_expr(
        &self,
        negative: bool,
        interval: Interval,
    ) -> Result<Expr> {
        sql_interval_to_expr_impl(negative, interval)
    }
}

fn sql_interval_to_expr_impl(negative: bool, interval: Interval) -> Result<Expr> {
    if interval.leading_precision.is_some() {
        return not_impl_err!(
            "Unsupported Interval Expression with leading_precision {:?}",
            interval.leading_precision
        );
    }

    if interval.last_field.is_some() {
        return not_impl_err!(
            "Unsupported Interval Expression with last_field {:?}",
            interval.last_field
        );
    }

    if interval.fractional_seconds_precision.is_some() {
        return not_impl_err!(
            "Unsupported Interval Expression with fractional_seconds_precision {:?}",
            interval.fractional_seconds_precision
        );
    }

    if let SQLExpr::BinaryOp { left, op, right } = *interval.value {
        let df_op = match op {
            BinaryOperator::Plus => Operator::Plus,
            BinaryOperator::Minus => Operator::Minus,
            _ => {
                return not_impl_err!("Unsupported interval operator: {op:?}");
            }
        };
        let left_expr = sql_interval_to_expr_impl(
            negative,
            Interval {
                value: left,
                leading_field: interval.leading_field.clone(),
                leading_precision: None,
                last_field: None,
                fractional_seconds_precision: None,
            },
        )?;
        let right_expr = sql_interval_to_expr_impl(
            false,
            Interval {
                value: right,
                leading_field: interval.leading_field,
                leading_precision: None,
                last_field: None,
                fractional_seconds_precision: None,
            },
        )?;
        return Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left_expr),
            df_op,
            Box::new(right_expr),
        )));
    }

    let value = interval_literal(*interval.value, negative)?;

    // leading_field really means the unit if specified
    // For example, "month" in  `INTERVAL '5' month`
    let value = match interval.leading_field.as_ref() {
        Some(leading_field) => format!("{value} {leading_field}"),
        None => value,
    };

    let config = IntervalParseConfig::new(IntervalUnit::Second);
    let val = parse_interval_month_day_nano_config(&value, config)?;
    Ok(lit(ScalarValue::IntervalMonthDayNano(Some(val))))
}

fn interval_literal(interval_value: SQLExpr, negative: bool) -> Result<String> {
    let s = match interval_value {
        SQLExpr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            span: _,
        }) => s,
        SQLExpr::Value(ValueWithSpan {
            value: Value::Number(ref v, long),
            span: _,
        }) => {
            if long {
                return not_impl_err!(
                    "Unsupported interval argument. Long number not supported: {interval_value:?}"
                );
            } else {
                v.to_string()
            }
        }
        SQLExpr::UnaryOp { op, expr } => {
            let negative = match op {
                UnaryOperator::Minus => !negative,
                UnaryOperator::Plus => negative,
                _ => {
                    return not_impl_err!(
                        "Unsupported SQL unary operator in interval {op:?}"
                    );
                }
            };
            interval_literal(*expr, negative)?
        }
        _ => {
            return not_impl_err!(
                "Unsupported interval argument. Expected string literal or number, got: {interval_value:?}"
            );
        }
    };
    if negative { Ok(format!("-{s}")) } else { Ok(s) }
}

/// Try to decode bytes from hex literal string.
///
/// None will be returned if the input literal is hex-invalid.
fn try_decode_hex_literal(s: &str) -> Option<Vec<u8>> {
    let hex_bytes = s.as_bytes();

    let mut decoded_bytes = Vec::with_capacity(hex_bytes.len().div_ceil(2));

    let start_idx = hex_bytes.len() % 2;
    if start_idx > 0 {
        // The first byte is formed of only one char.
        decoded_bytes.push(try_decode_hex_char(hex_bytes[0])?);
    }

    for i in (start_idx..hex_bytes.len()).step_by(2) {
        let high = try_decode_hex_char(hex_bytes[i])?;
        let low = try_decode_hex_char(hex_bytes[i + 1])?;
        decoded_bytes.push((high << 4) | low);
    }

    Some(decoded_bytes)
}

/// Try to decode a byte from a hex char.
///
/// None will be returned if the input char is hex-invalid.
const fn try_decode_hex_char(c: u8) -> Option<u8> {
    match c {
        b'A'..=b'F' => Some(c - b'A' + 10),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'0'..=b'9' => Some(c - b'0'),
        _ => None,
    }
}

/// Returns None if the value can't be converted to i256.
/// Modified from <https://github.com/apache/arrow-rs/blob/c4dbf0d8af6ca5a19b8b2ea777da3c276807fc5e/arrow-buffer/src/bigint/mod.rs#L303>
fn bigint_to_i256(v: &BigInt) -> Option<i256> {
    let v_bytes = v.to_signed_bytes_le();
    match v_bytes.len().cmp(&32) {
        Ordering::Less => {
            let mut bytes = if v.is_negative() {
                [255_u8; 32]
            } else {
                [0; 32]
            };
            bytes[0..v_bytes.len()].copy_from_slice(&v_bytes[..v_bytes.len()]);
            Some(i256::from_le_bytes(bytes))
        }
        Ordering::Equal => Some(i256::from_le_bytes(v_bytes.try_into().unwrap())),
        Ordering::Greater => None,
    }
}

fn parse_decimal(unsigned_number: &str, negative: bool) -> Result<Expr> {
    let mut dec = BigDecimal::from_str(unsigned_number).map_err(|e| {
        DataFusionError::from(ParserError(format!(
            "Cannot parse {unsigned_number} as BigDecimal: {e}"
        )))
    })?;
    if negative {
        dec = dec.neg();
    }

    let digits = dec.digits();
    let (int_val, scale) = dec.into_bigint_and_exponent();
    if scale < i8::MIN as i64 {
        return not_impl_err!(
            "Decimal scale {} exceeds the minimum supported scale: {}",
            scale,
            i8::MIN
        );
    }
    let precision = if scale > 0 {
        // arrow-rs requires the precision to include the positive scale.
        // See <https://github.com/apache/arrow-rs/blob/123045cc766d42d1eb06ee8bb3f09e39ea995ddc/arrow-array/src/types.rs#L1230>
        std::cmp::max(digits, scale.unsigned_abs())
    } else {
        digits
    };
    if precision <= DECIMAL128_MAX_PRECISION as u64 {
        let val = int_val.to_i128().ok_or_else(|| {
            // Failures are unexpected here as we have already checked the precision
            internal_datafusion_err!(
                "Unexpected overflow when converting {} to i128",
                int_val
            )
        })?;
        Ok(Expr::Literal(
            ScalarValue::Decimal128(Some(val), precision as u8, scale as i8),
            None,
        ))
    } else if precision <= DECIMAL256_MAX_PRECISION as u64 {
        let val = bigint_to_i256(&int_val).ok_or_else(|| {
            // Failures are unexpected here as we have already checked the precision
            internal_datafusion_err!(
                "Unexpected overflow when converting {} to i256",
                int_val
            )
        })?;
        Ok(Expr::Literal(
            ScalarValue::Decimal256(Some(val), precision as u8, scale as i8),
            None,
        ))
    } else {
        not_impl_err!(
            "Decimal precision {} exceeds the maximum supported precision: {}",
            precision,
            DECIMAL256_MAX_PRECISION
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_hex_literal() {
        let cases = [
            ("", Some(vec![])),
            ("FF00", Some(vec![255, 0])),
            ("a00a", Some(vec![160, 10])),
            ("FF0", Some(vec![15, 240])),
            ("f", Some(vec![15])),
            ("FF0X", None),
            ("X0", None),
            ("XX", None),
            ("x", None),
        ];

        for (input, expect) in cases {
            let output = try_decode_hex_literal(input);
            assert_eq!(output, expect);
        }
    }

    #[test]
    fn test_bigint_to_i256() {
        let cases = [
            (BigInt::from(0), Some(i256::from(0))),
            (BigInt::from(1), Some(i256::from(1))),
            (BigInt::from(-1), Some(i256::from(-1))),
            (
                BigInt::from_str(i256::MAX.to_string().as_str()).unwrap(),
                Some(i256::MAX),
            ),
            (
                BigInt::from_str(i256::MIN.to_string().as_str()).unwrap(),
                Some(i256::MIN),
            ),
            (
                // Can't fit into i256
                BigInt::from_str((i256::MAX.to_string() + "1").as_str()).unwrap(),
                None,
            ),
        ];

        for (input, expect) in cases {
            let output = bigint_to_i256(&input);
            assert_eq!(output, expect);
        }
    }

    #[test]
    fn test_parse_decimal() {
        // Supported cases
        let cases = [
            ("0", ScalarValue::Decimal128(Some(0), 1, 0)),
            ("1", ScalarValue::Decimal128(Some(1), 1, 0)),
            ("123.45", ScalarValue::Decimal128(Some(12345), 5, 2)),
            // Digit count is less than scale
            ("0.001", ScalarValue::Decimal128(Some(1), 3, 3)),
            // Scientific notation
            ("123.456e-2", ScalarValue::Decimal128(Some(123456), 6, 5)),
            // Negative scale
            ("123456e128", ScalarValue::Decimal128(Some(123456), 6, -128)),
            // Decimal256
            (
                &("9".repeat(39) + "." + "99999"),
                ScalarValue::Decimal256(
                    Some(i256::from_string(&"9".repeat(44)).unwrap()),
                    44,
                    5,
                ),
            ),
        ];
        for (input, expect) in cases {
            let output = parse_decimal(input, true).unwrap();
            assert_eq!(
                output,
                Expr::Literal(expect.arithmetic_negate().unwrap(), None)
            );

            let output = parse_decimal(input, false).unwrap();
            assert_eq!(output, Expr::Literal(expect, None));
        }

        // scale < i8::MIN
        assert_eq!(
            parse_decimal("1e129", false).unwrap_err().strip_backtrace(),
            "This feature is not implemented: Decimal scale -129 exceeds the minimum supported scale: -128"
        );

        // Unsupported precision
        assert_eq!(
            parse_decimal(&"1".repeat(77), false)
                .unwrap_err()
                .strip_backtrace(),
            "This feature is not implemented: Decimal precision 77 exceeds the maximum supported precision: 76"
        );
    }
}
