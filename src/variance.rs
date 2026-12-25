//! stddev, variance and their _samp and _pop forms, as Postgres 17 computes them: of real and
//! double precision a double precision by the Youngs-Cramer algorithm (float.c's float8_accum and
//! float8_combine), of integers and numeric an exact numeric (numeric.c's
//! numeric_stddev_internal). pushdown.rs runs them as partial aggregates: each partition's state
//! (strata_var_state, the leaves' strata.float8_state), merged by strata_merge_<name>.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

use crate::numeric::{Num, nums, refusal};
use crate::server::Refusal;
use crate::types::{Element, PgType};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
}

impl Kind {
    const ALL: [Kind; 4] = [
        Kind::VarPop,
        Kind::VarSamp,
        Kind::StddevPop,
        Kind::StddevSamp,
    ];

    /// The kind of the function DataFusion plans under `name`.
    pub fn of_name(name: &str) -> Option<Kind> {
        Kind::ALL.into_iter().find(|k| k.name() == name)
    }

    fn name(self) -> &'static str {
        match self {
            Kind::VarPop => "var_pop",
            Kind::VarSamp => "var_samp",
            Kind::StddevPop => "stddev_pop",
            Kind::StddevSamp => "stddev_samp",
        }
    }

    fn aliases(self) -> &'static [&'static str] {
        match self {
            Kind::VarSamp => &["variance"],
            Kind::StddevSamp => &["stddev"],
            _ => &[],
        }
    }

    fn sample(self) -> bool {
        matches!(self, Kind::VarSamp | Kind::StddevSamp)
    }

    fn root(self) -> bool {
        matches!(self, Kind::StddevPop | Kind::StddevSamp)
    }

    pub fn code(self) -> u32 {
        Kind::ALL
            .iter()
            .position(|&k| k == self)
            .expect("one of ALL") as u32
    }

    pub fn of_code(code: u32) -> Option<Kind> {
        Kind::ALL.get(code as usize).copied()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Role {
    /// The function itself: of the values, the result.
    Final(Kind),
    /// strata_var_state: of the values, their state as a list (State::list).
    State,
    /// strata_merge_<name>: of states, the result.
    Merge(Kind),
}

/// The functions to register: Postgres's six names, strata_var_state and the merges.
pub fn udafs() -> Vec<AggregateUDF> {
    Kind::ALL
        .into_iter()
        .flat_map(|k| [Role::Final(k), Role::Merge(k)])
        .chain([Role::State])
        .map(udaf)
        .collect()
}

pub fn state_udaf() -> Arc<AggregateUDF> {
    Arc::new(udaf(Role::State))
}

pub fn merge_udaf(kind: Kind) -> Arc<AggregateUDF> {
    Arc::new(udaf(Role::Merge(kind)))
}

fn udaf(role: Role) -> AggregateUDF {
    let (name, aliases) = match role {
        Role::Final(k) => (k.name().to_owned(), k.aliases()),
        Role::State => ("strata_var_state".to_owned(), &[][..]),
        Role::Merge(k) => (format!("strata_merge_{}", k.name()), &[][..]),
    };
    AggregateUDF::new_from_impl(Variance {
        name,
        aliases: aliases.iter().map(|a| a.to_string()).collect(),
        role,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

/// The type of a state's list: of float8s, or of numerics.
pub fn state_type(float: bool) -> PgType {
    match float {
        true => PgType::Array(Element::Float8, 1),
        false => PgType::Array(Element::NumericText { typmod: None }, 1),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Variance {
    name: String,
    aliases: Vec<String>,
    role: Role,
    signature: Signature,
}

impl Variance {
    /// Whether the values of `field` are of the float8 functions (float4_accum, float8_accum),
    /// not the numeric ones; None of a type Postgres has none of these for.
    fn float(&self, field: &Field) -> Option<bool> {
        match (self.role, field.data_type()) {
            (Role::Merge(_), DataType::List(item)) => Some(item.data_type() == &DataType::Float64),
            (Role::Merge(_), _) => None,
            (_, DataType::Float32 | DataType::Float64 | DataType::Null) => Some(true),
            (_, DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Decimal128(..)) => {
                Some(false)
            }
            (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                if crate::pgtypes::is_numeric(field) =>
            {
                Some(false)
            }
            _ => None,
        }
    }

    fn refused(&self) -> datafusion::error::DataFusionError {
        datafusion::error::DataFusionError::Plan(format!(
            "function {}(…) does not exist",
            self.name
        ))
    }
}

impl AggregateUDFImpl for Variance {
    fn name(&self) -> &str {
        &self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [ty] = types else {
            return Err(self.refused());
        };
        Ok(vec![match ty {
            DataType::Null => DataType::Float64,
            DataType::Float32
            | DataType::Float64
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Decimal128(..)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::List(_) => ty.clone(),
            _ => return Err(self.refused()),
        }])
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        unreachable!("return_field is implemented")
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let Some(float) = fields.first().and_then(|f| self.float(f)) else {
            return Err(self.refused());
        };
        Ok(Arc::new(match (self.role, float) {
            (Role::State, float) => state_type(float).field(&self.name, true),
            (_, true) => Field::new(&self.name, DataType::Float64, true),
            (_, false) => PgType::NumericText { typmod: None }.field(&self.name, true),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let float = (args.input_fields.first())
            .and_then(|f| self.float(f))
            .ok_or_else(|| self.refused())?;
        let field = |state: &str, ty: DataType| {
            Arc::new(Field::new(format_state_name(args.name, state), ty, true))
        };
        if args.is_distinct {
            let ty = if float {
                DataType::Float64
            } else {
                DataType::Utf8
            };
            let list = DataType::List(Arc::new(Field::new_list_field(ty, true)));
            return Ok(vec![field("distinct", list)]);
        }
        Ok(match float {
            true => vec![
                field("n", DataType::Float64),
                field("sx", DataType::Float64),
                field("sxx", DataType::Float64),
            ],
            false => vec![
                field("n", DataType::Int64),
                field("sum", DataType::Utf8),
                field("squares", DataType::Utf8),
            ],
        })
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let float = (args.expr_fields.first())
            .and_then(|f| self.float(f))
            .ok_or_else(|| self.refused())?;
        if args.is_distinct {
            return Ok(Box::new(Distinct {
                role: self.role,
                float,
                values: Vec::new(),
                seen: HashSet::new(),
            }));
        }
        Ok(Box::new(VarAccumulator {
            role: self.role,
            state: State::empty(float),
        }))
    }

    // Postgres has no inverse of float8_accum, and recomputes a moving frame's from its rows in
    // order; so does this, for numeric's too.
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let float = (args.expr_fields.first())
            .and_then(|f| self.float(f))
            .ok_or_else(|| self.refused())?;
        Ok(Box::new(Frame {
            role: self.role,
            float,
            values: VecDeque::new(),
        }))
    }
}

fn overflow() -> datafusion::error::DataFusionError {
    refusal(Refusal::new("22003", "value out of range: overflow"))
}

/// float8_pl: the sum, refused where finite values overflow.
fn plus(a: f64, b: f64) -> Result<f64> {
    let sum = a + b;
    if sum.is_infinite() && !a.is_infinite() && !b.is_infinite() {
        return Err(overflow());
    }
    Ok(sum)
}

#[derive(Clone, Debug)]
enum State {
    /// float8_accum's N, Sx and Sxx: the count, the sum, and the sum of squared differences from
    /// the mean.
    Float { n: f64, sx: f64, sxx: f64 },
    /// The count, the sum and the sum of squares: NaN or an infinity among the values makes the
    /// sum of squares NaN or infinite, and the result NaN, as Postgres's counts of them do.
    Numeric { n: i64, sum: Num, squares: Num },
}

impl State {
    fn empty(float: bool) -> State {
        match float {
            true => State::Float {
                n: 0.0,
                sx: 0.0,
                sxx: 0.0,
            },
            false => {
                let zero = Num::from_i64(0);
                State::Numeric {
                    n: 0,
                    sum: zero.clone(),
                    squares: zero,
                }
            }
        }
    }

    fn float(&self) -> bool {
        matches!(self, State::Float { .. })
    }

    /// float8_accum, or the numeric's sums.
    fn add_float(&mut self, x: f64) -> Result<()> {
        let State::Float { n, sx, sxx } = self else {
            unreachable!("a float's state");
        };
        let (n0, sx0) = (*n, *sx);
        *n += 1.0;
        *sx += x;
        if n0 > 0.0 {
            // GCC contracts `newval * N - Sx` into a fused multiply-subtract where the target has
            // one (aarch64, measured: 1.37, 2.74, 4.11 give Postgres's var_samp 1.8769000000000002,
            // unfused 1.876900000000001), not on x86-64's baseline: as the leaves' Postgres
            // computes it, built for the same architecture as this.
            let tmp = match cfg!(target_arch = "aarch64") {
                true => x.mul_add(*n, -*sx),
                false => x * *n - *sx,
            };
            *sxx += tmp * tmp / (*n * n0);
            if sx.is_infinite() || sxx.is_infinite() {
                if !sx0.is_infinite() && !x.is_infinite() {
                    return Err(overflow());
                }
                *sxx = f64::NAN;
            }
        } else if x.is_nan() || x.is_infinite() {
            *sxx = f64::NAN;
        }
        Ok(())
    }

    fn add_num(&mut self, x: &Num) {
        let State::Numeric { n, sum, squares } = self else {
            unreachable!("a numeric's state");
        };
        *n += 1;
        *sum = sum.add(x);
        *squares = squares.add(&x.mul(x));
    }

    fn add(&mut self, values: &ArrayRef) -> Result<()> {
        if self.float() {
            let values = cast(values, &DataType::Float64)?;
            for x in values.as_primitive::<Float64Type>().iter().flatten() {
                self.add_float(x)?;
            }
        } else {
            for x in nums(values)?.into_iter().flatten() {
                self.add_num(&x);
            }
        }
        Ok(())
    }

    /// float8_combine, or the sums of both.
    fn combine(&mut self, other: State) -> Result<()> {
        match (&mut *self, other) {
            (
                State::Float { n, sx, sxx },
                State::Float {
                    n: n2,
                    sx: sx2,
                    sxx: sxx2,
                },
            ) => {
                if n2 == 0.0 {
                    return Ok(());
                }
                if *n == 0.0 {
                    (*n, *sx, *sxx) = (n2, sx2, sxx2);
                    return Ok(());
                }
                let (n1, sx1, sxx1) = (*n, *sx, *sxx);
                *n = n1 + n2;
                *sx = plus(sx1, sx2)?;
                let tmp = sx1 / n1 - sx2 / n2;
                *sxx = sxx1 + sxx2 + n1 * n2 * tmp * tmp / *n;
                if sxx.is_infinite() && !sxx1.is_infinite() && !sxx2.is_infinite() {
                    return Err(overflow());
                }
            }
            (
                State::Numeric { n, sum, squares },
                State::Numeric {
                    n: n2,
                    sum: sum2,
                    squares: squares2,
                },
            ) => {
                *n += n2;
                *sum = sum.add(&sum2);
                *squares = squares.add(&squares2);
            }
            _ => unreachable!("states of one type"),
        }
        Ok(())
    }

    /// The states of a list array's rows, NULL rows none.
    fn of_lists(&self, lists: &ArrayRef) -> Result<Vec<State>> {
        let lists = lists.as_list::<i32>();
        let mut states = Vec::new();
        for k in 0..lists.len() {
            if lists.is_null(k) {
                continue;
            }
            let row = lists.value(k);
            let state = if self.float() {
                let v = cast(&row, &DataType::Float64)?;
                let v = v.as_primitive::<Float64Type>();
                State::Float {
                    n: v.value(0),
                    sx: v.value(1),
                    sxx: v.value(2),
                }
            } else {
                // Over no rows the leaves' sums are NULL.
                let mut v = nums(&row)?.into_iter();
                let mut next = || v.next().flatten().unwrap_or_else(|| Num::from_i64(0));
                let n = next();
                State::Numeric {
                    n: n.to_int(64, "bigint").map_err(refusal)?,
                    sum: next(),
                    squares: next(),
                }
            };
            states.push(state);
        }
        Ok(states)
    }

    fn list(&self) -> ScalarValue {
        let (values, ty) = match self {
            State::Float { n, sx, sxx } => (
                vec![n, sx, sxx]
                    .into_iter()
                    .map(|v| ScalarValue::Float64(Some(*v)))
                    .collect::<Vec<_>>(),
                DataType::Float64,
            ),
            State::Numeric { n, sum, squares } => (
                vec![Num::from_i64(*n), sum.clone(), squares.clone()]
                    .into_iter()
                    .map(|v| ScalarValue::Utf8(Some(v.to_text())))
                    .collect(),
                DataType::Utf8,
            ),
        };
        let list: ArrayRef = ScalarValue::new_list_nullable(&values, &ty);
        // Its elements marked numeric, as the leaves' numeric[] is decoded.
        let list = cast(&list, &state_type(self.float()).arrow()).expect("a list of its type");
        ScalarValue::List(Arc::new(list.as_list::<i32>().clone()))
    }

    fn result(&self, kind: Kind) -> Result<ScalarValue> {
        let sample = kind.sample();
        Ok(match self {
            State::Float { n, sxx, .. } => {
                let none = *n == 0.0 || (sample && *n <= 1.0);
                let value = (!none).then(|| {
                    let v = sxx / if sample { n - 1.0 } else { *n };
                    if kind.root() { v.sqrt() } else { v }
                });
                ScalarValue::Float64(value)
            }
            State::Numeric { n, sum, squares } => {
                if *n == 0 || (sample && *n <= 1) {
                    return Ok(ScalarValue::Utf8(None));
                }
                let value = match (sum, squares) {
                    (Num::Fin(..), Num::Fin(..)) => {
                        Num::variance(*n, sum, squares, sample, kind.root()).map_err(refusal)?
                    }
                    _ => Num::NaN,
                };
                ScalarValue::Utf8(Some(value.to_text()))
            }
        })
    }
}

/// Each row of `values` its own state, as a list (strata_var_state's): of a segment row, which
/// pushdown.rs's partial aggregate merges with the leaves' states.
pub fn row_states(values: &ArrayRef, float: bool) -> Result<ArrayRef> {
    let mut lists = Vec::with_capacity(values.len());
    for k in 0..values.len() {
        let mut state = State::empty(float);
        state.add(&values.slice(k, 1))?;
        lists.push(state.list());
    }
    let ty = state_type(float).arrow();
    if lists.is_empty() {
        return Ok(datafusion::arrow::array::new_empty_array(&ty));
    }
    let array = ScalarValue::iter_to_array(lists)?;
    Ok(cast(&array, &ty)?)
}

#[derive(Debug)]
struct VarAccumulator {
    role: Role,
    state: State,
}

impl Accumulator for VarAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.role {
            Role::Merge(_) => {
                for state in self.state.of_lists(&values[0])? {
                    self.state.combine(state)?;
                }
                Ok(())
            }
            _ => self.state.add(&values[0]),
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for k in 0..states[0].len() {
            let state = match self.state {
                State::Float { .. } => {
                    let at = |i: usize| states[i].as_primitive::<Float64Type>().value(k);
                    State::Float {
                        n: at(0),
                        sx: at(1),
                        sxx: at(2),
                    }
                }
                State::Numeric { .. } => {
                    let at = |i: usize| {
                        Num::parse_state(states[i].as_string::<i32>().value(k)).map_err(refusal)
                    };
                    State::Numeric {
                        n: states[0].as_primitive::<Int64Type>().value(k),
                        sum: at(1)?,
                        squares: at(2)?,
                    }
                }
            };
            self.state.combine(state)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(match &self.state {
            State::Float { n, sx, sxx } => vec![
                ScalarValue::Float64(Some(*n)),
                ScalarValue::Float64(Some(*sx)),
                ScalarValue::Float64(Some(*sxx)),
            ],
            State::Numeric { n, sum, squares } => vec![
                ScalarValue::Int64(Some(*n)),
                ScalarValue::Utf8(Some(sum.to_text())),
                ScalarValue::Utf8(Some(squares.to_text())),
            ],
        })
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.role {
            Role::Final(kind) | Role::Merge(kind) => self.state.result(kind),
            Role::State => Ok(self.state.list()),
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

/// A DISTINCT aggregate's values, each once (equal numerics, `1.5` and `1.50`, once: the first),
/// aggregated in their order, as Postgres sorts them first.
#[derive(Debug)]
struct Distinct {
    role: Role,
    float: bool,
    values: Vec<ScalarValue>,
    seen: HashSet<String>,
}

impl Distinct {
    fn insert(&mut self, values: &ArrayRef) -> Result<()> {
        if self.float {
            let values = cast(values, &DataType::Float64)?;
            for x in values.as_primitive::<Float64Type>().iter().flatten() {
                // float8's equality: -0 is 0, NaN is NaN.
                let key = match x {
                    x if x.is_nan() => "NaN".to_owned(),
                    0.0 => "0".to_owned(),
                    x => x.to_bits().to_string(),
                };
                if self.seen.insert(key) {
                    self.values.push(ScalarValue::Float64(Some(x)));
                }
            }
        } else {
            for x in nums(values)?.into_iter().flatten() {
                if self.seen.insert(x.clone().trim_scale().to_text()) {
                    self.values.push(ScalarValue::Utf8(Some(x.to_text())));
                }
            }
        }
        Ok(())
    }
}

impl Accumulator for Distinct {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.insert(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for k in 0..lists.len() {
            if !lists.is_null(k) {
                self.insert(&lists.value(k))?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let ty = if self.float {
            DataType::Float64
        } else {
            DataType::Utf8
        };
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(
            &self.values,
            &ty,
        ))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut values = self.values.clone();
        if self.float {
            let x = |v: &ScalarValue| match v {
                ScalarValue::Float64(Some(x)) => *x,
                _ => unreachable!("floats"),
            };
            // NaN after every other value; -0 and 0 are one.
            values.sort_by(|a, b| match (x(a).is_nan(), x(b).is_nan()) {
                (false, false) => x(a).partial_cmp(&x(b)).expect("not NaN"),
                (a, b) => a.cmp(&b),
            });
        } else {
            let n = |v: &ScalarValue| match v {
                ScalarValue::Utf8(Some(t)) => Num::parse_state(t).expect("numeric_out's text"),
                _ => unreachable!("numerics"),
            };
            values.sort_by(|a, b| n(a).compare(&n(b)));
        }
        let mut all = VarAccumulator {
            role: self.role,
            state: State::empty(self.float),
        };
        if !values.is_empty() {
            all.update_batch(&[ScalarValue::iter_to_array(values)?])?;
        }
        all.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.len() * 64
    }
}

/// A moving window frame's values, its result computed again from them in order.
#[derive(Debug)]
struct Frame {
    role: Role,
    float: bool,
    values: VecDeque<ArrayRef>,
}

impl Accumulator for Frame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for k in 0..values[0].len() {
            self.values.push_back(values[0].slice(k, 1));
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for _ in 0..values[0].len() {
            self.values.pop_front();
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> {
        plan_err!("a window frame's {self:?} merges no states")
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        plan_err!("a window frame's {self:?} has no state")
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut all = VarAccumulator {
            role: self.role,
            state: State::empty(self.float),
        };
        for value in &self.values {
            all.update_batch(std::slice::from_ref(value))?;
        }
        all.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.len() * 64
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Float64Array;

    use super::*;

    fn float_state(values: &[f64]) -> State {
        let mut state = State::empty(true);
        state
            .add(&(Arc::new(Float64Array::from(values.to_vec())) as ArrayRef))
            .unwrap();
        state
    }

    fn numeric(text: &str) -> Num {
        Num::parse(text).unwrap()
    }

    fn numeric_result(values: &[&str], kind: Kind) -> ScalarValue {
        let mut state = State::empty(false);
        for v in values {
            state.add_num(&numeric(v));
        }
        state.result(kind).unwrap()
    }

    // Outputs of Postgres 17 for the same values.
    #[test]
    fn numeric_results_are_postgres() {
        let text = |v: ScalarValue| match v {
            ScalarValue::Utf8(v) => v,
            v => panic!("{v:?}"),
        };
        let values = ["1", "2", "3", "4"];
        assert_eq!(
            text(numeric_result(&values, Kind::VarSamp)).as_deref(),
            Some("1.6666666666666667")
        );
        assert_eq!(
            text(numeric_result(&values, Kind::StddevPop)).as_deref(),
            Some("1.1180339887498948")
        );
        assert_eq!(
            text(numeric_result(&["1.50", "1.50"], Kind::VarSamp)).as_deref(),
            Some("0")
        );
        assert_eq!(text(numeric_result(&["7"], Kind::VarSamp)), None);
        assert_eq!(
            text(numeric_result(&["7"], Kind::VarPop)).as_deref(),
            Some("0")
        );
        assert_eq!(
            text(numeric_result(&["1", "Infinity"], Kind::VarPop)).as_deref(),
            Some("NaN")
        );
    }

    // Merging two partitions' states is float8_combine: the same as one state of all the values
    // where the arithmetic is exact.
    #[test]
    fn float_states_combine() {
        let mut left = float_state(&[1.0, 2.0]);
        left.combine(float_state(&[3.0, 4.0])).unwrap();
        let all = float_state(&[1.0, 2.0, 3.0, 4.0]);
        assert_eq!(
            left.result(Kind::VarPop).unwrap(),
            all.result(Kind::VarPop).unwrap()
        );
        let infinite = float_state(&[1.0, f64::INFINITY]).result(Kind::VarPop);
        assert!(matches!(infinite, Ok(ScalarValue::Float64(Some(v))) if v.is_nan()));
        let mut huge = float_state(&[1e308]);
        assert!(huge.add_float(1e308).is_err());
    }
}
