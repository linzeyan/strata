//! generate_series as Postgres computes it (int.c, int8.c, numeric.c, timestamp.c): of int4, int8,
//! numeric, timestamp and timestamptz (a date's is timestamptz's), the step's sign deciding the
//! direction, each value the one before plus the step; a timestamptz's months and days in the
//! session's zone, or the fourth argument's.
//!
//! In FROM it is a relation: `Relations` plans `generate_series(…) [WITH ORDINALITY]` as a
//! `Series` node, whose arguments stay in the plan, where the analyzer types them as any others
//! and Bind's parameters reach them, and `SeriesExec` makes its values a batch at a time, so that
//! a LIMIT stops it. DataFusion's table function reads its arguments before the analyzer, with
//! Arrow's casts (`timestamptz '2021-03-13 00:00+00'` fails), takes no timestamptz, numeric or
//! zone, and steps a timestamp in UTC. In a select list it is a function of a list of the values,
//! which names.rs unnests, as Postgres's ProjectSet returns them a row each.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::FixedOffset;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, RecordBatchOptions,
    StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalMonthDayNano, IntervalUnit, Schema, SchemaRef,
};
use datafusion::common::{
    DFSchema, DFSchemaRef, DataFusionError, Result as DfResult, ScalarValue, internal_err,
};
use datafusion::execution::context::{QueryPlanner, SessionState};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, Extension, LogicalPlan, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, UserDefinedLogicalNode,
    UserDefinedLogicalNodeCore, Volatility,
};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion::sql::sqlparser::ast::{
    Expr as SQLExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName,
    ObjectNamePart, Query, SelectItem, SetExpr, Spanned, Statement, TableAlias,
    TableAliasColumnDef, TableFactor, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use futures::stream;

use crate::datemath::{finite_interval, interval_time, timestamp_pl_interval};
use crate::datetime::{NamedZone, USECS_PER_DAY};
use crate::numeric::Num;
use crate::server::Refusal;
use crate::types::PgType;

/// The signature Postgres chooses: the series' type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
enum Kind {
    Int4,
    Int8,
    Numeric,
    Timestamp,
    TimestampTz,
}

impl Kind {
    fn pg_type(self) -> PgType {
        match self {
            Kind::Int4 => PgType::Int4,
            Kind::Int8 => PgType::Int8,
            Kind::Numeric => PgType::NumericText { typmod: None },
            Kind::Timestamp => PgType::Timestamp,
            Kind::TimestampTz => PgType::TimestampTz,
        }
    }

    /// The kind of arguments `resolve` cast: int4's all int4, int8's all int8, numeric's
    /// whatever they were.
    fn of_coerced(types: &[DataType]) -> Kind {
        let all = |ty: &DataType| types.iter().all(|t| t == ty);
        match types.first() {
            Some(DataType::Timestamp(_, None)) => Kind::Timestamp,
            Some(DataType::Timestamp(_, Some(_))) => Kind::TimestampTz,
            _ if all(&DataType::Int32) => Kind::Int4,
            _ if all(&DataType::Int64) => Kind::Int8,
            _ => Kind::Numeric,
        }
    }
}

/// An argument as Postgres's function resolution sees it.
#[derive(Clone, Copy)]
enum Arg<'a> {
    /// A literal of no type yet (text, NULL, a parameter).
    Unknown,
    /// numeric's text (D69).
    Numeric,
    Of(&'a DataType),
}

impl<'a> Arg<'a> {
    /// Of the type `ty`, text where it is not a `literal` (`'a'::text`, a column).
    fn of(ty: &'a DataType, numeric: bool, literal: bool) -> Self {
        match ty {
            _ if numeric => Arg::Numeric,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View if literal => Arg::Unknown,
            DataType::Null => Arg::Unknown,
            ty => Arg::Of(ty),
        }
    }

    fn name(self) -> String {
        match self {
            Arg::Unknown => "unknown".to_owned(),
            Arg::Numeric => "numeric".to_owned(),
            Arg::Of(ty) => PgType::of_field(&Field::new("", ty.clone(), true)).map_or_else(
                || ty.to_string(),
                |t| crate::pgcatalog::type_display(&t.wire()),
            ),
        }
    }
}

fn signature(args: &[Arg]) -> String {
    let names: Vec<String> = args.iter().map(|a| a.name()).collect();
    format!("generate_series({})", names.join(", "))
}

fn missing(args: &[Arg]) -> Refusal {
    Refusal::new(
        "42883",
        format!("function {} does not exist", signature(args)),
    )
    .hint(
        "No function matches the given name and argument types. You might need to add explicit \
         type casts.",
    )
}

/// The signature Postgres's resolution chooses for `args`, and the type each argument is cast to
/// (None: read as numeric). A date, as an unknown literal, is timestamptz's, Postgres's preferred
/// type, beside no timestamp; a fourth argument, the zone, is timestamptz's only.
fn resolve(args: &[Arg]) -> Result<(Kind, Vec<Option<DataType>>), Refusal> {
    let datetime = |a: &Arg| {
        matches!(
            a,
            Arg::Of(DataType::Timestamp(..) | DataType::Date32 | DataType::Date64)
        )
    };
    let interval = |a: &Arg| matches!(a, Arg::Of(DataType::Interval(_)));
    let unknown = |a: &Arg| matches!(a, Arg::Unknown);
    if args.len() == 4 || args.iter().any(|a| datetime(a) || interval(a)) {
        let fits = (3..=4).contains(&args.len())
            && args[..2].iter().all(|a| unknown(a) || datetime(a))
            && (unknown(&args[2]) || interval(&args[2]))
            && args.get(3).is_none_or(unknown);
        if !fits {
            return Err(missing(args));
        }
        let ends = &args[..2];
        let kind = if args.len() == 4
            || ends
                .iter()
                .any(|a| matches!(a, Arg::Of(DataType::Timestamp(_, Some(_)))))
        {
            Kind::TimestampTz
        } else if ends
            .iter()
            .any(|a| matches!(a, Arg::Of(DataType::Timestamp(_, None))))
        {
            Kind::Timestamp
        } else {
            Kind::TimestampTz
        };
        let ty = kind.pg_type().arrow();
        let mut types = vec![
            Some(ty.clone()),
            Some(ty),
            Some(DataType::Interval(IntervalUnit::MonthDayNano)),
        ];
        if args.len() == 4 {
            types.push(Some(DataType::Utf8));
        }
        return Ok((kind, types));
    }
    let number = |a: &Arg| {
        matches!(
            a,
            Arg::Unknown
                | Arg::Numeric
                | Arg::Of(
                    DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Decimal128(..)
                )
        )
    };
    if !(2..=3).contains(&args.len()) || !args.iter().all(number) {
        return Err(missing(args));
    }
    let any = |p: &dyn Fn(&Arg) -> bool| args.iter().any(p);
    let kind = if any(&|a| matches!(a, Arg::Numeric | Arg::Of(DataType::Decimal128(..)))) {
        Kind::Numeric
    } else if any(&|a| matches!(a, Arg::Of(DataType::Int64))) {
        Kind::Int8
    } else if any(&|a| matches!(a, Arg::Of(DataType::Int32))) {
        Kind::Int4
    } else {
        // smallint's and unknown's candidates are int4's, int8's and numeric's alike.
        return Err(Refusal::new(
            "42725",
            format!("function {} is not unique", signature(args)),
        )
        .hint(
            "Could not choose a best candidate function. You might need to add explicit type \
             casts.",
        ));
    };
    let ty = match kind {
        Kind::Numeric => None,
        kind => Some(kind.pg_type().arrow()),
    };
    Ok((kind, vec![ty; args.len()]))
}

fn invalid(message: &str) -> Refusal {
    Refusal::new("22023", message)
}

/// The zone a timestamptz series steps in.
enum Zone {
    Utc,
    Session(Tz),
    Fixed(FixedOffset),
    Named(chrono_tz::Tz),
}

impl Zone {
    fn plus(&self, ts: i64, step: IntervalMonthDayNano) -> Result<i64, Refusal> {
        match self {
            Zone::Utc => timestamp_pl_interval(ts, step, None::<&Tz>),
            Zone::Session(zone) => timestamp_pl_interval(ts, step, Some(zone)),
            Zone::Fixed(zone) => timestamp_pl_interval(ts, step, Some(zone)),
            Zone::Named(zone) => timestamp_pl_interval(ts, step, Some(zone)),
        }
    }
}

/// A series' state between batches: the next value, None past the last.
enum Values {
    Int {
        next: Option<i64>,
        stop: i64,
        step: i64,
        int4: bool,
    },
    Num {
        next: Option<Num>,
        stop: Num,
        step: Num,
    },
    Time {
        next: Option<i64>,
        stop: i64,
        step: IntervalMonthDayNano,
        rising: bool,
        zone: Zone,
        tz: bool,
    },
}

fn int(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int16(v) => v.map(i64::from),
        ScalarValue::Int32(v) => v.map(i64::from),
        ScalarValue::Int64(v) => *v,
        _ => None,
    }
}

fn num(value: &ScalarValue) -> Result<Option<Num>, Refusal> {
    Ok(match value {
        ScalarValue::Decimal128(v, _, scale) => v.map(|v| Num::from_decimal(v, *scale)),
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            v.as_deref().map(Num::parse).transpose()?
        }
        value => int(value).map(Num::from_i64),
    })
}

fn time(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::TimestampMicrosecond(v, _) => *v,
        _ => None,
    }
}

/// The step's sign, as interval_cmp_value compares it with zero: a month is 30 days.
fn sign(step: IntervalMonthDayNano) -> Ordering {
    let span = (i128::from(step.months) * 30 + i128::from(step.days)) * i128::from(USECS_PER_DAY)
        + i128::from(interval_time(step));
    span.cmp(&0)
}

impl Values {
    /// The series of `values`, cast as `resolve` chose; None where one is NULL, as the functions
    /// are strict.
    fn new(
        kind: Kind,
        values: &[ScalarValue],
        session: Option<&str>,
    ) -> Result<Option<Self>, Refusal> {
        if values.iter().any(ScalarValue::is_null) {
            return Ok(None);
        }
        Ok(Some(match kind {
            Kind::Int4 | Kind::Int8 => {
                let (Some(start), Some(stop)) = (int(&values[0]), int(&values[1])) else {
                    return Ok(None);
                };
                let step = values.get(2).map_or(Some(1), int).unwrap_or(1);
                if step == 0 {
                    return Err(invalid("step size cannot equal zero"));
                }
                Values::Int {
                    next: Some(start),
                    stop,
                    step,
                    int4: kind == Kind::Int4,
                }
            }
            Kind::Numeric => {
                let special = |what: &str, v: &Num| match v {
                    Num::NaN => Err(invalid(&format!("{what} cannot be NaN"))),
                    Num::Inf(_) => Err(invalid(&format!("{what} cannot be infinity"))),
                    Num::Fin(..) => Ok(()),
                };
                let (Some(start), Some(stop)) = (num(&values[0])?, num(&values[1])?) else {
                    return Ok(None);
                };
                special("start value", &start)?;
                special("stop value", &stop)?;
                let step = match values.get(2) {
                    Some(step) => num(step)?.unwrap_or_else(|| Num::from_i64(1)),
                    None => Num::from_i64(1),
                };
                special("step size", &step)?;
                if step.compare(&Num::from_i64(0)) == Ordering::Equal {
                    return Err(invalid("step size cannot equal zero"));
                }
                Values::Num {
                    next: Some(start),
                    stop,
                    step,
                }
            }
            Kind::Timestamp | Kind::TimestampTz => {
                let (Some(start), Some(stop)) = (time(&values[0]), time(&values[1])) else {
                    return Ok(None);
                };
                let ScalarValue::IntervalMonthDayNano(Some(step)) = values[2] else {
                    return Ok(None);
                };
                let rising = match sign(step) {
                    Ordering::Equal => return Err(invalid("step size cannot equal zero")),
                    ordering => ordering == Ordering::Greater,
                };
                if !finite_interval(step) {
                    return Err(invalid("step size cannot be infinite"));
                }
                let zone = match (kind, values.get(3), session) {
                    (Kind::Timestamp, ..) => Zone::Utc,
                    (_, Some(ScalarValue::Utf8(Some(name))), _) => {
                        match crate::datetime::timezone_name(name) {
                            Some(NamedZone::Fixed(east)) => {
                                Zone::Fixed(FixedOffset::east_opt(east).ok_or_else(|| {
                                    invalid("time zone displacement out of range")
                                })?)
                            }
                            Some(NamedZone::Zone(zone)) => Zone::Named(zone),
                            None => {
                                return Err(invalid(&format!(
                                    "time zone \"{name}\" not recognized"
                                )));
                            }
                        }
                    }
                    (_, _, Some(session)) => Zone::Session(
                        session
                            .parse()
                            .map_err(|e| invalid(&format!("time zone {session}: {e}")))?,
                    ),
                    _ => Zone::Utc,
                };
                Values::Time {
                    next: Some(start),
                    stop,
                    step,
                    rising,
                    zone,
                    tz: kind == Kind::TimestampTz,
                }
            }
        }))
    }

    /// Up to `max` more values, None past the last. As Postgres does, the value after each is
    /// computed before it is returned, and a timestamp past the range fails there.
    fn batch(&mut self, max: usize) -> Result<Option<ArrayRef>, Refusal> {
        let array: ArrayRef = match self {
            Values::Int {
                next,
                stop,
                step,
                int4,
            } => {
                let mut values = Vec::new();
                while values.len() < max
                    && let Some(current) = *next
                {
                    if !in_range(current.cmp(stop), *step > 0) {
                        *next = None;
                        break;
                    }
                    values.push(current);
                    // An overflow ends the series after this value: int8's; an int4's
                    // passes the stop, which is an int4.
                    *next = current.checked_add(*step);
                }
                if values.is_empty() {
                    return Ok(None);
                }
                match int4 {
                    true => Arc::new(Int32Array::from_iter_values(
                        values.into_iter().map(|v| v as i32),
                    )),
                    false => Arc::new(Int64Array::from(values)),
                }
            }
            Values::Num { next, stop, step } => {
                let rising = step.compare(&Num::from_i64(0)) == Ordering::Greater;
                let mut values = Vec::new();
                while values.len() < max
                    && let Some(current) = next.take()
                {
                    if !in_range(current.compare(stop), rising) {
                        break;
                    }
                    *next = Some(current.add(step));
                    values.push(current.to_text());
                }
                if values.is_empty() {
                    return Ok(None);
                }
                Arc::new(StringArray::from(values))
            }
            Values::Time {
                next,
                stop,
                step,
                rising,
                zone,
                tz,
            } => {
                let mut values = Vec::new();
                while values.len() < max
                    && let Some(current) = next.take()
                {
                    if !in_range(current.cmp(stop), *rising) {
                        break;
                    }
                    *next = Some(zone.plus(current, *step)?);
                    values.push(current);
                }
                if values.is_empty() {
                    return Ok(None);
                }
                let values = TimestampMicrosecondArray::from(values);
                match tz {
                    true => Arc::new(values.with_timezone("UTC")),
                    false => Arc::new(values),
                }
            }
        };
        Ok(Some(array))
    }
}

/// Whether a value that compares so with the stop is in a rising or falling series.
fn in_range(ordering: Ordering, rising: bool) -> bool {
    match rising {
        true => ordering != Ordering::Greater,
        false => ordering != Ordering::Less,
    }
}

fn external(refusal: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(refusal))
}

/// The session's zone of `config`, which a timestamptz series steps in.
fn session(config: &datafusion::common::config::ConfigOptions) -> Option<Arc<str>> {
    crate::timezone::session_zone(config)
}

// ---------------------------------------------------------------------------------------------
// In FROM

/// Plans `generate_series(…)` in FROM: a Series node, under the alias Postgres gives it
/// (names.rs); another function a row of its value (one_row). Subqueries, VALUES and WITH's
/// queries in FROM are planned with their integer literals int4s where they fit, as
/// pg_int_literals makes them later: the query reading their columns resolves its calls by them
/// while it is planned (strata_function, `repeat('a', k) FROM (VALUES (2)) v(k)` takes an
/// integer).
#[derive(Debug)]
pub struct Relations {
    /// The table functions registered when it was (pg_get_keywords), which DataFusion plans:
    /// the ContextProvider it is handed names none.
    table_functions: Vec<String>,
}

impl Relations {
    pub fn new(state: &SessionState) -> Self {
        Self {
            table_functions: state.table_functions().keys().cloned().collect(),
        }
    }

    /// Another function in FROM, which Postgres makes a relation of the one row of its value
    /// (row_of), but what Postgres refuses there (refused_in_from).
    fn one_row(
        &self,
        function: &str,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        if self.table_functions.iter().any(|f| f == function) {
            // DataFusion's planner takes a table function by the first part of its name:
            // pgcatalog.rs qualified `pg_catalog.pg_get_keywords()` again.
            let mut relation = relation;
            if let TableFactor::Table { name, .. } = &mut relation {
                let bare = name.0.split_off(name.0.len().saturating_sub(1));
                name.0 = bare;
            }
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        let (name, args) = match &relation {
            TableFactor::Table {
                name,
                args: Some(args),
                ..
            } => (name, &args.args),
            TableFactor::Function { name, args, .. } => (name, args),
            _ => return Ok(RelationPlanning::Original(Box::new(relation))),
        };
        let provider = context.context_provider();
        let aggregate = |f: &str| {
            provider.get_function_meta(f).is_none() && provider.get_aggregate_meta(f).is_some()
        };
        if let Some(refusal) = refused_in_from(function, name, args, &aggregate) {
            return Err(external(refusal));
        }
        let plan = context.plan(row_of(relation))?;
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
            plan, None,
        ))))
    }
}

/// The function `factor` calls in FROM, its name normalized by `normalize`; none for one of
/// another schema than pg_catalog.
fn called_function(factor: &TableFactor, normalize: impl Fn(Ident) -> String) -> Option<String> {
    let name = match factor {
        TableFactor::Table {
            name, args: Some(_), ..
        }
        // `LATERAL f(…)`.
        | TableFactor::Function { name, .. } => name,
        _ => return None,
    };
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(f)] => Some(normalize(f.clone())),
        [
            ObjectNamePart::Identifier(schema),
            ObjectNamePart::Identifier(f),
        ] if normalize(schema.clone()) == "pg_catalog" => Some(normalize(f.clone())),
        _ => None,
    }
}

/// What Postgres refuses of `function` in FROM, called `name(args)`, at the call it refuses: an
/// aggregate or a window function, it or among its arguments, which the one-row subquery would
/// compute, and a set-returning function among them, which names.rs has made an unnest of its
/// list, of which it would return the rows. Not in the arguments' subqueries, queries of their
/// own.
fn refused_in_from(
    function: &str,
    name: &ObjectName,
    args: &[FunctionArg],
    aggregate: &dyn Fn(&str) -> bool,
) -> Option<Refusal> {
    let at = |at: datafusion::sql::sqlparser::tokenizer::Location, refusal: Refusal| match at.line {
        0 => refusal,
        _ => refusal.at((at.line, at.column), crate::server::Point::At),
    };
    let aggregates = || {
        Refusal::new(
            "42803",
            "aggregate functions are not allowed in functions in FROM",
        )
    };
    if aggregate(function) {
        return Some(at(Spanned::span(name).start, aggregates()));
    }
    struct Calls<'a> {
        depth: usize,
        aggregate: &'a dyn Fn(&str) -> bool,
        refused: Option<(datafusion::sql::sqlparser::tokenizer::Location, Refusal)>,
    }
    impl Visitor for Calls<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &SQLExpr) -> ControlFlow<()> {
            let SQLExpr::Function(f) = e else {
                return ControlFlow::Continue(());
            };
            let Some(called) = f.name.0.last().and_then(ObjectNamePart::as_ident) else {
                return ControlFlow::Continue(());
            };
            if self.depth > 0 {
                return ControlFlow::Continue(());
            }
            let written = Spanned::span(&f.name).start;
            let name = match called.quote_style {
                Some(_) => called.value.clone(),
                None => called.value.to_lowercase(),
            };
            self.refused = if f.over.is_some() {
                let refusal = Refusal::new(
                    "42P20",
                    "window functions are not allowed in functions in FROM",
                );
                Some((written, refusal))
            } else if (self.aggregate)(&name) {
                let refusal = Refusal::new(
                    "42803",
                    "aggregate functions are not allowed in functions in FROM",
                );
                Some((written, refusal))
            } else if name == "unnest" {
                // names.rs's unnest has no span; the call of its list does.
                let written = match &f.args {
                    FunctionArguments::List(list) if written.line == 0 => {
                        list.args.first().map(|a| Spanned::span(a).start)
                    }
                    _ => Some(written),
                };
                let refusal = Refusal::new(
                    "0A000",
                    "set-returning functions must appear at top level of FROM",
                );
                written.map(|written| (written, refusal))
            } else {
                None
            };
            match self.refused {
                Some(_) => ControlFlow::Break(()),
                None => ControlFlow::Continue(()),
            }
        }
    }
    let mut calls = Calls {
        depth: 0,
        aggregate,
        refused: None,
    };
    for arg in args {
        if arg.visit(&mut calls).is_break() {
            break;
        }
    }
    calls.refused.map(|(written, refusal)| at(written, refusal))
}

/// A function in FROM, `relation`, as the relation Postgres makes of the one row of its value:
/// one column, named by the alias or else the function (`lower('A')`, `AS u`, `AS u(c)`), WITH
/// ORDINALITY numbered 1. It is `(SELECT f(…)) AS u(c)`, whose call keeps the statement's
/// spans: the select list resolves it, refuses a function no types match in Postgres's words at
/// its name (42883), and reads the items before it, as Postgres lets a function in FROM without
/// LATERAL: the planner plans the item it replaces as a lateral one (vendor's join.rs
/// is_lateral).
fn row_of(relation: TableFactor) -> TableFactor {
    let (name, args, alias, with_ordinality) = match relation {
        TableFactor::Table {
            name,
            args: Some(args),
            alias,
            with_ordinality,
            ..
        } => (name, args.args, alias, with_ordinality),
        TableFactor::Function {
            name,
            args,
            alias,
            with_ordinality,
            ..
        } => (name, args, alias, with_ordinality),
        relation => return relation,
    };
    let ordinality = if with_ordinality {
        ", CAST(1 AS BIGINT)"
    } else {
        ""
    };
    let mut factor = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&format!("(SELECT f(){ordinality}) AS f"))
        .and_then(|mut p| p.parse_table_factor())
        .expect("row_of's template parses");
    let TableFactor::Derived {
        subquery,
        alias: derived,
        ..
    } = &mut factor
    else {
        unreachable!("row_of's template is a derived table");
    };
    let SetExpr::Select(select) = subquery.body.as_mut() else {
        unreachable!("row_of's template is a SELECT");
    };
    let Some(SelectItem::UnnamedExpr(SQLExpr::Function(call))) = select.projection.first_mut()
    else {
        unreachable!("row_of's template calls f");
    };
    let FunctionArguments::List(list) = &mut call.args else {
        unreachable!("row_of's template lists f's arguments");
    };
    list.args = args;
    let named = (name.0.last().and_then(ObjectNamePart::as_ident).cloned())
        .expect("called_function took the name for an identifier");
    call.name = name;
    let mut alias = alias.unwrap_or_else(|| TableAlias {
        explicit: false,
        name: named,
        columns: Vec::new(),
        at: None,
    });
    let defaults = std::iter::once(alias.name.clone())
        .chain(with_ordinality.then(|| Ident::new("ordinality")))
        .skip(alias.columns.len())
        .map(|name| TableAliasColumnDef {
            name,
            data_type: None,
        })
        .collect::<Vec<_>>();
    alias.columns.extend(defaults);
    *derived = Some(alias);
    factor
}

/// `statement` with its functions in FROM as one-row relations (row_of): resolution::explained
/// finds their calls in it, and plans its probes of their arguments' types. generate_series's
/// and the table functions' too, which Relations plans otherwise: what refuses those is
/// strata's, in Postgres's words already.
pub(crate) fn rows_of_functions(statement: &Statement) -> Statement {
    struct Rows;
    impl VisitorMut for Rows {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            let normalize = |i: Ident| match i.quote_style {
                Some(_) => i.value,
                None => i.value.to_lowercase(),
            };
            if called_function(factor, normalize).is_some() {
                *factor = row_of(factor.clone());
            }
            ControlFlow::Continue(())
        }
    }
    let mut statement = statement.clone();
    let _ = VisitMut::visit(&mut statement, &mut Rows);
    statement
}

thread_local! {
    /// The relation Relations hands back to the planner, which asks Relations about it again.
    static REPLANNED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl RelationPlanner for Relations {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        if matches!(
            relation,
            TableFactor::Derived { .. } | TableFactor::Table { args: None, .. }
        ) {
            if REPLANNED.replace(false) {
                return Ok(RelationPlanning::Original(Box::new(relation)));
            }
            REPLANNED.set(true);
            let plan = context.plan(relation);
            REPLANNED.set(false);
            let plan = crate::types::pg_int_literals(plan?)?;
            return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                plan, None,
            ))));
        }
        let (name, args, alias, with_ordinality) = match &relation {
            TableFactor::Table {
                name,
                args: Some(args),
                alias,
                with_ordinality,
                ..
            } => (name, args.args.as_slice(), alias, *with_ordinality),
            // `LATERAL generate_series(…)`.
            TableFactor::Function {
                name,
                args,
                alias,
                with_ordinality,
                ..
            } => (name, args.as_slice(), alias, *with_ordinality),
            _ => return Ok(RelationPlanning::Original(Box::new(relation))),
        };
        let Some(function) = called_function(&relation, |i| context.normalize_ident(i)) else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        if function != "generate_series" {
            return self.one_row(&function, relation, context);
        }
        let empty = DFSchema::empty();
        let args = (args.iter())
            .map(|arg| match arg {
                // An integer literal that fits is int4, as pg_int_literals reads it later.
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => context
                    .sql_to_expr(e.clone(), &empty)
                    .and_then(|e| Ok(crate::types::int4_literals(e)?.data)),
                arg => Err(DataFusionError::Plan(format!(
                    "generate_series takes no argument such as {arg}"
                ))),
            })
            .collect::<DfResult<Vec<Expr>>>()?;
        let types = (args.iter())
            .map(|e| e.get_type(&empty))
            .collect::<DfResult<Vec<_>>>()?;
        let classified: Vec<Arg> = (args.iter().zip(&types))
            .map(|(e, ty)| {
                let literal = matches!(e, Expr::Literal(..) | Expr::Placeholder(_));
                Arg::of(ty, crate::numeric::is_numeric_expr(e, &empty), literal)
            })
            .collect();
        // Refused at the function's name, as Postgres does.
        let at = datafusion::sql::sqlparser::ast::Spanned::span(&name.0[0]).start;
        let (kind, targets) = resolve(&classified)
            .map_err(|refusal| match at.line {
                0 => refusal,
                _ => refusal.at((at.line, at.column), crate::server::Point::At),
            })
            .map_err(external)?;
        let args = (args.into_iter().zip(targets).zip(types))
            .map(|((arg, target), ty)| match target {
                Some(target) if target != ty => Expr::Cast(Cast::new(Box::new(arg), target)),
                _ => arg,
            })
            .collect();
        let mut fields = vec![kind.pg_type().field("generate_series", false)];
        if with_ordinality {
            fields.push(Field::new("ordinality", DataType::Int64, false));
        }
        let schema = Arc::new(DFSchema::try_from(Schema::new(fields))?);
        let node = Series {
            args,
            kind,
            ordinality: with_ordinality,
            schema,
        };
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
            plan,
            alias.clone(),
        ))))
    }
}

/// `generate_series(args)` in FROM, its values and, WITH ORDINALITY, their numbers from 1.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Series {
    args: Vec<Expr>,
    kind: Kind,
    ordinality: bool,
    schema: DFSchemaRef,
}

impl PartialOrd for Series {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.args, self.kind, self.ordinality).partial_cmp(&(
            &other.args,
            other.kind,
            other.ordinality,
        ))
    }
}

impl UserDefinedLogicalNodeCore for Series {
    fn name(&self) -> &str {
        "GenerateSeries"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.args.clone()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let args: Vec<String> = self.args.iter().map(ToString::to_string).collect();
        write!(f, "GenerateSeries: {}", args.join(", "))?;
        if self.ordinality {
            write!(f, " WITH ORDINALITY")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> DfResult<Self> {
        if !inputs.is_empty() {
            return internal_err!("GenerateSeries has no inputs");
        }
        Ok(Self {
            args: exprs,
            ..self.clone()
        })
    }
}

/// The arguments of `generate_series(…)` in FROM, and whether it is WITH ORDINALITY: lateral.rs
/// makes one that reads the items before it a list of values for each of their rows.
pub fn in_from(node: &Extension) -> Option<(&[Expr], bool)> {
    let series = node.node.as_any().downcast_ref::<Series>()?;
    Some((&series.args, series.ordinality))
}

/// The session's physical planner, which plans the Series node too, and first computes LIMIT's
/// and OFFSET's values (resolution::evaluated_limits) and gives the scalar subqueries' values
/// their fields' marks (pgtypes::marked_subqueries).
#[derive(Debug)]
pub struct Planner;

#[async_trait]
impl QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        state: &SessionState,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let computed = crate::resolution::evaluated_limits(plan, state).await?;
        let plan = computed.as_ref().unwrap_or(plan);
        let marked = crate::pgtypes::marked_subqueries(plan)?;
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SeriesPlanner)])
            .create_physical_plan(marked.as_ref().unwrap_or(plan), state)
            .await
    }
}

struct SeriesPlanner;

#[async_trait]
impl ExtensionPlanner for SeriesPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        _: &[Arc<dyn ExecutionPlan>],
        state: &SessionState,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(series) = node.as_any().downcast_ref::<Series>() else {
            return Ok(None);
        };
        let empty = DFSchema::empty();
        let args = (series.args.iter())
            .map(|e| planner.create_physical_expr(e, &empty, state))
            .collect::<DfResult<Vec<_>>>()?;
        Ok(Some(Arc::new(SeriesExec::new(
            args,
            series.kind,
            series.ordinality,
            Arc::new(series.schema.as_arrow().clone()),
        ))))
    }
}

struct SeriesExec {
    args: Vec<Arc<dyn PhysicalExpr>>,
    kind: Kind,
    ordinality: bool,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl SeriesExec {
    fn new(
        args: Vec<Arc<dyn PhysicalExpr>>,
        kind: Kind,
        ordinality: bool,
        schema: SchemaRef,
    ) -> Self {
        // An integer series with a constant step is in order, as DataFusion's table function said
        // its was: a sort-merge join of two series sorts neither, where sorting two million rows
        // in a quarter of a 128 MB pool fails (verify concurrency). Not numeric, held as text in
        // another order, nor timestamps, which a step of '1 mon -29 days' can take backwards.
        let descending = match (kind, args.get(2)) {
            (Kind::Int4 | Kind::Int8, None) => Some(false),
            (Kind::Int4 | Kind::Int8, Some(step)) => {
                match step.downcast_ref::<Literal>().map(Literal::value) {
                    Some(ScalarValue::Int32(Some(step))) => Some(step.is_negative()),
                    Some(ScalarValue::Int64(Some(step))) => Some(step.is_negative()),
                    _ => None,
                }
            }
            _ => None,
        };
        let mut equivalences = EquivalenceProperties::new(schema.clone());
        if let Some(descending) = descending {
            let options = SortOptions {
                descending,
                nulls_first: false,
            };
            let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new(schema.field(0).name(), 0));
            equivalences.add_ordering([PhysicalSortExpr::new(value, options)]);
        }
        let properties = PlanProperties::new(
            equivalences,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            args,
            kind,
            ordinality,
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for SeriesExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeriesExec")
            .field("kind", &self.kind)
            .finish()
    }
}

impl DisplayAs for SeriesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let args: Vec<String> = self.args.iter().map(ToString::to_string).collect();
        write!(f, "SeriesExec: generate_series({})", args.join(", "))?;
        if self.ordinality {
            write!(f, " WITH ORDINALITY")?;
        }
        Ok(())
    }
}

/// The stream's state: the values, once the arguments are evaluated, and the next ordinal.
struct Stream {
    exec: Arc<SeriesExec>,
    session: Option<Arc<str>>,
    rows: usize,
    values: Option<Option<Values>>,
    ordinal: i64,
}

impl Stream {
    async fn next(mut self) -> DfResult<Option<(RecordBatch, Self)>> {
        if self.values.is_none() {
            // The arguments of no column: evaluated against a row of none.
            let row = RecordBatch::try_new_with_options(
                Arc::new(Schema::empty()),
                Vec::new(),
                &RecordBatchOptions::new().with_row_count(Some(1)),
            )?;
            let values = (self.exec.args.iter())
                .map(|e| match e.evaluate(&row)? {
                    ColumnarValue::Scalar(v) => Ok(v),
                    ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0),
                })
                .collect::<DfResult<Vec<_>>>()?;
            self.values = Some(
                Values::new(self.exec.kind, &values, self.session.as_deref()).map_err(external)?,
            );
        }
        let Some(Some(values)) = &mut self.values else {
            return Ok(None);
        };
        let Some(array) = values.batch(self.rows).map_err(external)? else {
            return Ok(None);
        };
        let mut columns = vec![array];
        if self.exec.ordinality {
            let n = columns[0].len() as i64;
            columns.push(Arc::new(Int64Array::from_iter_values(
                self.ordinal + 1..=self.ordinal + n,
            )));
            self.ordinal += n;
        }
        let batch = RecordBatch::try_new(self.exec.schema.clone(), columns)?;
        Ok(Some((batch, self)))
    }
}

impl ExecutionPlan for SeriesExec {
    fn name(&self) -> &str {
        "SeriesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("SeriesExec has no children");
        }
        Ok(self)
    }

    fn execute(&self, _: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let config = context.session_config();
        let state = Stream {
            exec: Arc::new(Self::new(
                self.args.clone(),
                self.kind,
                self.ordinality,
                self.schema.clone(),
            )),
            session: session(config.options()),
            rows: config.batch_size(),
            values: None,
            ordinal: 0,
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::try_unfold(state, Stream::next),
        )))
    }
}

// ---------------------------------------------------------------------------------------------
// In a select list

/// The values a select list's generate_series holds at once, over all the rows of a batch: the
/// list is in memory, and its offsets are i32s. In FROM the values stream.
const LIST_ROWS: usize = 10_000_000;

fn too_many() -> Refusal {
    Refusal::new(
        "54000",
        format!("generate_series in a select list makes at most {LIST_ROWS} rows at once"),
    )
    .hint("Call it in FROM, where it has no limit: SELECT g FROM generate_series(…) g.")
}

/// `generate_series(…)` as a function of a list of its values, which names.rs unnests where the
/// select list calls it. DataFusion's of the name gives int8 lists, of integers and timestamps
/// only, stepping in UTC.
pub fn function() -> ScalarUDF {
    ScalarUDF::new_from_impl(SeriesUdf {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SeriesUdf {
    signature: Signature,
}

impl ScalarUDFImpl for SeriesUdf {
    fn name(&self) -> &str {
        "generate_series"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        // The planner resolved the call (strata_function), its text literals included.
        let args: Vec<Arg> = types.iter().map(|t| Arg::of(t, false, true)).collect();
        let (_, targets) = resolve(&args).map_err(external)?;
        Ok((targets.into_iter().zip(types))
            .map(|(target, ty)| target.unwrap_or_else(|| ty.clone()))
            .collect())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("generate_series's type is its field's")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let item = Kind::of_coerced(&types).pg_type().field("item", true);
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(item)),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let types: Vec<DataType> = args.args.iter().map(ColumnarValue::data_type).collect();
        let kind = Kind::of_coerced(&types);
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let session = session(&args.config_options);
        let mut offsets = vec![0_usize];
        let mut parts: Vec<ArrayRef> = Vec::new();
        for row in 0..rows {
            let values = (arrays.iter())
                .map(|a| ScalarValue::try_from_array(a, row))
                .collect::<DfResult<Vec<_>>>()?;
            let mut count = 0;
            if let Some(mut series) =
                Values::new(kind, &values, session.as_deref()).map_err(external)?
            {
                while let Some(part) = series.batch(8192).map_err(external)? {
                    count += part.len();
                    if offsets[row] + count > LIST_ROWS {
                        return Err(external(too_many()));
                    }
                    parts.push(part);
                }
            }
            offsets.push(offsets[row] + count);
        }
        let item = Arc::new(kind.pg_type().field("item", true));
        let values = match parts.is_empty() {
            true => datafusion::arrow::array::new_empty_array(item.data_type()),
            false => {
                let parts: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
                datafusion::arrow::compute::concat(&parts)?
            }
        };
        let list = ListArray::try_new(
            item,
            OffsetBuffer::from_lengths(offsets.windows(2).map(|w| w[1] - w[0])),
            values,
            None,
        )?;
        // ScalarValue::try_from_array would build the list anew, its item without numeric's mark.
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::List(Arc::new(list))),
            false => ColumnarValue::Array(Arc::new(list)),
        })
    }
}

/// The name of `value()`, which names.rs calls on the unnested values.
pub const VALUE: &str = "strata_series_value";

/// The unnested values of the list `function` makes, as they are: DataFusion's unnest drops the
/// item's mark, which makes numeric's text text. Only numeric's values are text.
pub fn value() -> ScalarUDF {
    ScalarUDF::new_from_impl(SeriesValue {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SeriesValue {
    signature: Signature,
}

impl ScalarUDFImpl for SeriesValue {
    fn name(&self) -> &str {
        VALUE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        Ok(types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        Ok(Arc::new(match field.data_type() {
            DataType::Utf8 => Kind::Numeric.pg_type().field(self.name(), true),
            ty => Field::new(self.name(), ty.clone(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::TimeUnit;

    use super::*;

    fn ints(values: &mut Values) -> Vec<i64> {
        let mut out = Vec::new();
        while let Some(batch) = values.batch(2).unwrap() {
            let batch = datafusion::arrow::compute::cast(&batch, &DataType::Int64).unwrap();
            out.extend(
                batch
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        out
    }

    /// Postgres 17: the value past int4's or int8's range ends the series instead of failing,
    /// `generate_series(2147483646, 2147483647)` is two rows.
    #[test]
    fn overflow_ends_the_series() {
        let v = |a: i32, b: i32, c: i32| [a, b, c].map(|x| ScalarValue::Int32(Some(x))).to_vec();
        let mut up = Values::new(Kind::Int4, &v(i32::MAX - 1, i32::MAX, 1), None)
            .unwrap()
            .unwrap();
        assert_eq!(ints(&mut up), [2147483646, 2147483647]);
        let mut down = Values::new(Kind::Int4, &v(i32::MIN + 1, i32::MIN, -1), None)
            .unwrap()
            .unwrap();
        assert_eq!(ints(&mut down), [-2147483647, -2147483648]);
        let big = [i64::MAX - 1, i64::MAX].map(|x| ScalarValue::Int64(Some(x)));
        let mut wide = Values::new(Kind::Int8, &big, None).unwrap().unwrap();
        assert_eq!(ints(&mut wide), [i64::MAX - 1, i64::MAX]);
    }

    /// int4 of int4 and unknown, int8 beside an int8, numeric beside a numeric; smallints alone
    /// match no one signature better than another, as unknowns alone do.
    #[test]
    fn resolves_as_postgres() {
        let (int4, int8, int2) = (DataType::Int32, DataType::Int64, DataType::Int16);
        let kind = |args: &[Arg]| resolve(args).map(|(k, _)| k).map_err(|e| e.code);
        assert_eq!(kind(&[Arg::Of(&int4), Arg::Unknown]), Ok(Kind::Int4));
        assert_eq!(kind(&[Arg::Of(&int4), Arg::Of(&int8)]), Ok(Kind::Int8));
        assert_eq!(kind(&[Arg::Of(&int4), Arg::Numeric]), Ok(Kind::Numeric));
        assert_eq!(kind(&[Arg::Of(&int2), Arg::Of(&int2)]), Err("42725"));
        assert_eq!(kind(&[Arg::Unknown, Arg::Unknown]), Err("42725"));
        assert_eq!(
            kind(&[Arg::Of(&DataType::Float64), Arg::Of(&int4)]),
            Err("42883")
        );
        let (date, ts) = (
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond, None),
        );
        let step = DataType::Interval(IntervalUnit::MonthDayNano);
        assert_eq!(
            kind(&[Arg::Of(&date), Arg::Of(&date), Arg::Of(&step)]),
            Ok(Kind::TimestampTz)
        );
        assert_eq!(
            kind(&[Arg::Of(&ts), Arg::Of(&date), Arg::Of(&step)]),
            Ok(Kind::Timestamp)
        );
        assert_eq!(
            kind(&[Arg::Of(&ts), Arg::Of(&ts), Arg::Of(&step), Arg::Unknown]),
            Ok(Kind::TimestampTz)
        );
    }
}
