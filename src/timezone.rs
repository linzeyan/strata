//! The session's TimeZone (design.md D61). timestamptz columns hold instants, typed
//! `Timestamp(µs, "UTC")`; the zone decides only what a client reads and writes as text and how
//! calendar fields are taken from an instant (`date_trunc`, `::date`, `extract(hour …)`), as in
//! Postgres. Arrow keeps a zone with each timestamptz value, so the rule below moves the values
//! a zone-dependent step reads into the session's zone, and the rows sent are put in it too.

use std::sync::Arc;

use chrono::DateTime;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, IntervalMonthDayNanoArray, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, DurationMicrosecondType, Field, Float32Type, Float64Type, Int64Type,
    IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result as DfResult};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use pgwire::api::results::FieldInfo;
use pgwire::types::format::FormatOptions;

/// strata's default, and the zone the leaves' connections start in.
pub const UTC: &str = "Etc/UTC";

/// The names of zones that are UTC at every instant: a session in one plans and answers as in
/// UTC, so its statements keep the plans every UTC session shares.
const UTC_NAMES: &[&str] = &[
    "UTC",
    "Etc/UTC",
    "UCT",
    "Etc/UCT",
    "Universal",
    "Etc/Universal",
    "Zulu",
    "Etc/Zulu",
    "GMT",
    "Etc/GMT",
    "GMT0",
    "Etc/GMT0",
    "GMT+0",
    "Etc/GMT+0",
    "GMT-0",
    "Etc/GMT-0",
    "Greenwich",
    "Etc/Greenwich",
];

/// The IANA name of the zone `value` names, in the case Postgres shows it (`asia/taipei` is
/// `Asia/Taipei`); None for a name the zone database does not have.
pub fn canonical(value: &str) -> Option<&'static str> {
    chrono_tz::TZ_VARIANTS
        .iter()
        .map(|tz| tz.name())
        .find(|name| name.eq_ignore_ascii_case(value))
}

pub fn is_utc(zone: &str) -> bool {
    UTC_NAMES.iter().any(|n| n.eq_ignore_ascii_case(zone))
}

/// `now()` and `transaction_timestamp()` as Postgres types them, timestamptz: an instant, typed as
/// a timestamptz column's (`"UTC"`), which SessionTimeZone puts in the session's zone where that
/// matters. DataFusion's takes the zone of the options each session is built with, None by
/// default: a timestamp without one, and the unknown literals beside it
/// (`VALUES (now()), ('… +02')`) read as local times. This one keeps "UTC" through those builds.
/// current_timestamp, DataFusion's alias of it, is clock.rs's, which takes a precision.
pub fn now() -> ScalarUDF {
    let mut config = ConfigOptions::default();
    config.execution.time_zone = Some("UTC".to_owned());
    ScalarUDF::new_from_impl(Now(
        datafusion::functions::datetime::now::NowFunc::new_with_config(&config),
        vec!["transaction_timestamp".to_owned()],
    ))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Now(datafusion::functions::datetime::now::NowFunc, Vec<String>);

impl ScalarUDFImpl for Now {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn aliases(&self) -> &[String] {
        &self.1
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        self.0.return_type(args)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> DfResult<datafusion::arrow::datatypes::FieldRef> {
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        self.0.invoke_with_args(args)
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> DfResult<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        self.0.simplify(args, info)
    }
}

/// The session's zone from a statement's options, None when it is UTC.
pub fn session_zone(config: &ConfigOptions) -> Option<Arc<str>> {
    let zone = config.execution.time_zone.as_deref()?;
    (!is_utc(zone)).then(|| zone.into())
}

/// Puts the timestamptz values a zone-dependent step reads in the session's zone: casts from
/// text, timestamp and date to timestamptz (the text `'2024-01-01 00:00'` and the timestamp are
/// read as the session's local time), casts from timestamptz to date, time, timestamp and text,
/// and the calendar functions. An analyzer rule, after type coercion, which adds the casts of
/// comparisons and of INSERT and UPDATE values.
#[derive(Debug)]
pub struct SessionTimeZone;

/// The string types, which a cast to or from reads or writes text.
macro_rules! is_text {
    () => {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    };
}

/// Functions that take calendar fields from a timestamptz argument.
const CALENDAR: &[&str] = &[
    "date_trunc",
    "date_part",
    crate::extract::EXTRACT,
    "date_bin",
    "to_char",
    crate::datemath::ZONED[0],
    crate::datemath::ZONED[1],
    "age",
    "overlaps",
];

impl AnalyzerRule for SessionTimeZone {
    fn name(&self) -> &str {
        "strata_session_time_zone"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> DfResult<LogicalPlan> {
        let zone = session_zone(config);
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?);
            }
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let zoned = expr.transform_up(|e| {
                    let e = match &zone {
                        Some(zone) => localize_expr(e, &schema, zone)?,
                        None => Transformed::no(e),
                    };
                    e.transform_data(|e| pg_text(e, &schema))
                })?;
                Ok(zoned.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

fn localize_expr(e: Expr, schema: &DFSchema, zone: &Arc<str>) -> DfResult<Transformed<Expr>> {
    let other_zone = |ty: &DataType| match ty {
        DataType::Timestamp(unit, Some(tz)) if tz != zone => Some(*unit),
        _ => None,
    };
    // `expr`, a timestamptz of another zone, in the session's.
    let in_zone = |expr: Expr, unit: TimeUnit| {
        let field = Arc::new(Field::new(
            "",
            DataType::Timestamp(unit, Some(zone.clone())),
            true,
        ));
        Expr::Cast(Cast::new(Box::new(expr), field.data_type().clone()))
    };
    // A json function's argument with its timestamptz values, of any array, in the session's zone.
    let zoned_json = |arg: &Expr| -> DfResult<Option<Expr>> {
        let ty = arg.get_type(schema)?;
        Ok((in_session(&ty, zone).filter(|to| *to != ty))
            .map(|to| Expr::Cast(Cast::new(Box::new(arg.clone()), to))))
    };
    let reads_local = |from: &DataType| {
        matches!(
            from,
            is_text!() | DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64
        )
    };
    let writes_local = |to: &DataType| {
        matches!(
            to,
            is_text!()
                | DataType::Timestamp(_, None)
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
        )
    };
    // `expr` as the cast to `to` reads it: in the session's zone where the cast takes or gives
    // local time, None where it does neither.
    let through = |expr: &Expr, to: &DataType| -> DfResult<Option<Expr>> {
        let from = expr.get_type(schema)?;
        Ok(match (other_zone(to), other_zone(&from)) {
            (Some(unit), _) if reads_local(&from) => Some(in_zone(expr.clone(), unit)),
            // Arrow's cast to a timestamp keeps the UTC clock; Postgres's gives the local one.
            (_, Some(unit)) if matches!(to, DataType::Timestamp(_, None)) => {
                let local = in_zone(expr.clone(), unit);
                Some(datafusion::functions::datetime::to_local_time().call(vec![local]))
            }
            (_, Some(unit)) if writes_local(to) => Some(in_zone(expr.clone(), unit)),
            _ => None,
        })
    };
    Ok(match e {
        Expr::Cast(Cast { expr, field }) => match through(&expr, field.data_type())? {
            Some(expr) => Transformed::yes(Expr::Cast(Cast {
                expr: Box::new(expr),
                field,
            })),
            None => Transformed::no(Expr::Cast(Cast { expr, field })),
        },
        Expr::TryCast(TryCast { expr, field }) => match through(&expr, field.data_type())? {
            Some(expr) => Transformed::yes(Expr::TryCast(TryCast {
                expr: Box::new(expr),
                field,
            })),
            None => Transformed::no(Expr::TryCast(TryCast { expr, field })),
        },
        // The json functions' and aggregates' timestamptz values, written with the session's
        // offset (tojson.rs), a timestamptz[]'s elements too.
        Expr::AggregateFunction(mut aggregate)
            if crate::tojson::ZONED.contains(&aggregate.func.name()) =>
        {
            let mut changed = false;
            for arg in &mut aggregate.params.args {
                if let Some(zoned) = zoned_json(arg)? {
                    changed = true;
                    *arg = zoned;
                }
            }
            let e = Expr::AggregateFunction(aggregate);
            match changed {
                true => Transformed::yes(e),
                false => Transformed::no(e),
            }
        }
        Expr::ScalarFunction(ScalarFunction { func, args })
            if CALENDAR.contains(&func.name()) || crate::tojson::ZONED.contains(&func.name()) =>
        {
            let json = crate::tojson::ZONED.contains(&func.name());
            let mut changed = false;
            let args =
                args.into_iter()
                    .map(|arg| {
                        let zoned = match json {
                            true => zoned_json(&arg)?,
                            false => (other_zone(&arg.get_type(schema)?))
                                .map(|u| in_zone(arg.clone(), u)),
                        };
                        Ok(match zoned {
                            Some(zoned) => {
                                changed = true;
                                zoned
                            }
                            None => arg,
                        })
                    })
                    .collect::<DfResult<Vec<_>>>()?;
            let e = Expr::ScalarFunction(ScalarFunction { func, args });
            match changed {
                true => Transformed::yes(e),
                false => Transformed::no(e),
            }
        }
        e => Transformed::no(e),
    })
}

/// A cast of a timestamp, a timestamptz or an interval (or a duration, Arrow's difference of
/// timestamps), or a float, to text, as `strata_text`, which writes
/// Postgres's text: Arrow writes `2024-01-02T04:00:00.500Z`, `1 days`, `1e20` and `inf`. A timestamptz is
/// already in the session's zone (localize_expr runs first), whose offset the text shows.
fn pg_text(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let (expr, to) = match &e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
            if matches!(field.data_type(), is_text!()) =>
        {
            (expr, field.data_type())
        }
        _ => return Ok(Transformed::no(e)),
    };
    if !matches!(
        expr.get_type(schema)?,
        DataType::Timestamp(..)
            | DataType::Date32
            | DataType::Date64
            | DataType::Interval(_)
            | DataType::Duration(_)
            | DataType::Time64(_)
            | DataType::Float32
            | DataType::Float64
    ) {
        return Ok(Transformed::no(e));
    }
    let text = strata_text().call(vec![expr.as_ref().clone()]);
    Ok(Transformed::yes(match to {
        DataType::Utf8 => text,
        to => Expr::Cast(Cast::new(Box::new(text), to.clone())),
    }))
}

/// `strata_text(x)`: a date, timestamp, timestamptz, interval or float as Postgres writes it in the
/// session's DateStyle and IntervalStyle, with pgwire's
/// encoder, the one rows are sent with. Registered for the workers (main.rs install_functions);
/// LeafDialect writes it as the cast it stands for.
pub fn strata_text() -> Arc<ScalarUDF> {
    static TEXT: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    TEXT.get_or_init(|| {
        Arc::new(ScalarUDF::new_from_impl(StrataText {
            // Stable: it reads the session's DateStyle and IntervalStyle, which a constant folded
            // into a cached plan would keep.
            signature: Signature::any(1, Volatility::Stable),
        }))
    })
    .clone()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct StrataText {
    signature: Signature,
}

impl ScalarUDFImpl for StrataText {
    fn name(&self) -> &str {
        "strata_text"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return datafusion::common::internal_err!("strata_text takes one argument");
        };
        let array = arg.to_array(args.number_rows)?;
        let options = crate::settings::styles(&args.config_options);
        Ok(ColumnarValue::Array(Arc::new(texts(&array, options)?)))
    }
}

/// `array`'s dates, timestamps, timestamptz values, intervals or floats as Postgres writes them in
/// `options`' DateStyle and IntervalStyle (strata_text), ±infinity as `infinity` and `-infinity`.
pub fn texts(array: &ArrayRef, mut options: FormatOptions) -> DfResult<StringArray> {
    use tokio_postgres::types::Type;

    let mut out = StringBuilder::with_capacity(array.len(), array.len() * 24);
    let mut text = bytes::BytesMut::new();
    // The zone the abbreviation of a non-ISO DateStyle is taken from: the value's own, which
    // localize_expr made the session's.
    if let DataType::Timestamp(_, Some(zone)) = array.data_type() {
        options.time_zone = zone.to_string();
    }
    let write = |text: &mut bytes::BytesMut, value: &dyn Text, ty: &Type| -> DfResult<()> {
        text.clear();
        value
            .text(ty, text, &options)
            .map_err(datafusion::error::DataFusionError::External)
    };
    match array.data_type() {
        DataType::Timestamp(_, zone) => {
            let micros = self::micros(array)?;
            let micros = micros.as_primitive::<TimestampMicrosecondType>();
            let zone: Option<Tz> = zone.as_deref().map(str::parse).transpose()?;
            for v in micros.iter() {
                let Some(v) = v else {
                    out.append_null();
                    continue;
                };
                if let Some(end) = infinite(i64::MAX, i64::MIN, v) {
                    out.append_value(end);
                    continue;
                }
                let utc = DateTime::from_timestamp_micros(v).ok_or_else(|| {
                    datafusion::error::DataFusionError::Execution(format!(
                        "timestamp out of range: {v}"
                    ))
                })?;
                match &zone {
                    Some(zone) => write(
                        &mut text,
                        &utc.with_timezone(zone).fixed_offset(),
                        &Type::TIMESTAMPTZ,
                    )?,
                    None => write(&mut text, &utc.naive_utc(), &Type::TIMESTAMP)?,
                }
                out.append_value(String::from_utf8_lossy(&text));
            }
        }
        DataType::Date32 | DataType::Date64 => {
            let days = cast(array, &DataType::Date32)?;
            for v in days.as_primitive::<Date32Type>().iter() {
                let Some(v) = v else {
                    out.append_null();
                    continue;
                };
                match infinite(i32::MAX, i32::MIN, v) {
                    Some(end) => out.append_value(end),
                    None => out.append_value(crate::datetime::date_text(v, &options.date_style)),
                }
            }
        }
        DataType::Interval(_) => {
            let intervals = cast(array, &DataType::Interval(IntervalUnit::MonthDayNano))?;
            for v in intervals.as_primitive::<IntervalMonthDayNanoType>().iter() {
                let Some(v) = v else {
                    out.append_null();
                    continue;
                };
                if let Some(end) = infinite(
                    crate::datetime::INTERVAL_INFINITY,
                    crate::datetime::INTERVAL_MINUS_INFINITY,
                    v,
                ) {
                    out.append_value(end);
                    continue;
                }
                let interval = pg_interval::Interval::new(v.months, v.days, v.nanoseconds / 1_000);
                write(&mut text, &interval, &Type::INTERVAL)?;
                out.append_value(String::from_utf8_lossy(&text));
            }
        }
        DataType::Time64(_) | DataType::Time32(_) => {
            let micros = cast(array, &DataType::Time64(TimeUnit::Microsecond))?;
            for v in micros.as_primitive::<Time64MicrosecondType>().iter() {
                let Some(v) = v else {
                    out.append_null();
                    continue;
                };
                out.append_value(crate::datetime::time_text(v));
            }
        }
        DataType::Duration(_) => {
            let durations = cast(array, &DataType::Duration(TimeUnit::Microsecond))?;
            for v in durations.as_primitive::<DurationMicrosecondType>().iter() {
                let Some(v) = v else {
                    out.append_null();
                    continue;
                };
                write(
                    &mut text,
                    &chrono::Duration::microseconds(v),
                    &Type::INTERVAL,
                )?;
                out.append_value(String::from_utf8_lossy(&text));
            }
        }
        DataType::Float32 => {
            for v in array.as_primitive::<Float32Type>().iter() {
                match v {
                    Some(v) => write(&mut text, &v, &Type::FLOAT4)?,
                    None => {
                        out.append_null();
                        continue;
                    }
                }
                out.append_value(String::from_utf8_lossy(&text));
            }
        }
        DataType::Float64 => {
            for v in array.as_primitive::<Float64Type>().iter() {
                match v {
                    Some(v) => write(&mut text, &v, &Type::FLOAT8)?,
                    None => {
                        out.append_null();
                        continue;
                    }
                }
                out.append_value(String::from_utf8_lossy(&text));
            }
        }
        other => {
            return datafusion::common::internal_err!("strata_text of {other}");
        }
    }
    Ok(out.finish())
}

/// `array`'s timestamps in microseconds, ±infinity kept: the ends of i64 stand for them in every
/// unit (DataFusion computes date_bin, date + time in nanoseconds), and an Arrow cast would divide
/// or multiply them as values.
pub fn micros(array: &ArrayRef) -> DfResult<ArrayRef> {
    let DataType::Timestamp(unit, zone) = array.data_type() else {
        return Ok(array.clone());
    };
    if *unit == TimeUnit::Microsecond {
        return Ok(array.clone());
    }
    let raw = cast(array, &DataType::Int64)?;
    let raw = raw.as_primitive::<Int64Type>();
    let finite: ArrayRef =
        Arc::new(raw.unary_opt::<_, Int64Type>(|v| (v != i64::MAX && v != i64::MIN).then_some(v)));
    let finite = cast(
        &cast(&finite, &DataType::Timestamp(*unit, None))?,
        &DataType::Timestamp(TimeUnit::Microsecond, None),
    )?;
    let kept: datafusion::arrow::array::TimestampMicrosecondArray = (raw.iter())
        .zip(finite.as_primitive::<TimestampMicrosecondType>().iter())
        .map(|(raw, finite)| match raw {
            Some(end @ (i64::MAX | i64::MIN)) => Some(end),
            _ => finite,
        })
        .collect();
    Ok(Arc::new(kept.with_timezone_opt(zone.clone())))
}

/// Postgres's text for `v` if it is one of the ends that stand for ±infinity (types.rs Micros).
fn infinite<T: PartialEq>(max: T, min: T, v: T) -> Option<&'static str> {
    match v {
        v if v == max => Some("infinity"),
        v if v == min => Some("-infinity"),
        _ => None,
    }
}

/// `batch`'s date, timestamp, timestamptz and interval columns that hold ±infinity, and time
/// columns that hold 24:00:00, which arrow-pg would send as NULL (chrono has no such value) or as a
/// finite interval, and interval columns that hold a NULL, which it would send as zero, in the
/// form `fields`
/// give: Postgres's text, or its binary, i64's or i32's ends for the infinities (types.rs Micros,
/// Days; datetime.rs INTERVAL_INFINITY). A batch without them
/// is sent as it is. After localize: a timestamptz's text is in the session's zone.
pub fn infinities(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    use pgwire::api::results::FieldFormat;
    use tokio_postgres::types::ToSql;

    if !batch.columns().iter().any(has_ends) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut new_fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (i, (field, column)) in schema.fields().iter().zip(batch.columns()).enumerate() {
        let Some(info) = fields.get(i).filter(|_| has_ends(column)) else {
            new_fields.push(field.clone());
            columns.push(column.clone());
            continue;
        };
        let column = &micros(column)?;
        let (ty, array): (DataType, ArrayRef) = match info.format() {
            FieldFormat::Binary if matches!(column.data_type(), DataType::List(_)) => (
                DataType::Binary,
                Arc::new(binary_arrays(column, info.datatype())?),
            ),
            FieldFormat::Text if matches!(column.data_type(), DataType::List(_)) => {
                let options = info.format_options();
                let texts = crate::pgtypes::arrays_in_style(column, options.as_ref())?;
                (DataType::Utf8, Arc::new(texts))
            }
            FieldFormat::Binary => {
                let mut out = bytes::BytesMut::new();
                let bytes: BinaryArray = (0..column.len())
                    .map(|row| {
                        if column.is_null(row) {
                            return Ok(None);
                        }
                        out.clear();
                        let written = match column.data_type() {
                            DataType::Time64(_) => {
                                let micros =
                                    cast(column, &DataType::Time64(TimeUnit::Microsecond))?;
                                let micros = micros.as_primitive::<Time64MicrosecondType>();
                                out.extend_from_slice(&micros.value(row).to_be_bytes());
                                Ok(tokio_postgres::types::IsNull::No)
                            }
                            DataType::Interval(_) => {
                                out.extend_from_slice(&interval_send(
                                    column.as_primitive::<IntervalMonthDayNanoType>().value(row),
                                ));
                                Ok(tokio_postgres::types::IsNull::No)
                            }
                            DataType::Date32 => {
                                crate::types::Days(column.as_primitive::<Date32Type>().value(row))
                                    .to_sql(info.datatype(), &mut out)
                            }
                            _ => crate::types::Micros(
                                column.as_primitive::<TimestampMicrosecondType>().value(row),
                            )
                            .to_sql(info.datatype(), &mut out),
                        };
                        written
                            .map(|_| Some(out.to_vec()))
                            .map_err(datafusion::error::DataFusionError::External)
                    })
                    .collect::<DfResult<_>>()?;
                (DataType::Binary, Arc::new(bytes))
            }
            FieldFormat::Text => {
                let options = info.format_options().as_ref().clone();
                (DataType::Utf8, Arc::new(texts(column, options)?))
            }
        };
        new_fields.push(Arc::new(field.as_ref().clone().with_data_type(ty)));
        columns.push(array);
    }
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(
        new_fields,
        schema.metadata().clone(),
    ));
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Whether `column` holds what arrow-pg sends wrong: ±infinity, dates', timestamps' (in any unit),
/// intervals' or their arrays' ends, 24:00:00, a NULL interval.
fn has_ends(column: &ArrayRef) -> bool {
    match column.data_type() {
        DataType::Timestamp(..) => cast(column, &DataType::Int64).is_ok_and(|raw| {
            (raw.as_primitive::<Int64Type>().iter()).any(|v| matches!(v, Some(i64::MAX | i64::MIN)))
        }),
        // And dates past chrono's year 262142, which arrow-pg would send as NULL.
        DataType::Date32 => (column.as_primitive::<Date32Type>().iter())
            .any(|v| v.is_some_and(|v| Date32Type::to_naive_date_opt(v).is_none())),
        // Postgres's 24:00:00, past chrono's day, which arrow-pg would send as NULL.
        DataType::Time64(_) => {
            cast(column, &DataType::Time64(TimeUnit::Microsecond)).is_ok_and(|micros| {
                (micros.as_primitive::<Time64MicrosecondType>().iter())
                    .any(|v| v.is_some_and(|v| v >= crate::datetime::USECS_PER_DAY))
            })
        }
        // And NULLs: arrow-pg sends a NULL interval as the zero its slot holds.
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            column.null_count() > 0
                || (column.as_primitive::<IntervalMonthDayNanoType>().iter()).any(|v| {
                    v == Some(crate::datetime::INTERVAL_INFINITY)
                        || v == Some(crate::datetime::INTERVAL_MINUS_INFINITY)
                })
        }
        DataType::List(_) => has_ends(column.as_list::<i32>().values()),
        _ => false,
    }
}

/// interval_send: microseconds, days, months; Postgres 17's ±infinity every field's end.
pub(crate) fn interval_send(v: IntervalMonthDayNano) -> [u8; 16] {
    let micros = match v {
        v if v == crate::datetime::INTERVAL_INFINITY => i64::MAX,
        v if v == crate::datetime::INTERVAL_MINUS_INFINITY => i64::MIN,
        v => v.nanoseconds / 1000,
    };
    let mut out = [0; 16];
    out[..8].copy_from_slice(&micros.to_be_bytes());
    out[8..12].copy_from_slice(&v.days.to_be_bytes());
    out[12..].copy_from_slice(&v.months.to_be_bytes());
    out
}

/// array_send of each date or timestamp array of `list`, its elements' ±infinity as the ends
/// (types.rs Micros, Days); an empty array has no dimensions, as Postgres sends it.
fn binary_arrays(list: &ArrayRef, ty: &tokio_postgres::types::Type) -> DfResult<BinaryArray> {
    use bytes::BufMut;
    use tokio_postgres::types::{Kind, ToSql};

    let Kind::Array(member) = ty.kind() else {
        return datafusion::common::internal_err!("{ty} is not an array type");
    };
    let list = list.as_list::<i32>();
    let mut out = bytes::BytesMut::new();
    (0..list.len())
        .map(|row| {
            if list.is_null(row) {
                return Ok(None);
            }
            let values = list.value(row);
            let values = micros(&values)?;
            out.clear();
            out.put_i32(i32::from(!values.is_empty()));
            out.put_i32(i32::from(values.null_count() > 0));
            out.put_u32(member.oid());
            if !values.is_empty() {
                out.put_i32(
                    i32::try_from(values.len())
                        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?,
                );
                out.put_i32(1);
            }
            for i in 0..values.len() {
                if values.is_null(i) {
                    out.put_i32(-1);
                    continue;
                }
                let at = out.len();
                out.put_i32(0);
                let mut element = out.split_off(at + 4);
                match values.data_type() {
                    DataType::Date32 => {
                        crate::types::Days(values.as_primitive::<Date32Type>().value(i))
                            .to_sql(member, &mut element)
                    }
                    _ => crate::types::Micros(
                        values.as_primitive::<TimestampMicrosecondType>().value(i),
                    )
                    .to_sql(member, &mut element),
                }
                .map_err(datafusion::error::DataFusionError::External)?;
                let length = i32::try_from(element.len()).unwrap_or(i32::MAX);
                out[at..at + 4].copy_from_slice(&length.to_be_bytes());
                out.unsplit(element);
            }
            Ok(Some(out.to_vec()))
        })
        .collect()
}

/// ToSqlText as a trait object: one writer for every type strata_text writes.
trait Text {
    fn text(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
        options: &pgwire::types::format::FormatOptions,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

impl<T: pgwire::types::ToSqlText> Text for T {
    fn text(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
        options: &pgwire::types::format::FormatOptions,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.to_sql_text(ty, out, options).map(drop)
    }
}

/// `batch` in the form the client reads it: its timestamptz columns in `zone`, the instants kept,
/// and Arrow's durations (a difference of timestamps) as the intervals Postgres gives, whole days
/// taken from the hours (its timestamp_mi justifies them: `59 days 08:00:00`, not `1424:00:00`).
pub fn localize(batch: RecordBatch, zone: &str) -> DfResult<RecordBatch> {
    let moved = |ty: &DataType| match ty {
        DataType::Duration(_) => true,
        ty => in_session(ty, zone).is_some(),
    };
    if !batch.schema().fields().iter().any(|f| moved(f.data_type())) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        match field.data_type() {
            ty if let Some(ty) = in_session(ty, zone) => {
                columns.push(datafusion::arrow::compute::cast(column, &ty)?);
                fields.push(Arc::new(field.as_ref().clone().with_data_type(ty)));
            }
            DataType::Duration(_) => {
                const DAY: i64 = 86_400_000_000;
                let micros = cast(column, &DataType::Duration(TimeUnit::Microsecond))?;
                let intervals: IntervalMonthDayNanoArray = micros
                    .as_primitive::<DurationMicrosecondType>()
                    // Truncated toward zero: the days and the rest have the same sign.
                    .unary(|v| IntervalMonthDayNano::new(0, (v / DAY) as i32, v % DAY * 1_000));
                let ty = DataType::Interval(IntervalUnit::MonthDayNano);
                columns.push(Arc::new(intervals));
                fields.push(Arc::new(field.as_ref().clone().with_data_type(ty)));
            }
            _ => {
                columns.push(column.clone());
                fields.push(field.clone());
            }
        }
    }
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ));
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// `ty` with its timestamptz values in `zone`, a timestamptz[]'s elements too (array_out writes
/// them in the session's zone, as timestamptz_out); None where nothing moves.
pub fn in_session(ty: &DataType, zone: &str) -> Option<DataType> {
    match ty {
        DataType::Timestamp(unit, Some(_)) if !is_utc(zone) => {
            Some(DataType::Timestamp(*unit, Some(zone.into())))
        }
        DataType::List(item) => Some(DataType::List(Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(in_session(item.data_type(), zone)?),
        ))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{Schema, TimestampMicrosecondType};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// 2024-01-01 20:00 UTC: 2024-01-02 04:00 in Taipei.
    const INSTANT: i64 = 1_704_139_200_000_000;

    async fn context(zone: &str) -> SessionContext {
        let mut config = SessionConfig::new();
        config.options_mut().execution.time_zone = Some(zone.to_owned());
        let ctx = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_config(config)
                .with_default_features()
                .with_type_planner(Arc::new(crate::types::PgTypePlanner))
                .with_analyzer_rule(Arc::new(SessionTimeZone))
                .build(),
        );
        let ty = crate::types::PgType::TimestampTz.arrow();
        let schema = Arc::new(Schema::new(vec![Field::new("ts", ty, true)]));
        let column = TimestampMicrosecondArray::from(vec![INSTANT]).with_timezone("UTC");
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        ctx
    }

    async fn text(ctx: &SessionContext, sql: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let column = datafusion::arrow::compute::cast(batches[0].column(0), &DataType::Utf8);
        column.unwrap().as_string::<i32>().value(0).to_owned()
    }

    async fn micros(ctx: &SessionContext, sql: &str) -> i64 {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0)
    }

    #[tokio::test]
    async fn calendar_fields_come_from_the_sessions_zone() {
        let taipei = context("Asia/Taipei").await;
        assert_eq!(
            text(&taipei, "SELECT CAST(ts AS DATE) FROM t").await,
            "2024-01-02"
        );
        assert_eq!(
            text(&taipei, "SELECT date_part('hour', ts) FROM t").await,
            "4"
        );
        assert_eq!(
            text(&taipei, "SELECT extract(hour FROM ts) FROM t").await,
            "4"
        );
        assert_eq!(
            text(&taipei, "SELECT CAST(ts AS TIMESTAMP) FROM t").await,
            "2024-01-02T04:00:00"
        );
        // Midnight in Taipei: 16:00 UTC the day before.
        let day = micros(&taipei, "SELECT date_trunc('day', ts) FROM t").await;
        assert_eq!(day, INSTANT - 4 * 3_600_000_000);
        let utc = context(UTC).await;
        assert_eq!(
            text(&utc, "SELECT CAST(ts AS DATE) FROM t").await,
            "2024-01-01"
        );
        assert_eq!(
            text(&utc, "SELECT date_part('hour', ts) FROM t").await,
            "20"
        );
    }

    #[tokio::test]
    async fn local_times_are_read_in_the_sessions_zone() {
        let taipei = context("Asia/Taipei").await;
        let local = "SELECT CAST('2024-01-02 04:00:00' AS TIMESTAMPTZ)";
        assert_eq!(micros(&taipei, local).await, INSTANT);
        let offset = "SELECT CAST('2024-01-01 20:00:00+00' AS TIMESTAMPTZ)";
        assert_eq!(micros(&taipei, offset).await, INSTANT);
        let timestamp = "SELECT CAST(CAST('2024-01-02 04:00:00' AS TIMESTAMP) AS TIMESTAMPTZ)";
        assert_eq!(micros(&taipei, timestamp).await, INSTANT);
        let matched = "SELECT count(*) FROM t WHERE ts = '2024-01-02 04:00:00'";
        assert_eq!(text(&taipei, matched).await, "1");
        let utc = context(UTC).await;
        assert_eq!(micros(&utc, local).await, INSTANT + 8 * 3_600_000_000);
    }

    #[tokio::test]
    async fn text_casts_write_postgres_text() {
        let taipei = context("Asia/Taipei").await;
        let utc = context(UTC).await;
        let tz = "SELECT CAST(ts AS TEXT) FROM t";
        assert_eq!(text(&taipei, tz).await, "2024-01-02 04:00:00+08");
        assert_eq!(text(&utc, tz).await, "2024-01-01 20:00:00+00");
        let local = "SELECT CAST(CAST('2024-01-02 04:00:00.5' AS TIMESTAMP) AS TEXT)";
        assert_eq!(text(&utc, local).await, "2024-01-02 04:00:00.5");
        let interval = "SELECT CAST(INTERVAL '1 day 2 hours' AS TEXT)";
        assert_eq!(text(&utc, interval).await, "1 day 02:00:00");
        // As a cast's operand Postgres writes the same text: concatenation casts too.
        let joined = "SELECT 'at ' || CAST(ts AS TEXT) FROM t";
        assert_eq!(text(&taipei, joined).await, "at 2024-01-02 04:00:00+08");
    }

    #[test]
    fn zones_are_named_as_postgres_shows_them() {
        assert_eq!(canonical("asia/taipei"), Some("Asia/Taipei"));
        assert_eq!(canonical("utc"), Some("UTC"));
        assert_eq!(canonical("Mars/Olympus"), None);
        assert!(is_utc("Etc/UTC") && is_utc("utc") && !is_utc("Europe/London"));
    }
}
