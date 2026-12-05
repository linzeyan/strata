//! The clock as Postgres reads it (timestamp.c, date.c): now(), transaction_timestamp(),
//! current_timestamp, current_date, localtimestamp and localtime are the transaction's start, the
//! same in every statement of a block (server.rs `session` makes it the execution start each
//! statement is planned with); statement_timestamp() is the statement's start; clock_timestamp()
//! and timeofday() the moment they run. current_timestamp(p), localtimestamp(p) and localtime(p)
//! are rounded to p fractional digits.
//!
//! The stable ones become constants when the optimizer simplifies them, and so are never sent to a
//! leaf, whose clock is its own transaction's.

use std::any::Any;
use std::sync::Arc;

use chrono::{DateTime, SubsecRound, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::datemath::local;
use crate::datetime::USECS_PER_DAY;
use crate::server::Refusal;

/// The time now, to the microsecond Postgres keeps: now() and statement_timestamp() of a
/// statement that opens its transaction are then equal.
pub fn now() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

/// The statement's start, in its options, where statement_timestamp() reads it.
#[derive(Clone, Debug)]
pub struct StatementStart(pub DateTime<Utc>);

impl ConfigExtension for StatementStart {
    const PREFIX: &'static str = "strata_statement";
}

impl ExtensionOptions for StatementStart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, _: &str) -> DfResult<()> {
        Err(DataFusionError::Configuration(format!(
            "{key} is the statement's start, not an option"
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Clock {
    CurrentTimestamp,
    CurrentTime,
    LocalTimestamp,
    LocalTime,
    StatementTimestamp,
    Wall,
    TimeOfDay,
}

/// current_timestamp, current_time, localtimestamp, localtime, statement_timestamp,
/// clock_timestamp and timeofday. current_timestamp is now()'s alias in DataFusion; this one also
/// takes a precision. DataFusion's current_time is a time in UTC; Postgres's is a timetz.
pub fn functions() -> [ScalarUDF; 7] {
    [
        Clock::CurrentTimestamp,
        Clock::CurrentTime,
        Clock::LocalTimestamp,
        Clock::LocalTime,
        Clock::StatementTimestamp,
        Clock::Wall,
        Clock::TimeOfDay,
    ]
    .map(|clock| {
        let volatility = match clock {
            Clock::Wall | Clock::TimeOfDay => Volatility::Volatile,
            _ => Volatility::Stable,
        };
        ScalarUDF::new_from_impl(ClockUdf {
            clock,
            signature: Signature::user_defined(volatility),
        })
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ClockUdf {
    clock: Clock,
    signature: Signature,
}

impl ScalarUDFImpl for ClockUdf {
    fn name(&self) -> &str {
        match self.clock {
            Clock::CurrentTimestamp => "current_timestamp",
            Clock::CurrentTime => "current_time",
            Clock::LocalTimestamp => "localtimestamp",
            Clock::LocalTime => "localtime",
            Clock::StatementTimestamp => "statement_timestamp",
            Clock::Wall => "clock_timestamp",
            Clock::TimeOfDay => "timeofday",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let precision = matches!(
            self.clock,
            Clock::CurrentTimestamp | Clock::CurrentTime | Clock::LocalTimestamp | Clock::LocalTime
        );
        match types {
            [] => Ok(Vec::new()),
            [t] if precision && t.is_integer() => Ok(vec![DataType::Int64]),
            _ => {
                let types: Vec<String> = types.iter().map(ToString::to_string).collect();
                plan_err!(
                    "function {}({}) does not exist",
                    self.name(),
                    types.join(", ")
                )
            }
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.clock {
            Clock::LocalTimestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Clock::LocalTime => DataType::Time64(TimeUnit::Microsecond),
            Clock::CurrentTime => DataType::Int64,
            Clock::TimeOfDay => DataType::Utf8,
            _ => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let types: Vec<DataType> = (args.arg_fields.iter())
            .map(|f| f.data_type().clone())
            .collect();
        Ok(Arc::new(match self.clock {
            Clock::CurrentTime => crate::types::PgType::Timetz.field(self.name(), true),
            _ => Field::new(self.name(), self.return_type(&types)?, true),
        }))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> DfResult<ExprSimplifyResult> {
        let Some(start) = info.query_execution_start_time() else {
            return Ok(ExprSimplifyResult::Original(args));
        };
        // Postgres's grammar takes an unsigned integer constant only; past 6, the type's typmod
        // check warns.
        let precision = match args.as_slice() {
            [] => None,
            [Expr::Literal(value, _)] => match value.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(Some(p)) if p >= 0 => {
                    let p = i32::try_from(p).map_err(|_| syntax_error())?;
                    let (type_name, zoned) = match self.clock {
                        Clock::CurrentTimestamp => ("TIMESTAMP", " WITH TIME ZONE"),
                        Clock::LocalTimestamp => ("TIMESTAMP", ""),
                        Clock::CurrentTime => ("TIME", " WITH TIME ZONE"),
                        _ => ("TIME", ""),
                    };
                    Some(crate::jsonpath::time_precision(type_name, zoned, p) as u32)
                }
                _ => return Err(syntax_error()),
            },
            _ => return Err(syntax_error()),
        };
        let micros = start.timestamp_micros();
        let zone: Option<Tz> = crate::timezone::session_zone(info.config_options())
            .map(|zone| zone.parse())
            .transpose()?;
        let local =
            || local(micros, zone.as_ref()).map_err(|e| DataFusionError::External(Box::new(e)));
        let utc = || Some(Arc::from("UTC"));
        let value = match self.clock {
            Clock::CurrentTimestamp => {
                ScalarValue::TimestampMicrosecond(Some(round(micros, precision)), utc())
            }
            Clock::LocalTimestamp => {
                ScalarValue::TimestampMicrosecond(Some(round(local()?, precision)), None)
            }
            Clock::LocalTime => ScalarValue::Time64Microsecond(Some(round(
                local()?.rem_euclid(USECS_PER_DAY),
                precision,
            ))),
            // GetSQLCurrentTime: the local time, rounded, in the zone's offset now.
            Clock::CurrentTime => {
                let local = local()?;
                let east = (local - micros) / 1_000_000;
                let time = round(local.rem_euclid(USECS_PER_DAY), precision);
                let field = crate::types::PgType::Timetz.field("", true);
                let key = crate::timetz::pack(time, -east as i32);
                return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                    ScalarValue::Int64(Some(key)),
                    Some(FieldMetadata::new_from_field(&field)),
                )));
            }
            Clock::StatementTimestamp => {
                let statement = info
                    .config_options()
                    .extensions
                    .get::<StatementStart>()
                    .map_or(start, |s| s.0);
                ScalarValue::TimestampMicrosecond(Some(statement.timestamp_micros()), utc())
            }
            Clock::Wall | Clock::TimeOfDay => {
                return Ok(ExprSimplifyResult::Original(args));
            }
        };
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(value, None)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let array: ArrayRef = match self.clock {
            // Each row its own moment, as Postgres calls the function for each.
            Clock::Wall => Arc::new(
                (0..rows)
                    .map(|_| Some(now().timestamp_micros()))
                    .collect::<TimestampMicrosecondArray>()
                    .with_timezone("UTC"),
            ),
            Clock::TimeOfDay => {
                let zone = crate::timezone::session_zone(&args.config_options);
                let zone: Option<chrono_tz::Tz> = zone
                    .map(|z| z.parse())
                    .transpose()
                    .map_err(|e| DataFusionError::Execution(format!("{e}")))?;
                Arc::new(
                    (0..rows)
                        .map(|_| Some(time_of_day(Utc::now(), zone)))
                        .collect::<StringArray>(),
                )
            }
            _ => return plan_err!("{} is a constant of the statement", self.name()),
        };
        Ok(ColumnarValue::Array(array))
    }
}

fn syntax_error() -> DataFusionError {
    DataFusionError::External(Box::new(Refusal::new(
        "42601",
        "syntax error: the precision must be an unsigned integer constant",
    )))
}

/// AdjustTimestampForTypmod and AdjustTimeForTypmod: to `precision` fractional digits, halves away
/// from zero.
fn round(micros: i64, precision: Option<u32>) -> i64 {
    let Some(precision) = precision else {
        return micros;
    };
    let scale = 10_i64.pow(6 - precision);
    let rounded = (micros.abs() + scale / 2) / scale * scale;
    if micros < 0 { -rounded } else { rounded }
}

/// timeofday's text: `Thu Oct 29 09:15:12.376097 2026 CST`, in the session's zone.
fn time_of_day(now: DateTime<Utc>, zone: Option<chrono_tz::Tz>) -> String {
    let format = |t: &dyn Fn(&str) -> String, micros: u32| {
        format!("{}.{micros:06} {}", t("%a %b %d %H:%M:%S"), t("%Y %Z"))
    };
    let micros = now.timestamp_subsec_micros();
    match zone {
        Some(zone) => {
            let local = now.with_timezone(&zone);
            format(&|f| local.format(f).to_string(), micros)
        }
        None => format(&|f| now.format(f).to_string(), micros),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Postgres 17: `current_timestamp(0)` of 12:00:00.5 is 12:00:01, `localtime(2)` of
    /// 23:59:59.996 is 24:00:00.
    #[test]
    fn precision_rounds_halves_away_from_zero() {
        assert_eq!(round(43_200_500_000, Some(0)), 43_201_000_000);
        assert_eq!(round(86_399_996_000, Some(2)), USECS_PER_DAY);
        assert_eq!(round(-1_500_000, Some(0)), -2_000_000);
        assert_eq!(round(1_234_567, None), 1_234_567);
    }

    #[test]
    fn time_of_day_reads_as_postgres_writes_it() {
        let at = DateTime::from_timestamp_micros(1_793_236_512_376_097).unwrap();
        let taipei = "Asia/Taipei".parse().ok();
        assert_eq!(
            time_of_day(at, taipei),
            "Thu Oct 29 09:15:12.376097 2026 CST"
        );
        assert_eq!(time_of_day(at, None), "Thu Oct 29 01:15:12.376097 2026 UTC");
    }
}
