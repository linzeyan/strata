//! Cursors: DECLARE, FETCH, MOVE and CLOSE (design.md D62), as psycopg's server-side cursors and
//! SQLAlchemy's `stream_results` use them. DECLARE runs its query to the end and keeps the rows in
//! an Arrow IPC file: a leaf connection of the block cannot hold a query open while the block's
//! other statements use it, and the rows are the block's snapshot either way (REPEATABLE READ),
//! as an insensitive Postgres cursor's are. FETCH and MOVE read the file at the cursor's position,
//! backward too.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{Result, bail, ensure};
use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::sql::sqlparser::ast::{
    FetchDirection, FetchPosition, Ident, ObjectName, Statement, Value,
};
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::Token;

use crate::server::Refusal;
use pgwire::error::ErrorInfo;

/// The `INTO` a MOVE is parsed with: sqlparser has no MOVE, which is a FETCH that returns no rows.
const MOVE: &str = "strata_move";

/// Whether a parsed FETCH is a MOVE.
pub fn is_move(into: &Option<ObjectName>) -> bool {
    into.as_ref().is_some_and(|name| name.to_string() == MOVE)
}

/// A cursor's name as Postgres folds it.
pub fn name(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

/// FETCH or MOVE, `tokens` the statement's without whitespace, its keyword first. sqlparser takes
/// neither `FETCH c`, `FETCH FROM c` nor `FORWARD FROM c`, which psycopg sends, nor MOVE.
pub fn parse(tokens: &[Token]) -> Result<Statement, ParserError> {
    let fail = |what: &str| ParserError::ParserError(format!("syntax error in {what}"));
    let word = |t: Option<&Token>| match t {
        Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_uppercase()),
        _ => None,
    };
    let Some(keyword) = word(tokens.first()) else {
        return Err(fail("FETCH"));
    };
    let moving = keyword == "MOVE";
    let mut at = 1;
    // A count: `5`, `-5`.
    let number = |at: &mut usize| -> Option<String> {
        match (tokens.get(*at), tokens.get(*at + 1)) {
            (Some(Token::Number(n, _)), _) => {
                *at += 1;
                Some(n.clone())
            }
            (Some(Token::Minus), Some(Token::Number(n, _))) => {
                *at += 2;
                Some(format!("-{n}"))
            }
            _ => None,
        }
    };
    let value = |n: String| Value::Number(n, false).with_empty_span();
    let direction = match word(tokens.get(at)).as_deref() {
        Some("NEXT") => (at += 1, FetchDirection::Next).1,
        Some("PRIOR") => (at += 1, FetchDirection::Prior).1,
        Some("FIRST") => (at += 1, FetchDirection::First).1,
        Some("LAST") => (at += 1, FetchDirection::Last).1,
        Some("ALL") => (at += 1, FetchDirection::All).1,
        Some(which @ ("ABSOLUTE" | "RELATIVE")) => {
            at += 1;
            let limit = value(number(&mut at).ok_or_else(|| fail(which))?);
            match which {
                "ABSOLUTE" => FetchDirection::Absolute { limit },
                _ => FetchDirection::Relative { limit },
            }
        }
        Some(which @ ("FORWARD" | "BACKWARD")) => {
            at += 1;
            let all = word(tokens.get(at)).as_deref() == Some("ALL");
            if all {
                at += 1;
            }
            let limit = number(&mut at).map(value);
            match (which, all) {
                ("FORWARD", true) => FetchDirection::ForwardAll,
                ("FORWARD", false) => FetchDirection::Forward { limit },
                (_, true) => FetchDirection::BackwardAll,
                _ => FetchDirection::Backward { limit },
            }
        }
        _ => match number(&mut at) {
            Some(n) => FetchDirection::Count { limit: value(n) },
            None => FetchDirection::Next,
        },
    };
    if matches!(word(tokens.get(at)).as_deref(), Some("FROM" | "IN")) {
        at += 1;
    }
    let name = match tokens.get(at) {
        Some(Token::Word(w)) => Ident {
            value: w.value.clone(),
            quote_style: w.quote_style,
            span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
        },
        _ => return Err(fail(&keyword)),
    };
    if at + 1 != tokens.len() {
        return Err(fail(&keyword));
    }
    Ok(Statement::Fetch {
        name,
        direction,
        position: FetchPosition::From,
        into: moving.then(|| ObjectName::from(vec![Ident::new(MOVE)])),
    })
}

/// Rows as DECLARE writes them, a batch at a time.
pub struct Writer {
    writer: FileWriter<File>,
    starts: Vec<usize>,
    rows: usize,
    raised: Vec<(usize, ErrorInfo)>,
}

impl Writer {
    pub fn new(schema: &SchemaRef) -> Result<Self> {
        // Unlinked at once: the file goes with the cursor, or with the process.
        let file = tempfile::tempfile()?;
        Ok(Self {
            writer: FileWriter::try_new(file, schema)?,
            starts: Vec::new(),
            rows: 0,
            raised: Vec::new(),
        })
    }

    /// The rows written so far.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// What computing the rows raised, to go out with the FETCH that reads row `row` (0-based),
    /// or past the last one.
    pub fn raised(&mut self, row: usize, raised: Vec<ErrorInfo>) {
        self.raised.extend(raised.into_iter().map(|n| (row, n)));
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() > 0 {
            self.writer.write(batch)?;
            self.starts.push(self.rows);
            self.rows += batch.num_rows();
        }
        Ok(())
    }

    /// The cursor, its `scroll` as DECLARE says it (None: not said), `depth` the block's
    /// savepoints when it was declared, `in_block` declared in a block, which ROLLBACK closes it
    /// with.
    pub fn finish(
        mut self,
        scroll: Option<bool>,
        hold: bool,
        depth: usize,
        in_block: bool,
        declared: (Arc<str>, SystemTime),
    ) -> Result<Cursor> {
        let (starts, rows) = (mem::take(&mut self.starts), self.rows);
        let raised = mem::take(&mut self.raised);
        Ok(Cursor {
            reader: self.batches()?,
            starts,
            rows,
            raised,
            read: None,
            position: 0,
            backward: scroll != Some(false),
            hold,
            depth,
            in_block,
            declared,
        })
    }

    /// The batches written, read back in order.
    pub fn batches(mut self) -> Result<FileReader<File>> {
        self.writer.finish()?;
        let mut file = self.writer.into_inner()?;
        file.seek(SeekFrom::Start(0))?;
        Ok(FileReader::try_new(file, None)?)
    }
}

/// Rows `lo..=hi`, 1-based, and whether they are read backward.
type Rows = (i64, i64, bool);

pub struct Cursor {
    reader: FileReader<File>,
    /// The first row of each batch of the file.
    starts: Vec<usize>,
    rows: usize,
    /// What computing the rows raised, by the row (0-based) it goes before, `rows` past the last:
    /// Postgres computes a row each time a FETCH or MOVE reads it.
    raised: Vec<(usize, ErrorInfo)>,
    /// The rows the last FETCH or MOVE read (0-based, `lo..hi`, backward or not), past the last
    /// one included.
    read: Option<(usize, usize, bool)>,
    /// As Postgres counts it: 0 before the first row, `rows + 1` after the last, else on row
    /// `position`.
    position: usize,
    /// Not declared NO SCROLL. Postgres decides SCROLL by the plan when neither is said; the rows
    /// here read backward as cheaply as forward.
    backward: bool,
    hold: bool,
    depth: usize,
    in_block: bool,
    /// The query string that declared it, and when (pg_cursors).
    declared: (Arc<str>, SystemTime),
}

/// A FETCH or MOVE as the cursor takes it.
enum Step {
    /// Up to this many rows, None for ALL.
    Forward(Option<usize>),
    Backward(Option<usize>),
    /// To row n from the start, from the end when negative.
    Absolute(i64),
    Relative(i64),
}

impl Cursor {
    pub fn schema(&self) -> SchemaRef {
        self.reader.schema()
    }

    /// The rows `direction` fetches, in its order, and how many; a MOVE goes as far and returns
    /// the count only.
    pub fn fetch(
        &mut self,
        direction: &FetchDirection,
        moving: bool,
    ) -> Result<(Vec<RecordBatch>, usize)> {
        let step = step(direction)?;
        let (p, end) = (self.position as i64, self.rows as i64 + 1);
        // The rows returned, 1-based (`lo..=hi`, read backward or not), and where it stops.
        let (rows, stop) = match step {
            Step::Forward(Some(0)) | Step::Backward(Some(0)) | Step::Relative(0) => (self.on(p), p),
            Step::Forward(n) => {
                let wanted = n.map_or(i64::MAX, |n| n as i64);
                let (first, last) = (p + 1, p.saturating_add(wanted).min(end - 1));
                match first > last {
                    true => (None, end),
                    false if last - first + 1 < wanted => (Some((first, last, false)), end),
                    false => (Some((first, last, false)), last),
                }
            }
            Step::Backward(n) => {
                self.scrolls()?;
                let wanted = n.map_or(i64::MAX, |n| n as i64);
                let (first, last) = (p - 1, p.saturating_sub(wanted).max(1));
                match first < last {
                    true => (None, 0),
                    false if first - last + 1 < wanted => (Some((last, first, true)), 0),
                    false => (Some((last, first, true)), last),
                }
            }
            Step::Absolute(n) => {
                let target = match n {
                    n if n > 0 => n.min(end),
                    n if n < 0 => (end + n).max(0),
                    _ => 0,
                };
                self.to(target)?
            }
            Step::Relative(n) => self.to((p + n).clamp(0, end))?,
        };
        self.position = stop as usize;
        let past = p < end && stop == end;
        self.read = match rows {
            Some((lo, hi, backward)) => {
                Some((lo as usize - 1, hi as usize + past as usize, backward))
            }
            None if past => Some((self.rows, self.rows + 1, false)),
            None => None,
        };
        let Some((lo, hi, backward)) = rows else {
            return Ok((Vec::new(), 0));
        };
        let count = (hi - lo + 1) as usize;
        if moving {
            return Ok((Vec::new(), count));
        }
        let rows = self.read(lo as usize - 1, hi as usize)?;
        if !backward {
            return Ok((rows, count));
        }
        let rows = concat_batches(&self.schema(), &rows)?;
        let reversed = UInt32Array::from_iter_values((0..rows.num_rows() as u32).rev());
        Ok((vec![take_record_batch(&rows, &reversed)?], count))
    }

    /// What computing the rows the last FETCH or MOVE read raised, in the order it read them.
    pub fn raised(&self) -> Vec<ErrorInfo> {
        let Some((lo, hi, backward)) = self.read else {
            return Vec::new();
        };
        let from = self.raised.partition_point(|(row, _)| *row < lo);
        let to = self.raised.partition_point(|(row, _)| *row < hi);
        let read = self.raised[from..to].iter().map(|(_, n)| n.clone());
        match backward {
            true => read.rev().collect(),
            false => read.collect(),
        }
    }

    /// Row `p`, if the cursor is on one.
    fn on(&self, p: i64) -> Option<Rows> {
        (1..=self.rows as i64).contains(&p).then_some((p, p, false))
    }

    /// To row `target` (0 and `rows + 1` hold no row).
    fn to(&self, target: i64) -> Result<(Option<Rows>, i64)> {
        if target < self.position as i64 {
            self.scrolls()?;
        }
        Ok((self.on(target), target))
    }

    fn scrolls(&self) -> Result<()> {
        ensure!(
            self.backward,
            Refusal::new("55000", "cursor can only scan forward".to_owned())
        );
        Ok(())
    }

    /// Rows `from..to`, 0-based, from the batches that hold them.
    fn read(&mut self, from: usize, to: usize) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        let first = self.starts.partition_point(|&s| s <= from) - 1;
        for (i, &start) in self.starts.iter().enumerate().skip(first) {
            if start >= to {
                break;
            }
            self.reader.set_index(i)?;
            let Some(batch) = self.reader.next().transpose()? else {
                bail!("the cursor's file ended before batch {i}");
            };
            let lo = from.saturating_sub(start);
            let hi = (to - start).min(batch.num_rows());
            out.push(batch.slice(lo, hi - lo));
        }
        Ok(out)
    }
}

fn step(direction: &FetchDirection) -> Result<Step> {
    let count = |v: &datafusion::sql::sqlparser::ast::ValueWithSpan| -> Result<i64> {
        match &v.value {
            Value::Number(n, _) => Ok(n.parse()?),
            other => bail!(Refusal::new("42601", format!("not a row count: {other}"))),
        }
    };
    // A negative count goes the other way, as in Postgres.
    let signed = |n: i64, forward: bool| match (n < 0) != forward {
        true => Step::Forward(Some(n.unsigned_abs() as usize)),
        false => Step::Backward(Some(n.unsigned_abs() as usize)),
    };
    Ok(match direction {
        FetchDirection::Next => Step::Forward(Some(1)),
        FetchDirection::Prior => Step::Backward(Some(1)),
        FetchDirection::First => Step::Absolute(1),
        FetchDirection::Last => Step::Absolute(-1),
        FetchDirection::Absolute { limit } => Step::Absolute(count(limit)?),
        FetchDirection::Relative { limit } => Step::Relative(count(limit)?),
        FetchDirection::All | FetchDirection::ForwardAll => Step::Forward(None),
        FetchDirection::BackwardAll => Step::Backward(None),
        FetchDirection::Count { limit } => signed(count(limit)?, true),
        FetchDirection::Forward { limit } => match limit {
            Some(limit) => signed(count(limit)?, true),
            None => Step::Forward(Some(1)),
        },
        FetchDirection::Backward { limit } => match limit {
            Some(limit) => signed(count(limit)?, false),
            None => Step::Backward(Some(1)),
        },
    })
}

tokio::task_local! {
    /// The cursors of the running statement's connection.
    static LISTED: Arc<Mutex<Cursors>>;
}

/// Runs `f` with the connection's `cursors` listed.
pub async fn scoped<F: std::future::Future>(cursors: Arc<Mutex<Cursors>>, f: F) -> F::Output {
    LISTED.scope(cursors, f).await
}

/// A cursor's name and statement, whether it is WITH HOLD and binary, and when it was declared.
type Listed = (String, Arc<str>, bool, bool, i64);

/// pg_cursors of the running statement's connection, in no order, as Postgres's. None is binary
/// (DECLARE refuses BINARY); one is scrollable unless declared NO SCROLL, where Postgres decides
/// by the plan when neither is said: strata reads any backward. A protocol's portal is none.
pub fn catalog_table() -> datafusion::error::Result<RecordBatch> {
    use datafusion::arrow::array::{BooleanArray, StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    let rows: Vec<Listed> = LISTED
        .try_with(|cursors| {
            let cursors = cursors.lock().expect("cursors are never poisoned");
            (cursors.0.iter())
                .map(|(name, c)| {
                    let since =
                        (c.declared.1.duration_since(SystemTime::UNIX_EPOCH)).unwrap_or_default();
                    let micros = i64::try_from(since.as_micros()).unwrap_or(i64::MAX);
                    (
                        name.clone(),
                        c.declared.0.clone(),
                        c.hold,
                        c.backward,
                        micros,
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let text = |n: &str| Field::new(n, DataType::Utf8, false);
    let flag = |n: &str| Field::new(n, DataType::Boolean, false);
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![
        text("name"),
        text("statement"),
        flag("is_holdable"),
        flag("is_binary"),
        flag("is_scrollable"),
        Field::new("creation_time", time, false),
    ]));
    let flags = |f: fn(&Listed) -> bool| {
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(f(r))))) as _
    };
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.1))),
            flags(|r| r.2),
            flags(|_| false),
            flags(|r| r.3),
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.4))
                    .with_timezone("UTC"),
            ),
        ],
    )?)
}

/// A connection's cursors, by name.
#[derive(Default)]
pub struct Cursors(HashMap<String, Cursor>);

impl Cursors {
    /// DECLARE checked that the name is free (42P03) before it ran the query.
    pub fn declare(&mut self, name: String, cursor: Cursor) {
        self.0.insert(name, cursor);
    }

    pub fn get(&mut self, name: &str) -> Result<&mut Cursor> {
        self.0
            .get_mut(name)
            .ok_or_else(|| anyhow::anyhow!(missing(name)))
    }

    /// The columns of `name`, for Describe; None when there is no such cursor yet.
    pub fn schema(&self, name: &str) -> Option<SchemaRef> {
        self.0.get(name).map(Cursor::schema)
    }

    pub fn close(&mut self, name: &str) -> Result<()> {
        match self.0.remove(name) {
            Some(_) => Ok(()),
            None => bail!(missing(name)),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn close_all(&mut self) {
        self.0.clear();
    }

    /// The block ended: its cursors close, but for WITH HOLD ones of a block that committed.
    pub fn end(&mut self, committed: bool) {
        self.0.retain(|_, c| !c.in_block || (c.hold && committed));
        for cursor in self.0.values_mut() {
            cursor.in_block = false;
        }
    }

    /// ROLLBACK TO savepoint `i`: the cursors declared after it close.
    pub fn rollback_to(&mut self, i: usize) {
        self.0.retain(|_, c| !c.in_block || c.depth <= i);
    }

    /// RELEASE of savepoint `i`: its cursors belong to the savepoint before it.
    pub fn release(&mut self, i: usize) {
        for cursor in self.0.values_mut() {
            cursor.depth = cursor.depth.min(i);
        }
    }
}

fn missing(name: &str) -> Refusal {
    Refusal::new("34000", format!("cursor \"{name}\" does not exist"))
}
