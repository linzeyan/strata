//! Per-segment column min/max, used to skip segments that cannot match a scan's filters; within
//! a segment, the row groups' own statistics skip row groups the same way (D34).
//!
//! Values are stored as text (Arrow's cast to and from Utf8) so that `strata.segments` holds them
//! in one `text[]` per bound whatever the column types are, and they stay readable in psql.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::Accumulator;
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::file::metadata::RowGroupMetaData;
use datafusion::parquet::schema::types::SchemaDescriptor;
use datafusion::physical_optimizer::pruning::PruningPredicate;

use crate::storage::Segment;

/// Min and max of every column, the column of attnum `n` at index `n - 1`; `None` where a column
/// holds only NULLs, and at the indexes of columns dropped. A column added by ALTER TABLE since
/// is past the end. Placed by attnum, the bounds of a segment stay right as columns come and go.
pub struct Bounds {
    pub min: Vec<Option<String>>,
    pub max: Vec<Option<String>>,
}

/// The bounds of a segment, taken batch by batch as a flush writes them.
pub struct BoundsBuilder {
    /// None for an array's column, which has no bounds (to_text): Arrow cannot order lists of
    /// other depths, `{}` and `{{5},{6}}` of one int[] column, and the flush would fail.
    min: Vec<Option<MinAccumulator>>,
    max: Vec<Option<MaxAccumulator>>,
}

impl BoundsBuilder {
    pub fn new(schema: &Schema) -> Result<Self> {
        let types = || {
            (schema.fields().iter())
                .map(|f| f.data_type())
                .map(|t| (!matches!(t, DataType::List(_))).then_some(t))
        };
        Ok(Self {
            min: types()
                .map(|t| t.map(MinAccumulator::try_new).transpose())
                .collect::<Result<_, _>>()?,
            max: types()
                .map(|t| t.map(MaxAccumulator::try_new).transpose())
                .collect::<Result<_, _>>()?,
        })
    }

    pub fn update(&mut self, batch: &RecordBatch) -> Result<()> {
        for (i, column) in batch.columns().iter().enumerate() {
            if let Some(min) = &mut self.min[i] {
                min.update_batch(std::slice::from_ref(column))?;
            }
            if let Some(max) = &mut self.max[i] {
                max.update_batch(std::slice::from_ref(column))?;
            }
        }
        Ok(())
    }

    /// The bounds, for columns of `attnums` in the order of the schema.
    pub fn finish(mut self, attnums: &[i16]) -> Result<Bounds> {
        let slots = attnums.iter().map(|&a| a as usize).max().unwrap_or(0);
        let (mut min, mut max) = (vec![None; slots], vec![None; slots]);
        for (i, &attnum) in attnums.iter().enumerate() {
            if let Some(acc) = &mut self.min[i] {
                min[attnum as usize - 1] = to_text(&acc.evaluate()?)?;
            }
            if let Some(acc) = &mut self.max[i] {
                max[attnum as usize - 1] = to_text(&acc.evaluate()?)?;
            }
        }
        Ok(Bounds { min, max })
    }
}

fn to_text(value: &ScalarValue) -> Result<Option<String>> {
    // No bound, which means unknown: a bytea's bytes need not be text, nor read back as the same
    // bytes, and no filter on an array or vector is pruned by one; nor on a composite.
    // Nor an interval's bytes in its segment (storage::to_file), nor 24:00:00, which Arrow has
    // no text for.
    if matches!(
        value.data_type(),
        DataType::Binary | DataType::List(_) | DataType::FixedSizeBinary(_) | DataType::Struct(_)
    ) || matches!(value, ScalarValue::Time64Microsecond(Some(t)) if *t >= crate::datetime::USECS_PER_DAY)
    {
        return Ok(None);
    }
    // ±infinity (types.rs Micros, Days), which Arrow has no text for.
    match value {
        ScalarValue::TimestampMicrosecond(Some(i64::MAX), _)
        | ScalarValue::Date32(Some(i32::MAX)) => {
            return Ok(Some("infinity".to_owned()));
        }
        ScalarValue::TimestampMicrosecond(Some(i64::MIN), _)
        | ScalarValue::Date32(Some(i32::MIN)) => {
            return Ok(Some("-infinity".to_owned()));
        }
        _ => {}
    }
    let text = cast(&value.to_array()?, &DataType::Utf8)?;
    let text = text.as_string::<i32>();
    Ok((!text.is_null(0)).then(|| text.value(0).to_owned()))
}

/// Which segments may hold rows matching `predicate`, over the table's columns `schema` of
/// `attnums`; `false` means the segment is skipped.
pub fn keep(
    predicate: &PruningPredicate,
    schema: &SchemaRef,
    attnums: &[i16],
    segments: &[Segment],
) -> Result<Vec<bool>> {
    Ok(predicate.prune(&SegmentStatistics {
        schema,
        attnums,
        segments,
    })?)
}

struct SegmentStatistics<'a> {
    schema: &'a SchemaRef,
    attnums: &'a [i16],
    segments: &'a [Segment],
}

impl SegmentStatistics<'_> {
    fn values(
        &self,
        column: &Column,
        bound: impl Fn(&Segment) -> &[Option<String>],
    ) -> Option<ArrayRef> {
        let index = self.schema.index_of(&column.name).ok()?;
        // Arrays and vectors have no bounds; and Arrow casts a NULL text to a list as [NULL], a
        // bound that would rule every segment out.
        if self.schema.field(index).data_type().is_nested() {
            return None;
        }
        // numeric's text: its bounds are numbers, which a text comparison would misorder.
        if crate::pgtypes::is_numeric(self.schema.field(index)) {
            return None;
        }
        let slot = self.attnums[index] as usize - 1;
        // Past the end: the column was added since the segment was written, and is NULL there.
        let text: StringArray = self
            .segments
            .iter()
            .map(|s| bound(s).get(slot).cloned().flatten())
            .collect();
        // A value that does not parse becomes NULL, which only means "unknown": the segment is kept.
        let text: ArrayRef = Arc::new(text);
        let to = self.schema.field(index).data_type();
        crate::types::values_from_text(&text, to, &Default::default(), &Default::default()).ok()
    }
}

impl PruningStatistics for SegmentStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, |s| &s.min)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, |s| &s.max)
    }

    fn num_containers(&self) -> usize {
        self.segments.len()
    }

    fn null_counts(&self, _column: &Column) -> Option<ArrayRef> {
        None
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        None
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// A scan's filters, to skip the row groups of a segment whose statistics rule them out, and the
/// row groups it looked at and skipped, for its log.
pub struct RowGroupPruning<'a> {
    pub predicate: &'a PruningPredicate,
    /// The table schema the predicate was built for, and the attnums of its columns.
    pub schema: &'a SchemaRef,
    pub attnums: &'a [i16],
    pub groups: usize,
    pub skipped: usize,
}

impl RowGroupPruning<'_> {
    /// Whether each of `groups` may hold matches, from a file of Arrow schema `file` and Parquet
    /// schema `parquet`.
    pub fn keep(
        &mut self,
        file: &Schema,
        parquet: &SchemaDescriptor,
        groups: &[RowGroupMetaData],
    ) -> Result<Vec<bool>> {
        let keep = self.predicate.prune(&RowGroupStatistics {
            pruning: self,
            file,
            parquet,
            groups,
        })?;
        self.groups += keep.len();
        self.skipped += keep.iter().filter(|k| !**k).count();
        Ok(keep)
    }
}

struct RowGroupStatistics<'a> {
    pruning: &'a RowGroupPruning<'a>,
    file: &'a Schema,
    parquet: &'a SchemaDescriptor,
    groups: &'a [RowGroupMetaData],
}

impl<'a> RowGroupStatistics<'a> {
    /// The statistics of `column` in this file, found by attnum, as `decode` finds its values: a
    /// column dropped and added again under its name is another column (D31). `None`, which only
    /// means "unknown", where the file does not have it, and for floats: Parquet leaves NaN out
    /// of their min and max, while DataFusion orders it above every number, so `x > 5` would
    /// skip a group whose only match is NaN.
    fn converter(&self, column: &Column) -> Option<StatisticsConverter<'a>> {
        let index = self.pruning.schema.index_of(&column.name).ok()?;
        let id = self.pruning.attnums[index].to_string();
        let field = self
            .file
            .fields()
            .iter()
            .find(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(&id))?;
        if field.data_type().is_floating() {
            return None;
        }
        let converter = StatisticsConverter::try_new(field.name(), self.file, self.parquet).ok()?;
        // A null count the file does not have is unknown, not 0: `x IS NULL` would skip groups.
        Some(converter.with_missing_null_counts_as_zero(false))
    }
}

impl PruningStatistics for RowGroupStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_mins(self.groups).ok()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_maxes(self.groups).ok()
    }

    fn num_containers(&self) -> usize {
        self.groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let counts = self
            .converter(column)?
            .row_group_null_counts(self.groups)
            .ok()?;
        Some(Arc::new(counts))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let rows: UInt64Array = self.groups.iter().map(|g| g.num_rows() as u64).collect();
        Some(Arc::new(rows))
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

#[cfg(test)]
mod tests {

    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, TimestampMicrosecondArray,
    };
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::DFSchema;
    use datafusion::execution::context::ExecutionProps;
    use datafusion::logical_expr::Expr;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion::prelude::{col, lit};

    use super::*;
    use crate::types::PgType;

    /// Attnums 1, 2, ... for the columns of `schema`.
    fn attnums(schema: &Schema) -> Vec<i16> {
        (1..=schema.fields().len() as i16).collect()
    }

    fn bounds(batch: &RecordBatch) -> Result<Bounds> {
        let mut builder = BoundsBuilder::new(&batch.schema())?;
        builder.update(batch)?;
        builder.finish(&attnums(&batch.schema()))
    }

    const TYPES: [PgType; 11] = [
        PgType::Int2,
        PgType::Int4,
        PgType::Int8,
        PgType::Float4,
        PgType::Float8,
        PgType::Text,
        PgType::Bool,
        PgType::Date,
        PgType::Timestamp,
        PgType::TimestampTz,
        PgType::Numeric {
            precision: 28,
            scale: 4,
        },
    ];

    /// One column per supported type, with values whose text form is easy to get wrong.
    fn every_type() -> RecordBatch {
        let fields: Vec<Field> = TYPES
            .iter()
            .map(|t| Field::new(t.name(), t.arrow(), true))
            .collect();
        let micros = [-1_000_001_i64, 1_700_000_000_123_456, 0];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int16Array::from(vec![Some(-32768), None, Some(32767)])),
            Arc::new(Int32Array::from(vec![Some(7), Some(-7), None])),
            Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX, 0])),
            Arc::new(Float32Array::from(vec![0.1_f32, -3.4e38, 1e-45])),
            Arc::new(Float64Array::from(vec![
                0.1 + 0.2,
                -1e-300,
                1.7976931348623157e308,
            ])),
            Arc::new(StringArray::from(vec![
                Some("b"),
                Some(""),
                Some("é, \"x\""),
            ])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            Arc::new(Date32Array::from(vec![-719_162, 0, 2_932_896])),
            Arc::new(TimestampMicrosecondArray::from(micros.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(micros.to_vec()).with_timezone("UTC")),
            Arc::new(
                Decimal128Array::from(vec![Some(1 - 10_i128.pow(28)), None, Some(5)])
                    .with_precision_and_scale(28, 4)
                    .unwrap(),
            ),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    // A bound that comes back different from what was stored would skip segments holding matches.
    #[test]
    fn bounds_survive_the_text_round_trip() {
        round_trip(&every_type());
    }

    // A time's bounds come back as they went. 24:00:00, which Arrow has no text for, and an
    // interval's bytes in its segment (storage::to_file) are no bound: no filter prunes by them.
    #[test]
    fn time_bounds_and_none_where_there_is_no_text() {
        use datafusion::arrow::array::{FixedSizeBinaryArray, Time64MicrosecondArray};
        let times = || Field::new("t", PgType::Time.arrow(), true);
        let micros = vec![0, 45_296_789_012, 86_399_999_999];
        let schema = Arc::new(Schema::new(vec![times()]));
        let column = Arc::new(Time64MicrosecondArray::from(micros));
        round_trip(&RecordBatch::try_new(schema, vec![column]).unwrap());
        let fields = vec![
            times(),
            Field::new("i", crate::storage::FILE_INTERVAL, true),
        ];
        let midnight = Time64MicrosecondArray::from(vec![0, crate::datetime::USECS_PER_DAY]);
        let bytes = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2; 16]].into_iter()).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            vec![Arc::new(midnight), Arc::new(bytes)],
        )
        .unwrap();
        let bounds = bounds(&batch).unwrap();
        assert_eq!(bounds.min, vec![Some("00:00:00".to_owned()), None]);
        assert_eq!(bounds.max, vec![None, None]);
    }

    // ±infinity (types.rs Micros, Days) as bounds: Arrow has no text for them, and a flush with
    // them failed.
    #[test]
    fn infinite_bounds_survive_the_text_round_trip() {
        let types = [PgType::Date, PgType::Timestamp, PgType::TimestampTz];
        let fields: Vec<Field> = (types.iter())
            .map(|t| Field::new(t.name(), t.arrow(), true))
            .collect();
        let micros = [i64::MIN, 1_700_000_000_123_456, i64::MAX];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from(vec![i32::MAX, 0, i32::MIN])),
            Arc::new(TimestampMicrosecondArray::from(micros.to_vec())),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(0), Some(i64::MAX), None])
                    .with_timezone("UTC"),
            ),
        ];
        round_trip(&RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap());
    }

    fn round_trip(batch: &RecordBatch) {
        let bounds = bounds(batch).unwrap();
        let segment = Segment {
            id: 1,
            path: String::new(),
            bytes: 0,
            rows: 3,
            min: bounds.min,
            max: bounds.max,
            deleted: Vec::new(),
            ann: Vec::new(),
        };
        let schema = batch.schema();
        let stats = SegmentStatistics {
            schema: &schema,
            attnums: &attnums(&schema),
            segments: std::slice::from_ref(&segment),
        };
        for (i, field) in schema.fields().iter().enumerate() {
            let column = Column::new_unqualified(field.name());
            let mut lo = MinAccumulator::try_new(field.data_type()).unwrap();
            let mut hi = MaxAccumulator::try_new(field.data_type()).unwrap();
            lo.update_batch(&[batch.column(i).clone()]).unwrap();
            hi.update_batch(&[batch.column(i).clone()]).unwrap();
            let got_lo =
                ScalarValue::try_from_array(&stats.min_values(&column).unwrap(), 0).unwrap();
            let got_hi =
                ScalarValue::try_from_array(&stats.max_values(&column).unwrap(), 0).unwrap();
            assert_eq!(got_lo, lo.evaluate().unwrap(), "min of {}", field.name());
            assert_eq!(got_hi, hi.evaluate().unwrap(), "max of {}", field.name());
        }
    }

    // A flush feeds a segment's rows in batches; bounds narrower than the rows would skip a
    // segment that holds matches.
    #[test]
    fn bounds_taken_batch_by_batch_cover_every_row() {
        let batch = every_type();
        let mut builder = BoundsBuilder::new(&batch.schema()).unwrap();
        for row in 0..batch.num_rows() {
            builder.update(&batch.slice(row, 1)).unwrap();
        }
        let all = attnums(&batch.schema());
        let (whole, split) = (bounds(&batch).unwrap(), builder.finish(&all).unwrap());
        assert_eq!((split.min, split.max), (whole.min, whole.max));
    }

    #[test]
    fn all_null_columns_have_no_bounds() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![None, None]))])
                .unwrap();
        let bounds = bounds(&batch).unwrap();
        assert_eq!((bounds.min, bounds.max), (vec![None], vec![None]));
    }

    // An int[] column holds arrays of any dimensions: `{}` beside `{{5},{6},{7}}` failed the
    // partition's flush on every try, and its hot rows stayed hot.
    #[test]
    fn arrays_of_other_depths_have_no_bounds() {
        use datafusion::arrow::array::{Int32Builder, ListBuilder};
        let mut lists = ListBuilder::new(ListBuilder::new(Int32Builder::new()));
        lists.append(true);
        for v in [5, 6, 7] {
            lists.values().values().append_value(v);
            lists.values().append(true);
        }
        lists.append(true);
        let lists = lists.finish();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            lists.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(lists)]).unwrap();
        let bounds = bounds(&batch).unwrap();
        assert_eq!((bounds.min, bounds.max), (vec![None], vec![None]));
    }

    /// Segments of ids 1..=100, 101..=200, ... with `tag` = 'a', 'b', ... and one all-NULL `n`.
    fn segments(count: i64) -> (SchemaRef, Vec<RecordBatch>, Vec<Segment>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
            Field::new("n", DataType::Int64, true),
        ]));
        let mut batches = Vec::new();
        let mut segments = Vec::new();
        for s in 0..count {
            let ids: Vec<i64> = (s * 100 + 1..=(s + 1) * 100).collect();
            let tag = char::from(b'a' + s as u8).to_string();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(vec![tag.as_str(); 100])),
                    Arc::new(Int64Array::from(vec![None; 100])),
                ],
            )
            .unwrap();
            let bounds = bounds(&batch).unwrap();
            segments.push(Segment {
                id: s,
                path: String::new(),
                bytes: 0,
                rows: 100,
                min: bounds.min,
                max: bounds.max,
                deleted: Vec::new(),
                ann: Vec::new(),
            });
            batches.push(batch);
        }
        (schema, batches, segments)
    }

    // The property that matters: every segment holding a matching row is kept.
    #[test]
    fn segments_with_matches_are_never_skipped() {
        let (schema, batches, segments) = segments(5);
        let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let props = ExecutionProps::new();
        let cases: Vec<(Expr, usize)> = vec![
            (col("id").eq(lit(150_i64)), 1),
            (col("id").gt(lit(250_i64)), 3),
            (col("id").between(lit(100_i64), lit(101_i64)), 2),
            (col("id").lt(lit(1_i64)), 0),
            (col("id").lt(lit(50_i64)).or(col("id").gt(lit(450_i64))), 2),
            (col("tag").eq(lit("c")), 1),
            (
                col("tag").gt_eq(lit("d")).and(col("id").lt(lit(350_i64))),
                1,
            ),
            // Neither can be decided from min/max, so nothing is skipped.
            (col("n").eq(lit(1_i64)), 5),
            ((col("id") % lit(7_i64)).eq(lit(0_i64)), 5),
        ];
        for (expr, want_kept) in cases {
            let physical = create_physical_expr(&expr, &df_schema, &props).unwrap();
            let predicate = PruningPredicate::try_new(physical.clone(), schema.clone()).unwrap();
            let kept = keep(&predicate, &schema, &attnums(&schema), &segments).unwrap();
            for (batch, &k) in batches.iter().zip(&kept) {
                let matches = physical.evaluate(batch).unwrap().into_array(100).unwrap();
                let matches = matches.as_boolean();
                assert!(
                    k || matches.true_count() == 0,
                    "{expr} skipped a segment with matches"
                );
            }
            let n = kept.iter().filter(|&&k| k).count();
            assert_eq!(n, want_kept, "{expr} kept {kept:?}");
        }
    }

    // ALTER TABLE: id (attnum 1) dropped, and a column of attnum 4 added since the segments were
    // written. Read by position, tag would get id's bounds, '1' to '100' as text, and skip every
    // segment for tag = 'c'; the added column would get n's.
    #[test]
    fn bounds_are_found_by_attnum_after_alter_table() {
        let (_, batches, segments) = segments(3);
        let schema = Arc::new(Schema::new(vec![
            Field::new("tag", DataType::Utf8, false),
            Field::new("n", DataType::Int64, true),
            Field::new("added", DataType::Int64, true),
        ]));
        let attnums = [2, 3, 4];
        let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let props = ExecutionProps::new();
        for (expr, want_kept) in [
            (col("tag").eq(lit("c")), 1),
            (col("tag").gt_eq(lit("b")), 2),
            (col("n").eq(lit(1_i64)), 3),
            (col("added").eq(lit(1_i64)), 3),
        ] {
            let physical = create_physical_expr(&expr, &df_schema, &props).unwrap();
            let predicate = PruningPredicate::try_new(physical, schema.clone()).unwrap();
            let kept = keep(&predicate, &schema, &attnums, &segments).unwrap();
            assert_eq!(kept.iter().filter(|&&k| k).count(), want_kept, "{expr}");
        }
        // The bounds a flush writes now leave the dropped column's place empty.
        let now = RecordBatch::try_new(
            schema.clone(),
            vec![
                batches[0].column(1).clone(),
                batches[0].column(2).clone(),
                Arc::new(Int64Array::from(vec![7; 100])),
            ],
        )
        .unwrap();
        let mut builder = BoundsBuilder::new(&schema).unwrap();
        builder.update(&now).unwrap();
        let bounds = builder.finish(&attnums).unwrap();
        let some = |v: &str| Some(v.to_owned());
        assert_eq!(bounds.min, [None, some("a"), None, some("7")]);
        assert_eq!(bounds.max, [None, some("a"), None, some("7")]);
    }
}
