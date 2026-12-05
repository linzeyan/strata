//! Compiled expressions (D45): filters, projections and aggregate arguments over number, date and
//! timestamp columns, compiled with Cranelift into one loop over the batch. DataFusion evaluates
//! an expression a node at a time, each node a pass over the batch into an array of its own;
//! `price * (1 - discount) * (1 + tax)` is four passes and three intermediate arrays, compiled it
//! is one pass. As SingleStore compiles its plans, the code is kept by the expression's shape, its
//! literals passed in when it runs: the same query with other values runs the same code.
//!
//! The compiled code answers exactly as DataFusion would or not at all. A batch where it cannot
//! tell (an overflow, a division by zero, NULLs under AND, OR or NOT outside a filter) is evaluated
//! again by the expression it was compiled from, which then answers or fails as it always did.

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use cranelift_codegen::ir::condcodes::{FloatCC, IntCC};
use cranelift_codegen::ir::{AbiParam, Block, InstBuilder, MemFlagsData, Value, types};
use cranelift_codegen::settings::{self, Configurable};
use cranelift_frontend::{FunctionBuilder, FunctionBuilderContext};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module, default_libcall_names};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, PrimitiveArray};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Schema,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, Literal, NegativeExpr, NotExpr,
};
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr, conjunction_opt};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::scalar::ScalarValue;
use tracing::warn;

// Literals are passed as 8-byte slots and read back at their own width from the slot's start.
#[cfg(not(target_endian = "little"))]
compile_error!("jit.rs reads narrow literals from the low bytes of their slots");

/// Fewer operators than this are left to DataFusion: one comparison or one arithmetic operator is
/// a single vectorized arrow kernel already, which a scalar loop does not beat.
const MIN_OPERATORS: usize = 2;

/// More operators than this are left to DataFusion too: cranelift's register allocation grows
/// faster than the code. A one-row `WHERE c = 0 OR c = 1 OR ...` in a debug build spent 0.08 s
/// compiling 511 operators, 0.22 s for 1023, 0.79 s for 2047 and 2.8 s for 4095 (the same
/// statements with the JIT off, subtracted).
const MAX_OPERATORS: usize = 512;

/// Compiled shapes kept. Past this the cache starts over; code in use stays alive with its users.
const SHAPES: usize = 1024;

/// Replaces the expressions it can compile in FilterExec, ProjectionExec and the arguments of a
/// first-stage AggregateExec. Runs after DataFusion's own rules: they look into expressions
/// (equivalences, statistics, pushdown), and a compiled one is opaque to them.
#[derive(Debug)]
pub struct Compile;

impl PhysicalOptimizerRule for Compile {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(filter) = node.downcast_ref::<FilterExec>()
                && let Some(predicate) =
                    filter_predicate(filter.predicate(), &filter.input().schema())
            {
                let filter = FilterExecBuilder::from(filter)
                    .with_predicate(predicate)
                    .build()?;
                return Ok(Transformed::yes(Arc::new(filter) as Arc<dyn ExecutionPlan>));
            }
            if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                let schema = projection.input().schema();
                let mut changed = false;
                let exprs: Vec<ProjectionExpr> = projection
                    .expr()
                    .iter()
                    .map(|p| ProjectionExpr {
                        expr: match JitExpr::value(&p.expr, &schema) {
                            Some(jit) => {
                                changed = true;
                                jit
                            }
                            None => p.expr.clone(),
                        },
                        alias: p.alias.clone(),
                    })
                    .collect();
                if changed {
                    let projection = ProjectionExec::try_new(exprs, projection.input().clone())?;
                    return Ok(Transformed::yes(
                        Arc::new(projection) as Arc<dyn ExecutionPlan>
                    ));
                }
            }
            if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
                && matches!(
                    aggregate.mode(),
                    AggregateMode::Partial
                        | AggregateMode::Single
                        | AggregateMode::SinglePartitioned
                )
            {
                let schema = aggregate.input_schema();
                let mut changed = false;
                let mut functions = Vec::with_capacity(aggregate.aggr_expr().len());
                for function in aggregate.aggr_expr() {
                    let args: Vec<_> = function
                        .expressions()
                        .iter()
                        .map(|arg| match JitExpr::value(arg, &schema) {
                            Some(jit) => {
                                changed = true;
                                jit
                            }
                            None => arg.clone(),
                        })
                        .collect();
                    let order_bys = function
                        .order_bys()
                        .iter()
                        .map(|s| s.expr.clone())
                        .collect();
                    functions.push(match function.with_new_expressions(args, order_bys) {
                        Some(f) => Arc::new(f),
                        None => function.clone(),
                    });
                }
                if changed {
                    let aggregate = aggregate.with_new_aggr_exprs(functions);
                    return Ok(Transformed::yes(
                        Arc::new(aggregate) as Arc<dyn ExecutionPlan>
                    ));
                }
            }
            Ok(Transformed::no(node))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_jit"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The compiled predicate: the longest run of leading conjuncts (in filters::QualOrder's order)
/// that compiles, ANDed with the rest. An AND evaluates its right side only for the rows its left side keeps (vendor BinaryExpr,
/// filters::quals); the compiled run stays in front, so what is evaluated after it is unchanged.
fn filter_predicate(
    predicate: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut conjuncts = Vec::new();
    split_and(predicate, &mut conjuncts);
    let operators = |e: &Arc<dyn PhysicalExpr>| {
        let mut builder = Builder::new(schema);
        builder
            .node(e, true)
            .filter(|n| n.ty() == Ty::Bool)
            .map(|n| n.operators())
    };
    // Each AND joining the run is an operator of its own.
    let mut total = 0;
    let run = conjuncts
        .iter()
        .take_while(|e| {
            operators(e).is_some_and(|n| {
                total += n + usize::from(total > 0);
                total <= MAX_OPERATORS
            })
        })
        .count();
    if run == 0 {
        return None;
    }
    // conjunction_opt halves a long chain (vendor datafusion-physical-expr); its first operand
    // stays the leftmost, evaluated first.
    let head = conjunction_opt(conjuncts[..run].iter().cloned())?;
    let jit = JitExpr::compile_expr(&head, schema, true)?;
    conjunction_opt(std::iter::once(jit).chain(conjuncts[run..].iter().cloned()))
}

/// `e`'s conjuncts in order, left-deep as the planner builds them.
fn split_and(e: &Arc<dyn PhysicalExpr>, out: &mut Vec<Arc<dyn PhysicalExpr>>) {
    match e.downcast_ref::<BinaryExpr>() {
        Some(b) if *b.op() == Operator::And => {
            split_and(b.left(), out);
            split_and(b.right(), out);
        }
        _ => out.push(e.clone()),
    }
}

/// A machine type the compiled code computes in. Dates are i32 days, timestamps i64 in their unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Prim {
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
}

impl Prim {
    fn of(ty: &DataType) -> Option<Self> {
        Some(match ty {
            DataType::Int8 => Prim::I8,
            DataType::Int16 => Prim::I16,
            DataType::Int32 | DataType::Date32 => Prim::I32,
            DataType::Int64 | DataType::Date64 | DataType::Timestamp(..) => Prim::I64,
            DataType::Float32 => Prim::F32,
            DataType::Float64 => Prim::F64,
            _ => return None,
        })
    }

    fn ir(self) -> types::Type {
        match self {
            Prim::I8 => types::I8,
            Prim::I16 => types::I16,
            Prim::I32 => types::I32,
            Prim::I64 => types::I64,
            Prim::F32 => types::F32,
            Prim::F64 => types::F64,
        }
    }

    fn bytes(self) -> i64 {
        i64::from(self.ir().bytes())
    }

    fn float(self) -> bool {
        matches!(self, Prim::F32 | Prim::F64)
    }

    fn name(self) -> &'static str {
        match self {
            Prim::I8 => "i8",
            Prim::I16 => "i16",
            Prim::I32 => "i32",
            Prim::I64 => "i64",
            Prim::F32 => "f32",
            Prim::F64 => "f64",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ty {
    Num(Prim),
    Bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Arith {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// An expression as the compiler sees it. Columns and literals are slots, filled when it runs.
#[derive(Debug)]
enum Node {
    Column(usize, Prim),
    Literal(usize, Prim),
    Arith {
        op: Arith,
        ty: Prim,
        /// Integer overflow fails (BinaryExpr's fail_on_overflow) rather than wrapping.
        checked: bool,
        l: Box<Node>,
        r: Box<Node>,
    },
    Neg(Prim, Box<Node>),
    /// strata_float_key: -0 as 0 and every NaN as one, the float Postgres compares.
    Key(Prim, Box<Node>),
    Cast(Prim, Prim, Box<Node>),
    Cmp(IntCC, Prim, Box<Node>, Box<Node>),
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Not(Box<Node>),
}

impl Node {
    fn ty(&self) -> Ty {
        match self {
            Node::Column(_, p) | Node::Literal(_, p) | Node::Neg(p, _) | Node::Key(p, _) => {
                Ty::Num(*p)
            }
            Node::Arith { ty, .. } | Node::Cast(_, ty, _) => Ty::Num(*ty),
            Node::Cmp(..) | Node::And(..) | Node::Or(..) | Node::Not(_) => Ty::Bool,
        }
    }

    fn operators(&self) -> usize {
        match self {
            Node::Column(..) | Node::Literal(..) => 0,
            Node::Neg(_, e) | Node::Key(_, e) | Node::Cast(_, _, e) | Node::Not(e) => {
                1 + e.operators()
            }
            Node::Arith { l, r, .. } | Node::Cmp(_, _, l, r) | Node::And(l, r) | Node::Or(l, r) => {
                1 + l.operators() + r.operators()
            }
        }
    }
}

/// The shape: what the code depends on, literal values not included.
impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Node::Column(i, p) => write!(f, "c{i}:{}", p.name()),
            Node::Literal(i, p) => write!(f, "${i}:{}", p.name()),
            Node::Arith {
                op,
                ty,
                checked,
                l,
                r,
            } => {
                let op = match op {
                    Arith::Add => "+",
                    Arith::Sub => "-",
                    Arith::Mul => "*",
                    Arith::Div => "/",
                    Arith::Rem => "%",
                };
                let wrap = if *checked || ty.float() { "" } else { "~" };
                write!(f, "({l} {op}{wrap} {r})")
            }
            Node::Neg(_, e) => write!(f, "(-{e})"),
            Node::Key(_, e) => write!(f, "key({e})"),
            Node::Cast(_, to, e) => write!(f, "{e}::{}", to.name()),
            Node::Cmp(cc, _, l, r) => {
                let op = match cc {
                    IntCC::Equal => "=",
                    IntCC::NotEqual => "<>",
                    IntCC::SignedLessThan => "<",
                    IntCC::SignedLessThanOrEqual => "<=",
                    IntCC::SignedGreaterThan => ">",
                    _ => ">=",
                };
                write!(f, "({l} {op} {r})")
            }
            Node::And(l, r) => write!(f, "({l} AND {r})"),
            Node::Or(l, r) => write!(f, "({l} OR {r})"),
            Node::Not(e) => write!(f, "(NOT {e})"),
        }
    }
}

/// Turns a PhysicalExpr into a Node, collecting the columns and literals it reads.
struct Builder<'a> {
    schema: &'a Schema,
    /// The batch column of each column slot.
    columns: Vec<(usize, Prim)>,
    literals: Vec<u64>,
    /// No AND, OR or NOT whose answer for a NULL input is not NULL (`NULL AND false` is false).
    /// In a filter's leading ANDs NULL and false both drop the row, so those count as strict.
    strict: bool,
}

impl<'a> Builder<'a> {
    fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            columns: Vec::new(),
            literals: Vec::new(),
            strict: true,
        }
    }

    /// `filter_and`: `e` is in the chain of ANDs at the top of a filter.
    fn node(&mut self, e: &Arc<dyn PhysicalExpr>, filter_and: bool) -> Option<Node> {
        if let Some(c) = e.downcast_ref::<Column>() {
            let p = Prim::of(self.schema.fields().get(c.index())?.data_type())?;
            let slot = match self.columns.iter().position(|&(i, _)| i == c.index()) {
                Some(slot) => slot,
                None => {
                    self.columns.push((c.index(), p));
                    self.columns.len() - 1
                }
            };
            return Some(Node::Column(slot, p));
        }
        if let Some(l) = e.downcast_ref::<Literal>() {
            let (p, bits) = literal(l.value())?;
            self.literals.push(bits);
            return Some(Node::Literal(self.literals.len() - 1, p));
        }
        if let Some(b) = e.downcast_ref::<BinaryExpr>() {
            return self.binary(b, filter_and);
        }
        if let Some(n) = e.downcast_ref::<NotExpr>() {
            self.strict = false;
            let inner = self.node(n.arg(), false)?;
            return (inner.ty() == Ty::Bool).then(|| Node::Not(Box::new(inner)));
        }
        if let Some(n) = e.downcast_ref::<NegativeExpr>() {
            let inner = self.node(n.arg(), false)?;
            let Ty::Num(p) = inner.ty() else {
                return None;
            };
            return Some(Node::Neg(p, Box::new(inner)));
        }
        if let Some(f) = e.downcast_ref::<ScalarFunctionExpr>()
            && f.name() == crate::types::FLOAT_KEY
            && let [arg] = f.args()
        {
            let inner = self.node(arg, false)?;
            let Ty::Num(p) = inner.ty() else {
                return None;
            };
            return p.float().then(|| Node::Key(p, Box::new(inner)));
        }
        if let Some(c) = e.downcast_ref::<CastExpr>() {
            let inner = self.node(c.expr(), false)?;
            let Ty::Num(from) = inner.ty() else {
                return None;
            };
            let to = Prim::of(c.cast_type())?;
            // Only casts that cannot fail or lose an integer: wider integers, integers to floats,
            // float4 to float8. Not between dates, timestamps and integers, whose units differ.
            let source = c.expr().data_type(self.schema).ok()?;
            let plain = |t: &DataType| t.is_integer() || t.is_floating();
            if !plain(&source) || !plain(c.cast_type()) {
                return None;
            }
            let widens = match (from, to) {
                (a, b) if a == b => true,
                (a, b) if !a.float() && !b.float() => b.bytes() > a.bytes(),
                (a, b) if !a.float() && b.float() => true,
                (Prim::F32, Prim::F64) => true,
                _ => false,
            };
            return widens.then(|| Node::Cast(from, to, Box::new(inner)));
        }
        None
    }

    fn binary(&mut self, b: &BinaryExpr, filter_and: bool) -> Option<Node> {
        let op = *b.op();
        if matches!(op, Operator::And | Operator::Or) {
            if op == Operator::Or || !filter_and {
                self.strict = false;
            }
            let nested = op == Operator::And && filter_and;
            let l = self.node(b.left(), nested)?;
            let r = self.node(b.right(), nested)?;
            if l.ty() != Ty::Bool || r.ty() != Ty::Bool {
                return None;
            }
            let (l, r) = (Box::new(l), Box::new(r));
            return Some(if op == Operator::And {
                Node::And(l, r)
            } else {
                Node::Or(l, r)
            });
        }
        // The planner coerced both sides to one type; anything else is not ours to guess at.
        let lt = b.left().data_type(self.schema).ok()?;
        if lt != b.right().data_type(self.schema).ok()? {
            return None;
        }
        let l = self.node(b.left(), false)?;
        let r = self.node(b.right(), false)?;
        let Ty::Num(p) = l.ty() else {
            return None;
        };
        let (l, r) = (Box::new(l), Box::new(r));
        let cc = match op {
            Operator::Eq => Some(IntCC::Equal),
            Operator::NotEq => Some(IntCC::NotEqual),
            Operator::Lt => Some(IntCC::SignedLessThan),
            Operator::LtEq => Some(IntCC::SignedLessThanOrEqual),
            Operator::Gt => Some(IntCC::SignedGreaterThan),
            Operator::GtEq => Some(IntCC::SignedGreaterThanOrEqual),
            _ => None,
        };
        if let Some(cc) = cc {
            return Some(Node::Cmp(cc, p, l, r));
        }
        // Arithmetic on dates and timestamps has other result types; only plain numbers here.
        if !(lt.is_integer() || lt.is_floating()) {
            return None;
        }
        let op = match op {
            Operator::Plus => Arith::Add,
            Operator::Minus => Arith::Sub,
            Operator::Multiply => Arith::Mul,
            Operator::Divide => Arith::Div,
            // A float remainder is fmod, which Cranelift has no instruction for.
            Operator::Modulo if !p.float() => Arith::Rem,
            _ => return None,
        };
        Some(Node::Arith {
            op,
            ty: p,
            checked: b.fail_on_overflow(),
            l,
            r,
        })
    }
}

/// A literal's machine type and its slot's bits; None for NULL and other types.
fn literal(value: &ScalarValue) -> Option<(Prim, u64)> {
    Some(match value {
        ScalarValue::Int8(Some(v)) => (Prim::I8, *v as i64 as u64),
        ScalarValue::Int16(Some(v)) => (Prim::I16, *v as i64 as u64),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => (Prim::I32, *v as i64 as u64),
        ScalarValue::Int64(Some(v))
        | ScalarValue::Date64(Some(v))
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => (Prim::I64, *v as u64),
        ScalarValue::Float32(Some(v)) => (Prim::F32, u64::from(v.to_bits())),
        ScalarValue::Float64(Some(v)) => (Prim::F64, v.to_bits()),
        _ => return None,
    })
}

type Function = unsafe extern "C" fn(*const *const u8, *const u64, i64, *mut u8) -> i32;

/// The machine code of one shape.
struct Code {
    function: Function,
    /// Owns the memory `function` is in; freed when the last expression using it is dropped.
    module: Mutex<Option<JITModule>>,
    shape: String,
    /// Batches the code answered.
    hits: AtomicU64,
}

// The module is only touched to free it, once no expression holds the code.
unsafe impl Send for Code {}
unsafe impl Sync for Code {}

impl Drop for Code {
    fn drop(&mut self) {
        if let Some(module) = self.module.lock().unwrap().take() {
            // SAFETY: the last Arc is going away, so nothing can call `function` any more.
            unsafe { module.free_memory() };
        }
    }
}

static CODE: LazyLock<Mutex<HashMap<String, Arc<Code>>>> = LazyLock::new(Default::default);

/// The code for `node`'s shape, compiled now unless an earlier plan compiled it.
fn code(node: &Node) -> Option<Arc<Code>> {
    let shape = node.to_string();
    if let Some(code) = CODE.lock().unwrap().get(&shape) {
        return Some(code.clone());
    }
    let code = match compile(node) {
        Ok(function) => Arc::new(Code {
            function: function.0,
            module: Mutex::new(Some(function.1)),
            shape: shape.clone(),
            hits: AtomicU64::new(0),
        }),
        Err(e) => {
            warn!(shape, error = format!("{e:#}"), "expression not compiled");
            return None;
        }
    };
    let mut cache = CODE.lock().unwrap();
    if cache.len() >= SHAPES {
        cache.clear();
    }
    Some(cache.entry(shape).or_insert(code).clone())
}

/// SHOW PLANCACHE's rows for compiled shapes: (shape, batches answered).
pub fn list() -> Vec<(String, u64)> {
    CODE.lock()
        .unwrap()
        .values()
        .map(|c| (c.shape.clone(), c.hits.load(Ordering::Relaxed)))
        .collect()
}

/// `fn(columns, literals, rows, out) -> 0, or 1 when the batch must be evaluated by DataFusion`:
/// one loop over the rows writing `node`'s value for each, a byte per boolean.
fn compile(node: &Node) -> anyhow::Result<(Function, JITModule)> {
    let mut flags = settings::builder();
    flags.set("opt_level", "speed")?;
    flags.set("use_colocated_libcalls", "false")?;
    flags.set("is_pic", "false")?;
    let isa = cranelift_native::builder()
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .finish(settings::Flags::new(flags))?;
    let mut module = JITModule::new(JITBuilder::with_isa(isa, default_libcall_names()));
    let ptr = module.target_config().pointer_type();
    let mut ctx = module.make_context();
    let signature = &mut ctx.func.signature;
    signature.params.extend([
        AbiParam::new(ptr),
        AbiParam::new(ptr),
        AbiParam::new(types::I64),
        AbiParam::new(ptr),
    ]);
    signature.returns.push(AbiParam::new(types::I32));
    let mut fctx = FunctionBuilderContext::new();
    {
        let mut b = FunctionBuilder::new(&mut ctx.func, &mut fctx);
        let entry = b.create_block();
        b.append_block_params_for_function_params(entry);
        b.switch_to_block(entry);
        let &[columns, literals, rows, out] = b.block_params(entry) else {
            unreachable!("four parameters");
        };
        let mut column_slots = 0;
        let mut consts = Vec::new();
        slots(node, &mut column_slots, &mut consts);
        let bases: Vec<Value> = (0..column_slots)
            .map(|k| {
                b.ins()
                    .load(ptr, MemFlagsData::trusted(), columns, (k * 8) as i32)
            })
            .collect();
        let consts: Vec<Value> = consts
            .iter()
            .enumerate()
            .map(|(j, p)| match p {
                Some(p) => b
                    .ins()
                    .load(p.ir(), MemFlagsData::trusted(), literals, (j * 8) as i32),
                None => b.ins().iconst(types::I8, 0),
            })
            .collect();
        let header = b.create_block();
        b.append_block_param(header, types::I64);
        let body = b.create_block();
        let exit = b.create_block();
        let fail = b.create_block();
        let zero = b.ins().iconst(types::I64, 0);
        b.ins().jump(header, &[zero.into()]);

        b.switch_to_block(header);
        let i = b.block_params(header)[0];
        let more = b.ins().icmp(IntCC::SignedLessThan, i, rows);
        b.ins().brif(more, body, &[], exit, &[]);

        b.switch_to_block(body);
        let mut generator = Generator {
            b: &mut b,
            i,
            bases,
            consts,
            fail,
        };
        let value = generator.node(node);
        let width = match node.ty() {
            Ty::Bool => 1,
            Ty::Num(p) => p.bytes(),
        };
        let offset = if width == 1 {
            i
        } else {
            b.ins().imul_imm_s(i, width)
        };
        let address = b.ins().iadd(out, offset);
        b.ins().store(MemFlagsData::trusted(), value, address, 0);
        let next = b.ins().iadd_imm_s(i, 1);
        b.ins().jump(header, &[next.into()]);

        b.switch_to_block(exit);
        let ok = b.ins().iconst(types::I32, 0);
        b.ins().return_(&[ok]);
        b.switch_to_block(fail);
        let failed = b.ins().iconst(types::I32, 1);
        b.ins().return_(&[failed]);
        b.seal_all_blocks();
        b.finalize(module.target_config());
    }
    let id = module.declare_function("expr", Linkage::Local, &ctx.func.signature)?;
    module.define_function(id, &mut ctx)?;
    module.clear_context(&mut ctx);
    module.finalize_definitions()?;
    let code = module.get_finalized_function(id);
    // SAFETY: the signature built above is Function's.
    let function = unsafe { std::mem::transmute::<*const u8, Function>(code) };
    Ok((function, module))
}

/// How many column slots `node` reads, and the machine type of each literal slot.
fn slots(node: &Node, columns: &mut usize, literals: &mut Vec<Option<Prim>>) {
    match node {
        Node::Column(i, _) => *columns = (*columns).max(i + 1),
        Node::Literal(i, p) => {
            if literals.len() <= *i {
                literals.resize(i + 1, None);
            }
            literals[*i] = Some(*p);
        }
        Node::Neg(_, e) | Node::Key(_, e) | Node::Cast(_, _, e) | Node::Not(e) => {
            slots(e, columns, literals)
        }
        Node::Arith { l, r, .. } | Node::Cmp(_, _, l, r) | Node::And(l, r) | Node::Or(l, r) => {
            slots(l, columns, literals);
            slots(r, columns, literals);
        }
    }
}

struct Generator<'a, 'b> {
    b: &'a mut FunctionBuilder<'b>,
    i: Value,
    bases: Vec<Value>,
    consts: Vec<Value>,
    fail: Block,
}

impl Generator<'_, '_> {
    fn node(&mut self, node: &Node) -> Value {
        match node {
            Node::Column(slot, p) => {
                let size = p.bytes();
                let offset = if size == 1 {
                    self.i
                } else {
                    self.b.ins().imul_imm_s(self.i, size)
                };
                let address = self.b.ins().iadd(self.bases[*slot], offset);
                self.b
                    .ins()
                    .load(p.ir(), MemFlagsData::trusted(), address, 0)
            }
            Node::Literal(slot, _) => self.consts[*slot],
            Node::Arith {
                op,
                ty,
                checked,
                l,
                r,
            } => {
                let a = self.node(l);
                let c = self.node(r);
                self.arith(*op, *ty, *checked, a, c)
            }
            Node::Neg(p, e) => {
                let a = self.node(e);
                if p.float() {
                    self.b.ins().fneg(a)
                } else {
                    // Negating the smallest integer: DataFusion's answer decides.
                    let min = self.b.ins().iconst(p.ir(), min_of(*p));
                    let is_min = self.b.ins().icmp(IntCC::Equal, a, min);
                    self.fail_if(is_min);
                    self.b.ins().ineg(a)
                }
            }
            Node::Key(p, e) => {
                // As normalize_f64: -0 + 0 is 0, and a NaN of any payload or sign is the one NaN.
                let a = self.node(e);
                let (zero, nan) = match p {
                    Prim::F32 => (self.b.ins().f32const(0.0), self.b.ins().f32const(f32::NAN)),
                    _ => (self.b.ins().f64const(0.0), self.b.ins().f64const(f64::NAN)),
                };
                let sum = self.b.ins().fadd(a, zero);
                let is_nan = self.b.ins().fcmp(FloatCC::Unordered, a, a);
                self.b.ins().select(is_nan, nan, sum)
            }
            Node::Cast(from, to, e) => {
                let a = self.node(e);
                match (from.float(), to.float()) {
                    _ if from == to => a,
                    (false, false) => self.b.ins().sextend(to.ir(), a),
                    (false, true) => {
                        let a = if from.bytes() < 4 {
                            self.b.ins().sextend(types::I32, a)
                        } else {
                            a
                        };
                        self.b.ins().fcvt_from_sint(to.ir(), a)
                    }
                    _ => self.b.ins().fpromote(types::F64, a),
                }
            }
            Node::Cmp(cc, p, l, r) => {
                let a = self.node(l);
                let c = self.node(r);
                if p.float() {
                    let (a, c) = (self.total_order(*p, a), self.total_order(*p, c));
                    self.b.ins().icmp(*cc, a, c)
                } else {
                    self.b.ins().icmp(*cc, a, c)
                }
            }
            Node::And(l, r) => {
                let a = self.node(l);
                let c = self.node(r);
                self.b.ins().band(a, c)
            }
            Node::Or(l, r) => {
                let a = self.node(l);
                let c = self.node(r);
                self.b.ins().bor(a, c)
            }
            Node::Not(e) => {
                let a = self.node(e);
                self.b.ins().bxor_imm_s(a, 1)
            }
        }
    }

    fn fail_if(&mut self, condition: Value) {
        let go_on = self.b.create_block();
        self.b.ins().brif(condition, self.fail, &[], go_on, &[]);
        self.b.switch_to_block(go_on);
    }

    /// The float's bits as an integer that orders as arrow orders floats: IEEE 754 totalOrder
    /// (f64::total_cmp), so -0 < 0 and NaN equals NaN and is above everything.
    fn total_order(&mut self, p: Prim, v: Value) -> Value {
        let (int, shift) = if p == Prim::F32 {
            (types::I32, 31)
        } else {
            (types::I64, 63)
        };
        let bits = self.b.ins().bitcast(int, MemFlagsData::new(), v);
        let sign = self.b.ins().sshr_imm_s(bits, shift);
        let mask = self.b.ins().ushr_imm_s(sign, 1);
        self.b.ins().bxor(bits, mask)
    }

    fn arith(&mut self, op: Arith, p: Prim, checked: bool, a: Value, c: Value) -> Value {
        if p.float() {
            // As arrow: IEEE results, a division by zero is an infinity or NaN.
            return match op {
                Arith::Add => self.b.ins().fadd(a, c),
                Arith::Sub => self.b.ins().fsub(a, c),
                Arith::Mul => self.b.ins().fmul(a, c),
                Arith::Div => self.b.ins().fdiv(a, c),
                Arith::Rem => unreachable!("not compiled"),
            };
        }
        if matches!(op, Arith::Div | Arith::Rem) {
            // Arrow fails on a zero divisor and, for division, on the smallest integer over -1.
            let zero = self.b.ins().icmp_imm_s(IntCC::Equal, c, 0);
            self.fail_if(zero);
            let minus_one = self.b.ins().icmp_imm_s(IntCC::Equal, c, -1);
            if op == Arith::Rem {
                // x % -1 is 0; the instruction itself may trap on the smallest integer.
                let one = self.b.ins().iconst(p.ir(), 1);
                let divisor = self.b.ins().select(minus_one, one, c);
                return self.b.ins().srem(a, divisor);
            }
            let min = self.b.ins().iconst(p.ir(), min_of(p));
            let is_min = self.b.ins().icmp(IntCC::Equal, a, min);
            let overflows = self.b.ins().band(minus_one, is_min);
            self.fail_if(overflows);
            return self.b.ins().sdiv(a, c);
        }
        if p != Prim::I64 {
            // In 64 bits, then back: the narrow result overflowed if it does not widen again.
            let (wa, wc) = (
                self.b.ins().sextend(types::I64, a),
                self.b.ins().sextend(types::I64, c),
            );
            let wide = match op {
                Arith::Add => self.b.ins().iadd(wa, wc),
                Arith::Sub => self.b.ins().isub(wa, wc),
                _ => self.b.ins().imul(wa, wc),
            };
            let narrow = self.b.ins().ireduce(p.ir(), wide);
            if checked {
                let back = self.b.ins().sextend(types::I64, narrow);
                let overflowed = self.b.ins().icmp(IntCC::NotEqual, back, wide);
                self.fail_if(overflowed);
            }
            return narrow;
        }
        let result = match op {
            Arith::Add => self.b.ins().iadd(a, c),
            Arith::Sub => self.b.ins().isub(a, c),
            _ => self.b.ins().imul(a, c),
        };
        if checked {
            let overflowed = match op {
                // The sign of the result differs from both operands' (add) or from the first's
                // where the operands' differ (sub).
                Arith::Add => {
                    let x = self.b.ins().bxor(a, result);
                    let y = self.b.ins().bxor(c, result);
                    let both = self.b.ins().band(x, y);
                    self.b.ins().icmp_imm_s(IntCC::SignedLessThan, both, 0)
                }
                Arith::Sub => {
                    let x = self.b.ins().bxor(a, c);
                    let y = self.b.ins().bxor(a, result);
                    let both = self.b.ins().band(x, y);
                    self.b.ins().icmp_imm_s(IntCC::SignedLessThan, both, 0)
                }
                _ => {
                    // The high half of the 128-bit product is the low half's sign extension.
                    let high = self.b.ins().smulhi(a, c);
                    let sign = self.b.ins().sshr_imm_s(result, 63);
                    self.b.ins().icmp(IntCC::NotEqual, high, sign)
                }
            };
            self.fail_if(overflowed);
        }
        result
    }
}

fn min_of(p: Prim) -> i64 {
    match p {
        Prim::I8 => i64::from(i8::MIN),
        Prim::I16 => i64::from(i16::MIN),
        Prim::I32 => i64::from(i32::MIN),
        _ => i64::MIN,
    }
}

/// A compiled expression in place of `original`, which answers the batches it cannot.
#[derive(Debug)]
pub struct JitExpr {
    original: Arc<dyn PhysicalExpr>,
    code: Arc<Code>,
    /// The batch column of each column slot, and its machine type.
    columns: Vec<(usize, Prim)>,
    literals: Vec<u64>,
    strict: bool,
    output: DataType,
}

impl fmt::Debug for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Code({})", self.shape)
    }
}

impl JitExpr {
    /// `e` compiled as a value (a projection, an aggregate's argument).
    fn value(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
        Self::compile_expr(e, schema, false)
    }

    /// None when `e` does not compile, has too few operators to gain from it or too many to compile
    /// quickly, or returns a type the compiled code does not make.
    fn compile_expr(
        e: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        filter: bool,
    ) -> Option<Arc<dyn PhysicalExpr>> {
        let output = e.data_type(schema).ok()?;
        if !matches!(
            output,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
        ) {
            return None;
        }
        let mut builder = Builder::new(schema);
        let node = builder.node(e, filter)?;
        if !(MIN_OPERATORS..=MAX_OPERATORS).contains(&node.operators()) {
            return None;
        }
        let code = code(&node)?;
        Some(Arc::new(JitExpr {
            // A filter's falls back to its quals as Postgres stops at them (filters::quals).
            original: if filter {
                crate::filters::quals(e, schema)
            } else {
                e.clone()
            },
            code,
            columns: builder.columns,
            literals: builder.literals,
            strict: builder.strict,
            output,
        }))
    }

    /// The compiled code's answer for `batch`; None when the original must answer.
    fn run(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        let rows = batch.num_rows();
        let arrays: Vec<&ArrayRef> = self.columns.iter().map(|&(i, _)| batch.column(i)).collect();
        if !self.strict && arrays.iter().any(|a| a.null_count() > 0) {
            return None;
        }
        let data: Vec<_> = arrays.iter().map(|a| a.to_data()).collect();
        let pointers: Vec<*const u8> = data
            .iter()
            .zip(&self.columns)
            .map(|(d, &(_, p))| {
                // SAFETY: a primitive array's values start at buffer 0, `offset` values in.
                unsafe { d.buffers()[0].as_ptr().add(d.offset() * p.bytes() as usize) }
            })
            .collect();
        let nulls = arrays.iter().fold(None, |acc: Option<NullBuffer>, a| {
            NullBuffer::union(acc.as_ref(), a.logical_nulls().as_ref())
        });
        let call = |out: *mut u8| {
            // SAFETY: each pointer reads `rows` values of its slot's type, and `out` holds `rows`
            // values of the output's.
            unsafe {
                (self.code.function)(pointers.as_ptr(), self.literals.as_ptr(), rows as i64, out)
            }
        };
        let array: ArrayRef = match self.output {
            DataType::Boolean => {
                let mut out = vec![0_u8; rows];
                if call(out.as_mut_ptr()) != 0 {
                    return None;
                }
                let values = BooleanBuffer::collect_bool(rows, |i| out[i] != 0);
                Arc::new(BooleanArray::new(values, nulls))
            }
            DataType::Int8 => primitive::<Int8Type>(rows, nulls, call)?,
            DataType::Int16 => primitive::<Int16Type>(rows, nulls, call)?,
            DataType::Int32 => primitive::<Int32Type>(rows, nulls, call)?,
            DataType::Int64 => primitive::<Int64Type>(rows, nulls, call)?,
            DataType::Float32 => primitive::<Float32Type>(rows, nulls, call)?,
            DataType::Float64 => primitive::<Float64Type>(rows, nulls, call)?,
            _ => return None,
        };
        self.code.hits.fetch_add(1, Ordering::Relaxed);
        Some(array)
    }
}

fn primitive<T: ArrowPrimitiveType>(
    rows: usize,
    nulls: Option<NullBuffer>,
    call: impl Fn(*mut u8) -> i32,
) -> Option<ArrayRef> {
    let mut out: Vec<T::Native> = Vec::with_capacity(rows);
    if call(out.as_mut_ptr().cast()) != 0 {
        return None;
    }
    // SAFETY: the code wrote every one of the `rows` values.
    unsafe { out.set_len(rows) };
    Some(Arc::new(PrimitiveArray::<T>::new(
        ScalarBuffer::from(out),
        nulls,
    )))
}

impl fmt::Display for JitExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "jit({})", self.original)
    }
}

impl PartialEq for JitExpr {
    fn eq(&self, other: &Self) -> bool {
        self.original.as_ref() == other.original.as_ref()
    }
}

impl Eq for JitExpr {}

impl Hash for JitExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.original.hash(state);
    }
}

impl PhysicalExpr for JitExpr {
    fn return_field(
        &self,
        input_schema: &Schema,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        self.original.return_field(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        match self.run(batch) {
            Some(array) => Ok(ColumnarValue::Array(array)),
            None => self.original.evaluate(batch),
        }
    }

    /// None: rules that rewrite children (column indexes, pushdown) ran before this one, and the
    /// compiled code reads the columns it was compiled with.
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.original.fmt_sql(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Date32Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    };
    use datafusion::arrow::compute::prep_null_mask_filter;
    use datafusion::arrow::datatypes::Field;

    fn col(name: &str, schema: &Schema) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new_with_schema(name, schema).unwrap())
    }

    fn lit(v: ScalarValue) -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(v))
    }

    /// As the planner makes SQL arithmetic: failing on integer overflow.
    fn op(
        l: Arc<dyn PhysicalExpr>,
        o: Operator,
        r: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(l, o, r).with_fail_on_overflow(true))
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns.into_iter().map(|(_, a)| a).collect(),
        )
        .unwrap()
    }

    enum Answer {
        Compiled,
        Original,
    }

    /// The compiled expression answers `batch` exactly as `e` does (a filter: keeps the same rows),
    /// errors included, and `by` says which of them answered.
    fn same(e: &Arc<dyn PhysicalExpr>, batch: &RecordBatch, filter: bool, by: Answer) {
        let jit = JitExpr::compile_expr(e, &batch.schema(), filter).expect("compiles");
        let code = jit.downcast_ref::<JitExpr>().unwrap().code.clone();
        let before = code.hits.load(Ordering::Relaxed);
        let rows = batch.num_rows();
        let want = e.evaluate(batch).and_then(|v| v.into_array(rows));
        let got = jit.evaluate(batch).and_then(|v| v.into_array(rows));
        match (want, got) {
            (Ok(want), Ok(got)) if filter => {
                let mask = |a: &ArrayRef| {
                    let a: &BooleanArray = a.as_any().downcast_ref().unwrap();
                    match a.nulls() {
                        Some(_) => prep_null_mask_filter(a),
                        None => a.clone(),
                    }
                };
                assert_eq!(mask(&want), mask(&got), "{e}");
            }
            (Ok(want), Ok(got)) => assert_eq!(&want, &got, "{e}"),
            (Err(want), Err(got)) => assert_eq!(want.to_string(), got.to_string(), "{e}"),
            (want, got) => panic!("{e}: {want:?} vs {got:?}"),
        }
        let compiled = code.hits.load(Ordering::Relaxed) > before;
        match by {
            Answer::Compiled => assert!(compiled, "{e}: the original answered"),
            Answer::Original => assert!(!compiled, "{e}: the compiled code answered"),
        }
    }

    #[test]
    fn fused_float_arithmetic() {
        let b = batch(vec![
            (
                "p",
                Arc::new(Float64Array::from(vec![
                    Some(10.5),
                    None,
                    Some(-3.0),
                    Some(1e308),
                ])),
            ),
            (
                "d",
                Arc::new(Float64Array::from(vec![
                    Some(0.1),
                    Some(0.2),
                    Some(0.0),
                    Some(-1.0),
                ])),
            ),
            (
                "t",
                Arc::new(Float64Array::from(vec![
                    Some(0.08),
                    Some(0.0),
                    None,
                    Some(1.0),
                ])),
            ),
        ]);
        let s = b.schema();
        let one = || lit(ScalarValue::Float64(Some(1.0)));
        let e = op(
            op(
                col("p", &s),
                Operator::Multiply,
                op(one(), Operator::Minus, col("d", &s)),
            ),
            Operator::Multiply,
            op(one(), Operator::Plus, col("t", &s)),
        );
        same(&e, &b, false, Answer::Compiled);
        // Division by zero is IEEE for floats: inf and NaN, no error.
        let e = op(
            op(col("p", &s), Operator::Divide, col("d", &s)),
            Operator::Plus,
            col("t", &s),
        );
        same(&e, &b, false, Answer::Compiled);
    }

    #[test]
    fn integer_overflow_fails_as_datafusion_fails() {
        let b = batch(vec![
            ("a", Arc::new(Int32Array::from(vec![1, i32::MAX, -5]))),
            ("b", Arc::new(Int64Array::from(vec![2, i64::MAX, i64::MIN]))),
        ]);
        let s = b.schema();
        let two = |v: ScalarValue| lit(v);
        let e = op(
            op(
                col("a", &s),
                Operator::Plus,
                two(ScalarValue::Int32(Some(1))),
            ),
            Operator::Multiply,
            two(ScalarValue::Int32(Some(2))),
        );
        same(&e, &b, false, Answer::Original);
        let e = op(
            op(
                col("b", &s),
                Operator::Multiply,
                two(ScalarValue::Int64(Some(2))),
            ),
            Operator::Minus,
            two(ScalarValue::Int64(Some(1))),
        );
        same(&e, &b, false, Answer::Original);
        let e = op(
            op(
                col("b", &s),
                Operator::Minus,
                two(ScalarValue::Int64(Some(1))),
            ),
            Operator::Plus,
            two(ScalarValue::Int64(Some(0))),
        );
        same(&e, &b, false, Answer::Original);
        // In range: the compiled code answers.
        let small = b.slice(0, 1);
        let e = op(
            op(
                col("a", &s),
                Operator::Plus,
                two(ScalarValue::Int32(Some(1))),
            ),
            Operator::Multiply,
            two(ScalarValue::Int32(Some(2))),
        );
        same(&e, &small, false, Answer::Compiled);
        // DataFusion's own arithmetic wraps; so does the code compiled from it.
        let wrapping: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                col("b", &s),
                Operator::Plus,
                two(ScalarValue::Int64(Some(1))),
            )),
            Operator::Multiply,
            two(ScalarValue::Int64(Some(3))),
        ));
        same(&wrapping, &b, false, Answer::Compiled);
    }

    #[test]
    fn division_and_remainder() {
        let b = batch(vec![
            ("a", Arc::new(Int64Array::from(vec![7, -7, i64::MIN, 9]))),
            ("b", Arc::new(Int64Array::from(vec![2, 2, -1, -1]))),
            ("z", Arc::new(Int64Array::from(vec![2, 0, 1, 3]))),
        ]);
        let s = b.schema();
        let one = || lit(ScalarValue::Int64(Some(1)));
        // i64::MIN / -1 overflows; MIN % -1 is 0.
        same(
            &op(
                op(col("a", &s), Operator::Divide, col("b", &s)),
                Operator::Plus,
                one(),
            ),
            &b,
            false,
            Answer::Original,
        );
        same(
            &op(
                op(col("a", &s), Operator::Modulo, col("b", &s)),
                Operator::Plus,
                one(),
            ),
            &b,
            false,
            Answer::Compiled,
        );
        same(
            &op(
                op(col("a", &s), Operator::Divide, col("z", &s)),
                Operator::Plus,
                one(),
            ),
            &b,
            false,
            Answer::Original,
        );
        same(
            &op(
                op(col("a", &s), Operator::Modulo, col("z", &s)),
                Operator::Plus,
                one(),
            ),
            &b,
            false,
            Answer::Original,
        );
        let fine = b.slice(0, 2);
        same(
            &op(
                op(col("a", &s), Operator::Divide, col("b", &s)),
                Operator::Plus,
                one(),
            ),
            &fine,
            false,
            Answer::Compiled,
        );
    }

    #[test]
    fn float_comparisons_order_as_arrow() {
        let values = [
            0.0,
            -0.0,
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            -1.5,
            1.5,
            f64::NEG_INFINITY,
        ];
        let n = values.len();
        let l: Vec<f64> = values
            .iter()
            .flat_map(|&v| std::iter::repeat_n(v, n))
            .collect();
        let r: Vec<f64> = (0..n).flat_map(|_| values.iter().copied()).collect();
        let b = batch(vec![
            ("l", Arc::new(Float64Array::from(l.clone()))),
            ("r", Arc::new(Float64Array::from(r.clone()))),
            (
                "l4",
                Arc::new(Float32Array::from(
                    l.iter().map(|&v| v as f32).collect::<Vec<_>>(),
                )),
            ),
            (
                "r4",
                Arc::new(Float32Array::from(
                    r.iter().map(|&v| v as f32).collect::<Vec<_>>(),
                )),
            ),
        ]);
        let s = b.schema();
        for o in [
            Operator::Eq,
            Operator::NotEq,
            Operator::Lt,
            Operator::LtEq,
            Operator::Gt,
            Operator::GtEq,
        ] {
            // Two comparisons, as one alone is left to arrow; `l = l` holds for every value under
            // totalOrder (NaN too), so the answer is `l o r`'s.
            for (l, r) in [("l", "r"), ("l4", "r4")] {
                let e = op(
                    op(col(l, &s), o, col(r, &s)),
                    Operator::And,
                    op(col(l, &s), Operator::Eq, col(l, &s)),
                );
                same(&e, &b, false, Answer::Compiled);
            }
        }
    }

    #[test]
    fn float_keys_compare_as_postgres() {
        // -0 equals 0 and every NaN equals every other, above everything: as the UDF evaluates.
        let values = [0.0, -0.0, f64::NAN, -f64::NAN, f64::INFINITY, -1.5, 1.5];
        let n = values.len();
        let l: Vec<f64> = values
            .iter()
            .flat_map(|&v| std::iter::repeat_n(v, n))
            .collect();
        let r: Vec<f64> = (0..n).flat_map(|_| values.iter().copied()).collect();
        let b = batch(vec![
            ("l", Arc::new(Float64Array::from(l.clone()))),
            ("r", Arc::new(Float64Array::from(r.clone()))),
            (
                "l4",
                Arc::new(Float32Array::from(
                    l.iter().map(|&v| v as f32).collect::<Vec<_>>(),
                )),
            ),
            (
                "r4",
                Arc::new(Float32Array::from(
                    r.iter().map(|&v| v as f32).collect::<Vec<_>>(),
                )),
            ),
        ]);
        let s = b.schema();
        let key = |e: Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
            Arc::new(
                ScalarFunctionExpr::try_new(
                    crate::types::float_key(),
                    vec![e],
                    &s,
                    Arc::new(ConfigOptions::default()),
                )
                .unwrap(),
            )
        };
        for o in [Operator::Eq, Operator::Lt, Operator::GtEq] {
            for (l, r) in [("l", "r"), ("l4", "r4")] {
                let e = op(
                    op(key(col(l, &s)), o, key(col(r, &s))),
                    Operator::And,
                    op(col(l, &s), Operator::Eq, col(l, &s)),
                );
                same(&e, &b, false, Answer::Compiled);
            }
        }
    }

    #[test]
    fn nulls() {
        let b = batch(vec![
            (
                "a",
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3), None])),
            ),
            (
                "b",
                Arc::new(Int32Array::from(vec![Some(5), Some(5), None, None])),
            ),
        ]);
        let s = b.schema();
        let gt = |c: &str, v: i32| op(col(c, &s), Operator::Gt, lit(ScalarValue::Int32(Some(v))));
        // Strict: NULL in, NULL out.
        same(
            &op(
                op(col("a", &s), Operator::Plus, col("b", &s)),
                Operator::Gt,
                lit(ScalarValue::Int32(Some(4))),
            ),
            &b,
            false,
            Answer::Compiled,
        );
        // `NULL OR true` is true: NULLs make the original answer.
        same(
            &op(gt("a", 0), Operator::Or, gt("b", 0)),
            &b,
            false,
            Answer::Original,
        );
        same(
            &op(gt("a", 0), Operator::Or, gt("b", 0)),
            &b.slice(0, 1),
            false,
            Answer::Compiled,
        );
        // A filter's leading ANDs: NULL and false both drop the row.
        same(
            &op(gt("a", 0), Operator::And, gt("b", 0)),
            &b,
            true,
            Answer::Compiled,
        );
        // As a value, `NULL AND false` is false, not NULL.
        same(
            &op(gt("a", 0), Operator::And, gt("b", 9)),
            &b,
            false,
            Answer::Original,
        );
        // NOT under a filter's AND is not strict either.
        let not: Arc<dyn PhysicalExpr> = Arc::new(NotExpr::new(gt("a", 2)));
        same(
            &op(not, Operator::And, gt("b", 0)),
            &b,
            true,
            Answer::Original,
        );
    }

    #[test]
    fn narrow_types_casts_and_offsets() {
        let b = batch(vec![
            ("i1", Arc::new(Int8Array::from(vec![100, -100, 5, 0]))),
            ("i2", Arc::new(Int16Array::from(vec![30000, -2, 7, 1]))),
            (
                "d",
                Arc::new(Date32Array::from(vec![19000, 19500, 20000, 20500])),
            ),
        ]);
        let s = b.schema();
        // int2 + int2 past 32767 overflows.
        same(
            &op(
                op(col("i2", &s), Operator::Plus, col("i2", &s)),
                Operator::Minus,
                lit(ScalarValue::Int16(Some(1))),
            ),
            &b,
            false,
            Answer::Original,
        );
        let cast: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(col("i1", &s), DataType::Int64, None));
        let to_float: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(col("i2", &s), DataType::Float64, None));
        same(
            &op(
                op(
                    cast,
                    Operator::Multiply,
                    lit(ScalarValue::Int64(Some(1000))),
                ),
                Operator::Lt,
                lit(ScalarValue::Int64(Some(0))),
            ),
            &b,
            false,
            Answer::Compiled,
        );
        same(
            &op(
                op(
                    to_float,
                    Operator::Divide,
                    lit(ScalarValue::Float64(Some(3.0))),
                ),
                Operator::Gt,
                lit(ScalarValue::Float64(Some(2.0))),
            ),
            &b,
            false,
            Answer::Compiled,
        );
        let date = |v| lit(ScalarValue::Date32(Some(v)));
        let range = op(
            op(col("d", &s), Operator::GtEq, date(19500)),
            Operator::And,
            op(col("d", &s), Operator::Lt, date(20500)),
        );
        // A slice: the arrays start `offset` values into their buffers.
        same(&range, &b.slice(1, 3), true, Answer::Compiled);
    }

    #[test]
    fn literals_are_not_part_of_the_code() {
        let b = batch(vec![("x", Arc::new(Int64Array::from(vec![1, 2, 3])))]);
        let s = b.schema();
        let shape = |v| {
            op(
                op(
                    col("x", &s),
                    Operator::Plus,
                    lit(ScalarValue::Int64(Some(v))),
                ),
                Operator::Gt,
                lit(ScalarValue::Int64(Some(2))),
            )
        };
        let one = JitExpr::compile_expr(&shape(1), &s, false).unwrap();
        let other = JitExpr::compile_expr(&shape(100), &s, false).unwrap();
        let code = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<JitExpr>().unwrap().code.clone();
        assert!(Arc::ptr_eq(&code(&one), &code(&other)));
        same(&shape(100), &b, false, Answer::Compiled);
    }
}
