//! Postgres's function resolution (parse_func.c's func_get_detail and func_select_candidate,
//! parse_coerce.c's can_coerce_type with its polymorphic rules), over the pg_proc, pg_cast and
//! pg_type rows strata serves: datafusion-pg-catalog's, which are Postgres 17's. DataFusion would
//! coerce any argument its function's signature takes (`length(1)`, `abs(s)`), and refuse an
//! unknown literal where Postgres reads it as the parameter's type (`substr(s, '1')`).

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion_pg_catalog::pg_catalog::PgCatalogStaticTables;

const UNKNOWN: u32 = 705;
const ANY: u32 = 2276;
const ANYELEMENT: u32 = 2283;
const ANYARRAY: u32 = 2277;
const ANYNONARRAY: u32 = 2776;
const ANYCOMPATIBLE: u32 = 5077;
const ANYCOMPATIBLEARRAY: u32 = 5078;
const ANYCOMPATIBLENONARRAY: u32 = 5079;
const ANYENUM: u32 = 3500;
const ANYRANGE: u32 = 3831;
const ANYMULTIRANGE: u32 = 4537;
const TEXT: u32 = 25;

/// Whether a resolved parameter is still anyrange or anymultirange: of unknowns only, which
/// enforce_generic_type_consistency refuses.
pub fn unresolved_polymorphic(param: u32) -> bool {
    matches!(param, ANYRANGE | ANYMULTIRANGE)
}
const RECORD: u32 = 2249;

/// Types strata keeps as text that Postgres has as their own: a catalog's pg_node_tree
/// (`pg_get_expr(adbin, adrelid)`), `"char"` and aclitem columns are text here, so text stands
/// for them where Postgres would find no cast.
const KEPT_AS_TEXT: [(u32, u32); 4] = [(TEXT, 194), (TEXT, 18), (TEXT, 1033), (1009, 1034)];

/// How a call resolves.
#[derive(Debug, PartialEq, Eq)]
pub enum Resolution {
    /// The chosen function's parameter types, one for each argument, and its result's, the
    /// polymorphic ones resolved where the arguments tell them (an unknown literal is read as its
    /// parameter's).
    Found { params: Vec<u32>, returns: u32 },
    /// No function of the name takes the arguments: 42883.
    NoFunction,
    /// More than one does, none better: 42725.
    NotUnique,
    /// Postgres has no function of the name: left to DataFusion.
    NoName,
}

struct Proc {
    args: Vec<u32>,
    returns: u32,
    /// The element type of a VARIADIC parameter, the last one; 0 for none.
    variadic: u32,
    /// How many of the last parameters have defaults.
    defaults: usize,
}

#[derive(Clone, Copy)]
struct TypeRow {
    category: u8,
    preferred: bool,
    elem: u32,
    array: u32,
    /// A composite's relation (typrelid), 0 for others.
    relation: u32,
}

struct Catalog {
    procs: HashMap<String, Vec<Proc>>,
    implicit: HashSet<(u32, u32)>,
    /// Every cast's method, by its source and target: `f` a function, `b` binary coercible, `i`
    /// the types' output and input.
    methods: HashMap<(u32, u32), u8>,
    types: HashMap<u32, TypeRow>,
    /// pg_catalog's types, by name.
    typnames: HashMap<String, u32>,
}

static CATALOG: LazyLock<Option<Catalog>> = LazyLock::new(|| match load() {
    Ok(catalog) => Some(catalog),
    Err(e) => {
        tracing::error!("function resolution has no catalog, so DataFusion's applies: {e:#}");
        None
    }
});

fn load() -> Result<Catalog> {
    let tables = PgCatalogStaticTables::try_new()?;
    let mut procs: HashMap<String, Vec<Proc>> = HashMap::new();
    for batch in tables.pg_proc.data() {
        let names = text(batch, "proname")?;
        let args = text(batch, "proargtypes")?;
        let (variadic, defaults, namespace, returns) = (
            ints(batch, "provariadic")?,
            ints(batch, "pronargdefaults")?,
            ints(batch, "pronamespace")?,
            ints(batch, "prorettype")?,
        );
        for row in 0..batch.num_rows() {
            // pg_catalog's, which every search path reads first.
            if namespace[row] != Some(11) {
                continue;
            }
            let (Some(name), Some(args)) = (&names[row], &args[row]) else {
                continue;
            };
            let args = (args.split_whitespace())
                .map(str::parse)
                .collect::<Result<Vec<u32>, _>>()
                .with_context(|| format!("{name}'s proargtypes {args}"))?;
            procs.entry(name.clone()).or_default().push(Proc {
                args,
                returns: returns[row].unwrap_or(0) as u32,
                variadic: variadic[row].unwrap_or(0) as u32,
                defaults: defaults[row].unwrap_or(0) as usize,
            });
        }
    }
    let mut implicit: HashSet<(u32, u32)> = KEPT_AS_TEXT.into_iter().collect();
    let mut methods = HashMap::new();
    for batch in tables.pg_cast.data() {
        let (source, target) = (ints(batch, "castsource")?, ints(batch, "casttarget")?);
        let (context, method) = (text(batch, "castcontext")?, text(batch, "castmethod")?);
        for row in 0..batch.num_rows() {
            let (Some(s), Some(t)) = (source[row], target[row]) else {
                continue;
            };
            if context[row].as_deref() == Some("i") {
                implicit.insert((s as u32, t as u32));
            }
            if let Some(method) = method[row].as_deref().and_then(|m| m.bytes().next()) {
                methods.insert((s as u32, t as u32), method);
            }
        }
    }
    let mut types = HashMap::new();
    let mut typnames = HashMap::new();
    for batch in tables.pg_type.data() {
        let (oid, elem, array, relation) = (
            ints(batch, "oid")?,
            ints(batch, "typelem")?,
            ints(batch, "typarray")?,
            ints(batch, "typrelid")?,
        );
        let (names, namespace) = (text(batch, "typname")?, ints(batch, "typnamespace")?);
        typnames.extend((names.into_iter().zip(namespace).zip(&oid)).filter_map(
            |((name, namespace), oid)| {
                Some((name.filter(|_| namespace == Some(11))?, (*oid)? as u32))
            },
        ));
        let category = text(batch, "typcategory")?;
        let preferred = cast(
            batch
                .column_by_name("typispreferred")
                .context("typispreferred")?,
            &DataType::Boolean,
        )?;
        let preferred = preferred.as_boolean();
        for row in 0..batch.num_rows() {
            let Some(oid) = oid[row] else { continue };
            types.insert(
                oid as u32,
                TypeRow {
                    category: category[row].as_deref().map_or(0, |c| c.as_bytes()[0]),
                    preferred: preferred.is_valid(row) && preferred.value(row),
                    elem: elem[row].unwrap_or(0) as u32,
                    array: array[row].unwrap_or(0) as u32,
                    relation: relation[row].unwrap_or(0) as u32,
                },
            );
        }
    }
    Ok(Catalog {
        procs,
        implicit,
        methods,
        types,
        typnames,
    })
}

fn text(batch: &RecordBatch, name: &str) -> Result<Vec<Option<String>>> {
    let column = cast(
        batch.column_by_name(name).context(name.to_owned())?,
        &DataType::Utf8,
    )?;
    Ok(column
        .as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect())
}

fn ints(batch: &RecordBatch, name: &str) -> Result<Vec<Option<i64>>> {
    let column = cast(
        batch.column_by_name(name).context(name.to_owned())?,
        &DataType::Int64,
    )?;
    Ok(column.as_primitive::<Int64Type>().iter().collect())
}

/// Whether Postgres knows the type `oid`, pg_catalog's or a user's (udt.rs): one strata has of
/// its own (vector) leaves the call to DataFusion.
pub fn known(oid: u32) -> bool {
    CATALOG.as_ref().is_some_and(|c| c.row(oid).is_some())
}

/// A user's type's pg_type row as Postgres's makes it (DefineEnum): an enum of category E, its
/// array of category A.
fn user_row(oid: u32) -> Option<TypeRow> {
    let types = &crate::roles::current().types;
    if let Some(t) = types.by_oid(i64::from(oid)) {
        return Some(TypeRow {
            category: b'E',
            preferred: false,
            elem: 0,
            array: t.array_oid as u32,
            relation: 0,
        });
    }
    let t = types.by_array_oid(i64::from(oid))?;
    Some(TypeRow {
        category: b'A',
        preferred: false,
        elem: t.oid as u32,
        array: 0,
        relation: 0,
    })
}

/// Whether Postgres has a type `name` (pg_catalog's); true without a catalog, which leaves the
/// type to DataFusion's refusal.
pub fn type_named(name: &str) -> bool {
    CATALOG
        .as_ref()
        .is_none_or(|c| c.typnames.contains_key(name))
}

/// The oid of pg_catalog's type `name`.
pub fn type_oid(name: &str) -> Option<u32> {
    CATALOG.as_ref()?.typnames.get(name).copied()
}

/// The type a call of `name` (pg_catalog's, unqualified) of one argument of type `input`, None
/// for an unknown literal, is a cast to, as func_get_detail makes it one (FUNCDETAIL_COERCION):
/// the name is a type's, no function of the name takes exactly that argument, and the argument is
/// an unknown literal, or coerces to the type as it is (RELABELTYPE) or through the types' output
/// and input (COERCEVIAIO), but a record's to a string. A cast by a function is that function,
/// which the call finds by its name.
pub fn coercion(name: &str, input: Option<u32>) -> Option<u32> {
    let catalog = CATALOG.as_ref()?;
    let to = *catalog.typnames.get(name)?;
    let row = catalog.types.get(&to)?;
    // FuncNameAsType: not a relation's row type.
    if row.relation != 0 {
        return None;
    }
    let exact = (catalog.procs.get(name).into_iter().flatten())
        .any(|p| p.variadic == 0 && p.args.len() == 1 && input == Some(p.args[0]));
    if exact {
        return None;
    }
    let Some(from) = input else {
        return Some(to);
    };
    let category = |t: u32| catalog.types.get(&t).map_or(0, |r| r.category);
    let coerces = match catalog.methods.get(&(from, to)) {
        _ if from == to => true,
        Some(b'b') => true,
        Some(b'i') => true,
        Some(_) => false,
        // find_coercion_pathway: arrays' elements by theirs (ARRAYCOERCE), else the explicit
        // cast to or from a string through output and input.
        None if catalog.is_array(from) && catalog.is_array(to) => false,
        None => category(to) == b'S' || category(from) == b'S',
    };
    let record = from == RECORD || catalog.types.get(&from).is_some_and(|r| r.relation != 0);
    (coerces && !(record && category(to) == b'S')).then_some(to)
}

/// Whether Postgres has a function `name` (pg_catalog's, unqualified).
pub fn named(name: &str) -> bool {
    CATALOG.as_ref().is_some_and(|c| c.procs.contains_key(name))
}

/// Whether Postgres's function `name` (pg_catalog's, unqualified) has a VARIADIC parameter, which
/// a call can give an array for (`concat(VARIADIC ARRAY['a', 'b'])`).
pub fn variadic(name: &str) -> bool {
    (CATALOG.as_ref().and_then(|c| c.procs.get(name)))
        .is_some_and(|procs| procs.iter().any(|p| p.variadic != 0))
}

/// The call of `name` (pg_catalog's, unqualified) with arguments of the types `inputs`, None for
/// an unknown literal, as Postgres resolves it.
pub fn resolve(name: &str, inputs: &[Option<u32>]) -> Resolution {
    let Some(catalog) = CATALOG.as_ref() else {
        return Resolution::NoName;
    };
    let Some(procs) = catalog.procs.get(name) else {
        return Resolution::NoName;
    };
    catalog.resolve(procs, inputs)
}

fn found(mut candidate: Vec<u32>) -> Resolution {
    let returns = candidate.pop().unwrap_or(0);
    Resolution::Found {
        params: candidate,
        returns,
    }
}

impl Catalog {
    fn row(&self, t: u32) -> Option<TypeRow> {
        self.types.get(&t).copied().or_else(|| user_row(t))
    }

    fn is_enum(&self, t: u32) -> bool {
        self.row(t).is_some_and(|r| r.category == b'E')
    }

    /// A candidate is its parameter types, one for each argument, and its result's after them.
    fn resolve(&self, procs: &[Proc], inputs: &[Option<u32>]) -> Resolution {
        let n = inputs.len();
        let candidates: Vec<Vec<u32>> = (procs.iter())
            .filter_map(|p| {
                let mut args = if p.variadic != 0 {
                    // Expanded: at least one argument for the VARIADIC parameter.
                    let fixed = p.args.len() - 1;
                    let element = if p.variadic == ANY { ANY } else { p.variadic };
                    (n > fixed).then(|| {
                        let mut args = p.args[..fixed].to_vec();
                        args.resize(n, element);
                        args
                    })
                } else {
                    (n <= p.args.len() && n + p.defaults >= p.args.len())
                        .then(|| p.args[..n].to_vec())
                }?;
                args.push(p.returns);
                Some(args)
            })
            .collect();
        if let Some(exact) = candidates
            .iter()
            .find(|c| c.iter().zip(inputs).all(|(p, i)| *i == Some(*p)))
        {
            return found(exact.clone());
        }
        let matching: Vec<(Vec<u32>, Vec<u32>)> = (candidates.into_iter())
            .filter_map(|c| Some((self.coerced(inputs, &c)?, c)))
            .collect();
        match matching.len() {
            0 => Resolution::NoFunction,
            1 => found(matching.into_iter().next().unwrap().0),
            _ => self.select(inputs, matching),
        }
    }

    /// The candidate `params` with its polymorphic types resolved by `inputs`, the result's
    /// too; None where it does not take them (can_coerce_type and
    /// check_generic_type_consistency).
    fn coerced(&self, inputs: &[Option<u32>], params: &[u32]) -> Option<Vec<u32>> {
        let mut element: Option<u32> = None;
        let mut range: Option<u32> = None;
        let mut multirange: Option<u32> = None;
        let mut compatible: Vec<u32> = Vec::new();
        let same = |element: &mut Option<u32>, t: u32| *element.get_or_insert(t) == t;
        let elem = |t: u32| self.row(t).map_or(0, |r| r.elem);
        for (input, &param) in inputs.iter().zip(params) {
            match (param, *input) {
                (ANYENUM, Some(t)) => {
                    if !self.is_enum(t) || !same(&mut element, t) {
                        return None;
                    }
                }
                (ANYENUM, None) => {}
                (ANYELEMENT | ANYNONARRAY, Some(t)) => {
                    if param == ANYNONARRAY && self.is_array(t) || !same(&mut element, t) {
                        return None;
                    }
                }
                (ANYARRAY, Some(t)) => {
                    if !self.is_array(t) || !same(&mut element, elem(t)) {
                        return None;
                    }
                }
                (ANYCOMPATIBLE | ANYCOMPATIBLENONARRAY, Some(t)) => {
                    if param == ANYCOMPATIBLENONARRAY && self.is_array(t) {
                        return None;
                    }
                    compatible.push(t);
                }
                (ANYCOMPATIBLEARRAY, Some(t)) => {
                    if !self.is_array(t) {
                        return None;
                    }
                    compatible.push(elem(t));
                }
                (ANYELEMENT | ANYNONARRAY | ANYARRAY, None)
                | (ANYCOMPATIBLE | ANYCOMPATIBLENONARRAY | ANYCOMPATIBLEARRAY, None) => {}
                // anyrange's subtype is anyelement's, and its multirange anymultirange's
                // (check_generic_type_consistency).
                (ANYRANGE | ANYMULTIRANGE, Some(t)) => {
                    let Some(sub) = crate::range::Sub::of_oid(t)
                        .filter(|s| s.multi == (param == ANYMULTIRANGE))
                    else {
                        return None;
                    };
                    let r = crate::range::Sub::range(sub.base).wire().oid();
                    let m = crate::range::Sub::multirange(sub.base).wire().oid();
                    if !same(&mut range, r)
                        || !same(&mut multirange, m)
                        || !same(&mut element, sub.subtype_oid())
                    {
                        return None;
                    }
                }
                (ANYRANGE | ANYMULTIRANGE, None) => {}
                (p, _) if self.row(p).is_some_and(|t| t.category == b'P') && p != ANY => {
                    // Records and the like, which strata has none of.
                    return None;
                }
                (p, Some(t)) if !self.coercible(t, p) => return None,
                _ => {}
            }
        }
        // check_generic_type_consistency: anyenum's element must be an enum, which unknowns
        // alone do not tell (`enum_first('a')` has no function).
        if params.contains(&ANYENUM) && !element.is_some_and(|e| self.is_enum(e)) {
            return None;
        }
        let common = match compatible.as_slice() {
            [] => None,
            types => Some(self.common(types)?),
        };
        let array_of = |e: Option<u32>| e.and_then(|e| self.row(e)).map(|t| t.array);
        Some(
            (params.iter())
                .map(|&p| match p {
                    // All unknown: Postgres reads them as text (enforce_generic_type_consistency).
                    ANYELEMENT | ANYNONARRAY => element.unwrap_or(TEXT),
                    ANYENUM => element.unwrap_or(p),
                    ANYRANGE => range.unwrap_or(p),
                    ANYMULTIRANGE => multirange.unwrap_or(p),
                    ANYARRAY => array_of(element).unwrap_or(p),
                    ANYCOMPATIBLE | ANYCOMPATIBLENONARRAY => common.unwrap_or(TEXT),
                    ANYCOMPATIBLEARRAY => array_of(common).unwrap_or(p),
                    p => p,
                })
                .collect(),
        )
    }

    fn is_array(&self, t: u32) -> bool {
        self.row(t)
            .is_some_and(|t| t.category == b'A' && t.elem != 0)
    }

    /// Whether an argument of type `from` coerces implicitly to a parameter of type `to`,
    /// arrays by their elements (find_coercion_pathway).
    fn coercible(&self, from: u32, to: u32) -> bool {
        if from == to || to == ANY || from == UNKNOWN || self.implicit.contains(&(from, to)) {
            return true;
        }
        let elem = |t: u32| self.row(t).map_or(0, |r| r.elem);
        self.is_array(from) && self.is_array(to) && self.coercible(elem(from), elem(to))
    }

    /// select_common_type of `types`: the first's category's, moving to a type the others cast
    /// to and not back unless the current one is preferred; None across categories or where one
    /// does not cast to it.
    fn common(&self, types: &[u32]) -> Option<u32> {
        let category = |t: u32| self.row(t).map_or(0, |r| r.category);
        let preferred = |t: u32| self.row(t).is_some_and(|r| r.preferred);
        let mut chosen = types[0];
        for &t in &types[1..] {
            if t == chosen {
                continue;
            }
            if category(t) != category(chosen) {
                return None;
            }
            if !preferred(chosen) && self.coercible(chosen, t) && !self.coercible(t, chosen) {
                chosen = t;
            }
        }
        types
            .iter()
            .all(|&t| self.coercible(t, chosen))
            .then_some(chosen)
    }

    /// func_select_candidate: the candidate of the most exact matches, then of the most exact
    /// or preferred types where the arguments need coercing, then the one whose parameters at
    /// the unknown literals are of the category those agree on (string where any is), then, all
    /// the known arguments being of one type, the one that takes it at the unknowns too.
    fn select(
        &self,
        inputs: &[Option<u32>],
        mut candidates: Vec<(Vec<u32>, Vec<u32>)>,
    ) -> Resolution {
        let row = |t: u32| self.row(t);
        let category = |t: u32| row(t).map_or(0, |r| r.category);
        let preferred = |t: u32| row(t).is_some_and(|r| r.preferred);
        let keep_most = |candidates: &mut Vec<(Vec<u32>, Vec<u32>)>,
                         score: &dyn Fn(&[u32]) -> usize| {
            let best = candidates.iter().map(|(_, c)| score(c)).max().unwrap_or(0);
            candidates.retain(|(_, c)| score(c) == best);
        };
        keep_most(&mut candidates, &|c| {
            c.iter()
                .zip(inputs)
                .filter(|(p, i)| **i == Some(**p))
                .count()
        });
        if candidates.len() == 1 {
            return found(candidates.remove(0).0);
        }
        keep_most(&mut candidates, &|c| {
            (c.iter().zip(inputs))
                .filter(|&(&p, i)| {
                    i.is_some_and(|t| t == p || (category(p) == category(t) && preferred(p)))
                })
                .count()
        });
        if candidates.len() == 1 {
            return found(candidates.remove(0).0);
        }
        let unknowns: Vec<usize> = (0..inputs.len()).filter(|&i| inputs[i].is_none()).collect();
        if unknowns.is_empty() {
            return Resolution::NotUnique;
        }
        let mut slots = Vec::new();
        for &i in &unknowns {
            let (mut slot, mut slot_preferred, mut conflict) = (None, false, false);
            for (_, c) in &candidates {
                let (cat, pref) = (category(c[i]), preferred(c[i]));
                match slot {
                    None => (slot, slot_preferred) = (Some(cat), pref),
                    Some(s) if s == cat => slot_preferred |= pref,
                    // An unknown literal is a string first.
                    Some(_) if cat == b'S' => (slot, slot_preferred) = (Some(cat), pref),
                    Some(_) => conflict = true,
                }
            }
            if conflict && slot != Some(b'S') {
                slots.clear();
                break;
            }
            slots.push((i, slot, slot_preferred));
        }
        if !slots.is_empty() {
            let kept: Vec<_> = (candidates.iter())
                .filter(|(_, c)| {
                    (slots.iter()).all(|&(i, slot, pref)| {
                        Some(category(c[i])) == slot && (!pref || preferred(c[i]))
                    })
                })
                .cloned()
                .collect();
            if !kept.is_empty() {
                candidates = kept;
            }
            if candidates.len() == 1 {
                return found(candidates.remove(0).0);
            }
        }
        let known: Vec<u32> = inputs.iter().flatten().copied().collect();
        if let Some(&t) = known.first()
            && unknowns.len() < inputs.len()
            && known.iter().all(|&k| k == t)
        {
            let as_known: Vec<Option<u32>> = inputs.iter().map(|i| Some(i.unwrap_or(t))).collect();
            let taking: Vec<_> = (candidates.iter())
                .filter(|(_, c)| self.coerced(&as_known, c).is_some())
                .collect();
            if let [(chosen, _)] = taking.as_slice() {
                return found(chosen.clone());
            }
        }
        Resolution::NotUnique
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INT4: u32 = 23;
    const INT8: u32 = 20;
    const FLOAT8: u32 = 701;
    const NUMERIC: u32 = 1700;
    const INT4_ARRAY: u32 = 1007;

    fn found(params: &[u32], returns: u32) -> Resolution {
        Resolution::Found {
            params: params.to_vec(),
            returns,
        }
    }

    #[test]
    fn coerces_as_postgres() {
        const BOOL: u32 = 16;
        // An unknown, and any type to a string through its output (COERCEVIAIO).
        assert_eq!(coercion("text", None), Some(TEXT));
        assert_eq!(coercion("text", Some(INT4)), Some(TEXT));
        assert_eq!(coercion("text", Some(INT4_ARRAY)), Some(TEXT));
        assert_eq!(coercion("int4", Some(TEXT)), Some(INT4));
        // text(boolean) is a function, which Postgres calls; int4(numeric) is a cast by a
        // function, no coercion.
        assert_eq!(coercion("text", Some(BOOL)), None);
        assert_eq!(coercion("int4", Some(NUMERIC)), None);
        // No cast of int4 to inet, neither a string.
        assert_eq!(coercion("inet", Some(INT4)), None);
        // A relation's row type and a name of no type.
        assert_eq!(coercion("pg_class", None), None);
        assert_eq!(coercion("nosuch", None), None);
        assert_eq!(coercion("uuid", None), Some(2950));
    }

    #[test]
    fn resolves_as_postgres() {
        // An unknown literal of a number function is a double precision: float8 is the numbers'
        // preferred type.
        assert_eq!(resolve("abs", &[None]), found(&[FLOAT8], FLOAT8));
        assert_eq!(resolve("abs", &[Some(INT4)]), found(&[INT4], INT4));
        // No cast of text to a number, nor of an integer to text.
        assert_eq!(resolve("abs", &[Some(TEXT)]), Resolution::NoFunction);
        assert_eq!(resolve("length", &[Some(INT4)]), Resolution::NoFunction);
        assert_eq!(
            resolve("count", &[Some(INT4), Some(INT4)]),
            Resolution::NoFunction
        );
        // The unknown is read as the parameter's type.
        assert_eq!(
            resolve("substr", &[Some(TEXT), None]),
            found(&[TEXT, INT4], TEXT)
        );
        assert_eq!(
            resolve("round", &[Some(NUMERIC), None]),
            found(&[NUMERIC, INT4], NUMERIC)
        );
        // An unknown is a string first: substring's pattern, not its start.
        assert_eq!(
            resolve("substring", &[Some(TEXT), None]),
            found(&[TEXT, TEXT], TEXT)
        );
        // bigint does not cast to integer implicitly.
        assert_eq!(
            resolve("round", &[Some(NUMERIC), Some(INT8)]),
            Resolution::NoFunction
        );
        // mod(int8, int8) takes an int4 and an int8.
        assert_eq!(
            resolve("mod", &[Some(INT4), Some(INT8)]),
            found(&[INT8, INT8], INT8)
        );
        // A float4 is cast to the float8 ceil takes.
        assert_eq!(resolve("ceil", &[Some(700)]), found(&[FLOAT8], FLOAT8));
        // Polymorphic: the element of the array, results included, or no common type.
        assert_eq!(
            resolve("array_append", &[Some(INT4_ARRAY), None]),
            found(&[INT4_ARRAY, INT4], INT4_ARRAY)
        );
        assert_eq!(
            resolve("cardinality", &[Some(INT4_ARRAY)]),
            found(&[INT4_ARRAY], INT4)
        );
        assert_eq!(
            resolve("array_cat", &[Some(INT4_ARRAY), Some(1009)]),
            Resolution::NoFunction
        );
        // Two candidates of the same category at the unknown, none preferred.
        assert_eq!(
            resolve("date_trunc", &[None, Some(TEXT)]),
            Resolution::NoFunction
        );
        // VARIADIC "any" and defaults.
        assert_eq!(
            resolve("concat", &[Some(INT4), None]),
            found(&[ANY, ANY], TEXT)
        );
        assert_eq!(resolve("make_interval", &[]), found(&[], 1186));
        assert_eq!(resolve("nosuch", &[Some(INT4)]), Resolution::NoName);
        // anyenum takes an enum only, which unknowns alone do not give it.
        assert_eq!(resolve("enum_first", &[None]), Resolution::NoFunction);
        assert_eq!(resolve("enum_first", &[Some(TEXT)]), Resolution::NoFunction);
        assert_eq!(resolve("enum_range", &[None, None]), Resolution::NoFunction);
    }
}
