//! Segment graphs (design.md D49): HNSW graphs that let a columnstore table's segments answer
//! `ORDER BY v <-> '[…]' LIMIT n` as pgvector's HNSW index answers it for the hot rows on the
//! leaves. A segment never changes, so each graph is built once, when a flush or compaction writes
//! the segment, or later for an index created since (`flush::index_partition`), and stored beside
//! the segment file as `<path>.<key>.hnsw`. Deleted rows stay in the graph, as dead tuples stay in
//! pgvector's until VACUUM: searches pass through them and leave them out of what they return.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use anyhow::{Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes};
use tokio_postgres::Client;
use tokio_postgres::types::Type;

use crate::storage::is_deleted;
use crate::vector::Metric;

/// An HNSW or IVFFlat index of a partition's table on the leaves, which a segment graph or
/// segment lists (ivfflat.rs) stand in for.
#[derive(Clone, Debug, PartialEq)]
pub struct Index {
    pub attnum: i16,
    pub metric: Metric,
    pub m: usize,
    pub ef_construction: usize,
    /// An IVFFlat index's `lists`; `None` for an HNSW index.
    pub lists: Option<usize>,
}

impl Index {
    pub fn key(&self) -> String {
        match self.lists {
            Some(_) => ivfflat_key(self.attnum, self.metric),
            None => key(self.attnum, self.metric),
        }
    }
}

/// What a segment's graph of the column of `attnum` ordered by `metric` is known by: in
/// `strata.segments.ann`, and in its file's name. By attnum, not name, as segment files know
/// columns (Column::attnum): a column dropped and added again under its name is another column.
pub fn key(attnum: i16, metric: Metric) -> String {
    let opclass = metric.opclass().expect("an index orders by the metric");
    format!("{attnum}.{opclass}")
}

/// What a segment's lists of the column of `attnum` ordered by `metric` are known by, as a
/// graph's `key` is.
pub fn ivfflat_key(attnum: i16, metric: Metric) -> String {
    lists_of(&key(attnum, metric))
}

/// The key of the lists of the column and metric of graph key `graph`.
pub fn lists_of(graph: &str) -> String {
    format!("{graph}{IVFFLAT}")
}

const IVFFLAT: &str = ".ivfflat";

/// Whether `key` is that of segment lists rather than a graph.
pub fn is_ivfflat(key: &str) -> bool {
    key.ends_with(IVFFLAT)
}

/// The file of the graph or lists `key` of the segment at `path`.
pub fn object(path: &str, key: &str) -> String {
    if is_ivfflat(key) {
        format!("{path}.{key}")
    } else {
        format!("{path}.{key}.hnsw")
    }
}

/// The segment a graph or lists file belongs to, if `object` is one: GC keeps it as long as the
/// segment.
pub fn segment_of(object: &str) -> Option<&str> {
    let graph = object
        .strip_suffix(".hnsw")
        .or_else(|| object.strip_suffix(IVFFLAT))?;
    let end = graph.rfind(".parquet.")? + ".parquet".len();
    Some(&object[..end])
}

/// pgvector's defaults for `m` and `ef_construction`.
const M: usize = 16;
const EF_CONSTRUCTION: usize = 64;

/// The HNSW and IVFFlat indexes on `relation` (a partition's table) that segment graphs and lists
/// stand in for: on a column rather than an expression, over every row (a partial index answers
/// only queries with its condition), in an operator class strata computes the distance of. Read
/// in the scan's leaf transaction, so a graph is used exactly while its index exists: DROP INDEX
/// needs nothing else.
pub async fn indexes(tx: &Client, relation: &str) -> Result<Vec<Index>> {
    let rows = tx
        .query_typed(
            "SELECT a.attnum, o.opcname::text, c.reloptions, am.amname::text FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_am am ON am.oid = c.relam \
             JOIN pg_opclass o ON o.oid = i.indclass[0] \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
             WHERE i.indrelid = to_regclass($1) AND am.amname IN ('hnsw', 'ivfflat') \
             AND i.indnatts = 1 \
             AND i.indpred IS NULL AND i.indisvalid ORDER BY c.oid",
            &[(&relation, Type::TEXT)],
        )
        .await?;
    let mut indexes: Vec<Index> = Vec::new();
    for row in rows {
        let Some(metric) = Metric::of_opclass(row.get(1)) else {
            continue;
        };
        let mut index = Index {
            attnum: row.get(0),
            metric,
            m: M,
            ef_construction: EF_CONSTRUCTION,
            lists: (row.get::<_, String>(3) == "ivfflat").then_some(crate::ivfflat::LISTS),
        };
        let options: Option<Vec<String>> = row.get(2);
        for option in options.iter().flatten() {
            match option.split_once('=') {
                Some(("m", m)) => index.m = m.parse()?,
                Some(("ef_construction", ef)) => index.ef_construction = ef.parse()?,
                Some(("lists", lists)) if index.lists.is_some() => {
                    index.lists = Some(lists.parse()?)
                }
                _ => {}
            }
        }
        // Two indexes on the same column and distance: one graph (or lists) serves both.
        if !indexes.iter().any(|i| i.key() == index.key()) {
            indexes.push(index);
        }
    }
    Ok(indexes)
}

/// One index's vectors of a segment, as it is written, for its graph.
pub struct Builder {
    pub index: Index,
    dims: usize,
    rows: Vec<u32>,
    vectors: Vec<f32>,
}

impl Builder {
    pub fn new(index: Index) -> Self {
        Self {
            index,
            dims: 0,
            rows: Vec::new(),
            vectors: Vec::new(),
        }
    }

    /// The vector of segment row `row`. A vector of no norm has no cosine distance: pgvector
    /// leaves it out of a cosine index, and so does the graph.
    pub fn add(&mut self, row: usize, vector: &[f32]) -> Result<()> {
        if self.index.metric.distance(vector, vector).is_nan() {
            return Ok(());
        }
        if self.rows.is_empty() {
            self.dims = vector.len();
        }
        // An HNSW index requires a column of fixed dimensions.
        ensure!(
            vector.len() == self.dims,
            "vectors of {} and {} dimensions in one indexed column",
            self.dims,
            vector.len()
        );
        self.rows.push(u32::try_from(row)?);
        self.vectors.extend_from_slice(vector);
        Ok(())
    }

    /// The file of the graph, or of the lists of an IVFFlat index.
    pub fn file(self) -> Vec<u8> {
        match self.index.lists {
            Some(lists) => crate::ivfflat::build(
                self.index.metric,
                lists,
                self.dims,
                &self.rows,
                &self.vectors,
            )
            .write(),
            None => self.build().write(),
        }
    }

    pub fn build(self) -> Graph {
        let mut graph = Graph {
            metric: self.index.metric,
            dims: self.dims,
            rows: Vec::new(),
            vectors: Vec::new(),
            links: Vec::new(),
            entry: 0,
        };
        let (m, ef) = (self.index.m, self.index.ef_construction.max(self.index.m));
        let ml = 1.0 / (m as f64).ln();
        // The same graph from the same rows: a segment's graph built again is the same file.
        let mut rng = Rng(0x5eed_5e67_e47a_9a1f);
        let mut visited = Visited::new(self.rows.len());
        for (k, &row) in self.rows.iter().enumerate() {
            let vector = &self.vectors[k * self.dims..(k + 1) * self.dims];
            graph.insert(row, vector, rng.level(ml), m, ef, &mut visited);
        }
        graph
    }
}

/// Rows of identical vectors one node holds, as a pgvector element holds up to 10 heap tuples:
/// many nodes of one vector, all as near each other as can be, crowd out every other neighbor,
/// and a search reaches neither them nor what lies past them (T15's vectors, recall@10 0.7).
const NODE_ROWS: usize = 10;

/// Levels above this are not drawn: with m = 2, the smallest pgvector allows, one node in 2^16.
const MAX_LEVEL: usize = 16;

pub struct Graph {
    metric: Metric,
    dims: usize,
    /// Each node's rows in the segment file, which have its vector.
    rows: Vec<Vec<u32>>,
    /// Each node's vector, `dims` floats apiece.
    vectors: Vec<f32>,
    /// Each node's neighbors on each of its levels, level 0 first.
    links: Vec<Vec<Vec<u32>>>,
    entry: u32,
}

impl Graph {
    fn vector(&self, node: u32) -> &[f32] {
        let at = node as usize * self.dims;
        &self.vectors[at..at + self.dims]
    }

    fn distance(&self, query: &[f32], node: u32) -> f64 {
        self.metric.distance(query, self.vector(node))
    }

    fn top(&self) -> usize {
        self.links[self.entry as usize].len() - 1
    }

    /// Adds `row` and its `vector` to the node of an identical vector found near it with room for
    /// it, as pgvector does, or else links a new node of `level` levels into the graph (Malkov and
    /// Yashunin's algorithm 1, with their heuristic for choosing neighbors).
    fn insert(
        &mut self,
        row: u32,
        vector: &[f32],
        level: usize,
        m: usize,
        ef: usize,
        visited: &mut Visited,
    ) {
        let node = self.rows.len() as u32;
        if node == 0 {
            self.add_node(row, vector, level);
            return;
        }
        let top = self.top();
        let mut nearest = vec![(self.distance(vector, self.entry), self.entry)];
        for l in (level + 1..=top).rev() {
            nearest = self.search_layer(vector, &nearest, 1, l, visited, |_| true);
        }
        let mut layers = Vec::with_capacity(level.min(top) + 1);
        for l in (0..=level.min(top)).rev() {
            nearest = self.search_layer(vector, &nearest, ef, l, visited, |_| true);
            layers.push((l, nearest.clone()));
        }
        // Level 0's, nearest first: identical vectors come first.
        for &(_, n) in &nearest {
            if self.vector(n) != vector {
                break;
            }
            if self.rows[n as usize].len() < NODE_ROWS {
                self.rows[n as usize].push(row);
                return;
            }
        }
        self.add_node(row, vector, level);
        for (l, found) in layers {
            let neighbors = self.select(&found, m);
            let most = if l == 0 { 2 * m } else { m };
            for &n in &neighbors {
                self.links[n as usize][l].push(node);
                if self.links[n as usize][l].len() > most {
                    self.shrink(n, l, most);
                }
            }
            self.links[node as usize][l] = neighbors;
        }
        if level > top {
            self.entry = node;
        }
    }

    fn add_node(&mut self, row: u32, vector: &[f32], level: usize) {
        self.rows.push(vec![row]);
        self.vectors.extend_from_slice(vector);
        self.links.push(vec![Vec::new(); level + 1]);
    }

    /// Up to `m` of `candidates` (nearest first), each nearer the query than any chosen before
    /// it: neighbors in different directions rather than a cluster in one.
    fn select(&self, candidates: &[(f64, u32)], m: usize) -> Vec<u32> {
        let mut chosen: Vec<u32> = Vec::with_capacity(m);
        for &(d, c) in candidates {
            if chosen.len() == m {
                break;
            }
            let v = self.vector(c);
            if chosen
                .iter()
                .all(|&s| self.metric.distance(v, self.vector(s)) > d)
            {
                chosen.push(c);
            }
        }
        chosen
    }

    /// Cuts `node`'s neighbors on `level` down to `most`, chosen as a new node's are.
    fn shrink(&mut self, node: u32, level: usize, most: usize) {
        let v = self.vector(node);
        let mut candidates: Vec<(f64, u32)> = self.links[node as usize][level]
            .iter()
            .map(|&n| (self.metric.distance(v, self.vector(n)), n))
            .collect();
        candidates.sort_by(nearest_first);
        self.links[node as usize][level] = self.select(&candidates, most);
    }

    /// The `ef` nodes nearest `query` on `level` that `keep` keeps, found from `entries`, nearest
    /// first. Nodes `keep` leaves out are passed through all the same.
    fn search_layer(
        &self,
        query: &[f32],
        entries: &[(f64, u32)],
        ef: usize,
        level: usize,
        visited: &mut Visited,
        keep: impl Fn(u32) -> bool,
    ) -> Vec<(f64, u32)> {
        visited.clear();
        let mut candidates = BinaryHeap::new();
        let mut found: BinaryHeap<(Distance, u32)> = BinaryHeap::new();
        for &(d, node) in entries {
            visited.insert(node);
            candidates.push(Reverse((Distance(d), node)));
            if keep(node) {
                found.push((Distance(d), node));
            }
        }
        let farthest = |found: &BinaryHeap<(Distance, u32)>| found.peek().map(|(d, _)| d.0);
        while let Some(Reverse((Distance(d), node))) = candidates.pop() {
            if found.len() >= ef && farthest(&found).is_some_and(|f| d > f) {
                break;
            }
            for &n in &self.links[node as usize][level] {
                if !visited.insert(n) {
                    continue;
                }
                let dn = self.distance(query, n);
                if found.len() < ef || farthest(&found).is_some_and(|f| dn < f) {
                    candidates.push(Reverse((Distance(dn), n)));
                    if keep(n) {
                        found.push((Distance(dn), n));
                        if found.len() > ef {
                            found.pop();
                        }
                    }
                }
            }
        }
        let mut found: Vec<(f64, u32)> = found.into_iter().map(|(d, n)| (d.0, n)).collect();
        found.sort_by(nearest_first);
        found
    }

    /// The segment rows of the `ef` nodes nearest `query` with rows `deleted` leaves in, nearest
    /// first, as pgvector's index scan finds them with `hnsw.ef_search = ef`: the rows of a node
    /// count as one toward `ef`, as a pgvector element's tuples do. `None` when the graph has no
    /// answer: a query of other dimensions, which the distance refuses, or of no norm under
    /// cosine, which has no distance; the segment's rows are then read as without a graph.
    pub fn search(&self, query: &[f32], ef: usize, deleted: &[u8]) -> Option<Vec<u32>> {
        if self.rows.is_empty() {
            return Some(Vec::new());
        }
        if query.len() != self.dims || self.metric.distance(query, query).is_nan() {
            return None;
        }
        let mut visited = Visited::new(self.rows.len());
        let mut nearest = vec![(self.distance(query, self.entry), self.entry)];
        for l in (1..=self.top()).rev() {
            nearest = self.search_layer(query, &nearest, 1, l, &mut visited, |_| true);
        }
        let live = |row: &u32| !is_deleted(deleted, *row as usize);
        let any_live = |n: u32| self.rows[n as usize].iter().any(live);
        let found = self.search_layer(query, &nearest, ef.max(1), 0, &mut visited, any_live);
        Some(
            found
                .into_iter()
                .flat_map(|(_, n)| self.rows[n as usize].iter().copied().filter(live))
                .collect(),
        )
    }

    pub fn write(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + self.vectors.len() * 4 + self.rows.len() * 150);
        out.put_slice(MAGIC);
        out.put_u32_le(self.dims as u32);
        out.put_u32_le(self.rows.len() as u32);
        out.put_u32_le(self.entry);
        for rows in &self.rows {
            out.put_u8(rows.len() as u8);
            for &row in rows {
                out.put_u32_le(row);
            }
        }
        for &x in &self.vectors {
            out.put_f32_le(x);
        }
        for levels in &self.links {
            out.put_u8(levels.len() as u8);
            for neighbors in levels {
                out.put_u16_le(neighbors.len() as u16);
                for &n in neighbors {
                    out.put_u32_le(n);
                }
            }
        }
        out
    }

    /// A graph `write` wrote, for distance `metric` (its key's).
    pub fn read(mut bytes: Bytes, metric: Metric) -> Result<Self> {
        let mut take = |n: usize| -> Result<Bytes> {
            ensure!(bytes.remaining() >= n, "a segment graph cut short");
            Ok(bytes.split_to(n))
        };
        if take(MAGIC.len())?.as_ref() != MAGIC {
            bail!("not a segment graph");
        }
        let mut head = take(12)?;
        let (dims, nodes, entry) = (
            head.get_u32_le() as usize,
            head.get_u32_le() as usize,
            head.get_u32_le(),
        );
        let mut rows = Vec::with_capacity(nodes);
        for _ in 0..nodes {
            let count = take(1)?.get_u8() as usize;
            let mut ids = take(count * 4)?;
            rows.push((0..count).map(|_| ids.get_u32_le()).collect());
        }
        let mut vectors = take(nodes * dims * 4)?;
        let vectors = (0..nodes * dims).map(|_| vectors.get_f32_le()).collect();
        let mut links = Vec::with_capacity(nodes);
        for _ in 0..nodes {
            let levels = take(1)?.get_u8() as usize;
            let mut node = Vec::with_capacity(levels);
            for _ in 0..levels {
                let count = take(2)?.get_u16_le() as usize;
                let mut ids = take(count * 4)?;
                node.push((0..count).map(|_| ids.get_u32_le()).collect());
            }
            links.push(node);
        }
        ensure!(
            nodes == 0 || (entry as usize) < nodes,
            "a segment graph's entry point is not a node"
        );
        Ok(Self {
            metric,
            dims,
            rows,
            vectors,
            links,
            entry,
        })
    }
}

const MAGIC: &[u8] = b"strata-hnsw-1\n";

fn nearest_first(a: &(f64, u32), b: &(f64, u32)) -> Ordering {
    a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))
}

/// A distance, ordered: the graph holds no vector whose distances are NaN (`Builder::add`).
#[derive(Clone, Copy, PartialEq)]
struct Distance(f64);

impl Eq for Distance {}

impl PartialOrd for Distance {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Distance {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// The nodes one search has reached, cleared in O(1) by moving to the next mark.
struct Visited {
    marks: Vec<u32>,
    mark: u32,
}

impl Visited {
    fn new(nodes: usize) -> Self {
        Self {
            marks: vec![0; nodes],
            mark: 0,
        }
    }

    fn clear(&mut self) {
        self.mark = self.mark.wrapping_add(1);
        if self.mark == 0 {
            self.marks.fill(0);
            self.mark = 1;
        }
    }

    /// Whether `node` was not reached before.
    fn insert(&mut self, node: u32) -> bool {
        let seen = &mut self.marks[node as usize];
        let new = *seen != self.mark;
        *seen = self.mark;
        new
    }
}

/// splitmix64.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A node's top level: exponentially rarer the higher, by `ml` = 1 / ln(m).
    fn level(&mut self, ml: f64) -> usize {
        let uniform = ((self.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
        ((-uniform.ln() * ml) as usize).min(MAX_LEVEL)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vectors(count: usize, dims: usize, seed: u64) -> Vec<Vec<f32>> {
        let mut rng = Rng(seed);
        (0..count)
            .map(|_| {
                (0..dims)
                    .map(|_| (rng.next() % 2001) as f32 / 100.0 - 10.0)
                    .collect()
            })
            .collect()
    }

    fn graph(data: &[Vec<f32>], metric: Metric) -> Graph {
        let mut builder = Builder::new(Index {
            attnum: 1,
            metric,
            m: M,
            ef_construction: EF_CONSTRUCTION,
            lists: None,
        });
        for (row, v) in data.iter().enumerate() {
            builder.add(row, v).unwrap();
        }
        builder.build()
    }

    /// The `k` rows nearest `query` that `deleted` leaves in, by every distance.
    fn exact(
        data: &[Vec<f32>],
        metric: Metric,
        query: &[f32],
        k: usize,
        deleted: &[u8],
    ) -> Vec<u32> {
        let mut all: Vec<(f64, u32)> = data
            .iter()
            .enumerate()
            .filter(|(row, _)| !is_deleted(deleted, *row))
            .map(|(row, v)| (metric.distance(query, v), row as u32))
            .collect();
        all.sort_by(nearest_first);
        all.into_iter().take(k).map(|(_, row)| row).collect()
    }

    /// The share of the true 10 nearest that the graph's search with pgvector's default
    /// ef_search finds, over 50 queries.
    fn recall(graph: &Graph, data: &[Vec<f32>], metric: Metric, deleted: &[u8]) -> f64 {
        let queries = vectors(50, data[0].len(), 99);
        let mut hits = 0;
        for query in &queries {
            let found = graph.search(query, 40, deleted).unwrap();
            assert!(found.iter().all(|&r| !is_deleted(deleted, r as usize)));
            let found: Vec<u32> = found.into_iter().take(10).collect();
            let want = exact(data, metric, query, 10, deleted);
            hits += want.iter().filter(|r| found.contains(r)).count();
        }
        hits as f64 / (queries.len() * 10) as f64
    }

    // The graph is what the index answers from on segments: with pgvector's defaults it must find
    // nearly all of the true nearest, by each distance an index orders by.
    #[test]
    fn a_search_finds_the_nearest_rows_by_each_distance() {
        let data = vectors(3000, 16, 7);
        for metric in [
            Metric::L2,
            Metric::Cosine,
            Metric::NegativeInnerProduct,
            Metric::L1,
        ] {
            let graph = graph(&data, metric);
            let recall = recall(&graph, &data, metric, &[]);
            assert!(recall >= 0.95, "{metric:?}: {recall}");
        }
    }

    // A DELETE marks rows in a segment and leaves its graph as it is: the graph must still lead
    // to the nearest rows left, and never return a deleted one.
    #[test]
    fn deleted_rows_are_passed_through_and_never_returned() {
        let data = vectors(3000, 16, 8);
        let graph = graph(&data, Metric::L2);
        let mut deleted = Vec::new();
        for row in (0..data.len()).filter(|r| r % 3 != 0) {
            crate::storage::mark_deleted(&mut deleted, data.len(), row);
        }
        let recall = recall(&graph, &data, Metric::L2, &deleted);
        assert!(recall >= 0.9, "{recall}");
    }

    // What a flush writes, a scan reads back: the same graph, and the same file when it is built
    // again from the same rows (a backfill that ran twice).
    #[test]
    fn a_graph_reads_back_as_written_and_builds_the_same() {
        let data = vectors(500, 8, 9);
        let graph = graph(&data, Metric::Cosine);
        let bytes = graph.write();
        assert_eq!(bytes, super::tests::graph(&data, Metric::Cosine).write());
        let read = Graph::read(Bytes::from(bytes.clone()), Metric::Cosine).unwrap();
        assert_eq!(read.write(), bytes);
        let query = &vectors(1, 8, 10)[0];
        assert_eq!(read.search(query, 40, &[]), graph.search(query, 40, &[]));
        assert!(Graph::read(Bytes::from(bytes[..bytes.len() - 1].to_vec()), Metric::L2).is_err());
        // Rows of one vector are one node: found together, each of them, and read back so.
        let repeated = vec![
            vec![1.0, 2.0],
            vec![5.0, 5.0],
            vec![1.0, 2.0],
            vec![1.0, 2.0],
        ];
        let graph = super::tests::graph(&repeated, Metric::L2);
        let read = Graph::read(Bytes::from(graph.write()), Metric::L2).unwrap();
        assert_eq!(read.search(&[1.0, 2.1], 1, &[]), Some(vec![0, 2, 3]));
        let mut deleted = Vec::new();
        crate::storage::mark_deleted(&mut deleted, 4, 2);
        assert_eq!(read.search(&[1.0, 2.1], 1, &deleted), Some(vec![0, 3]));
    }

    // pgvector leaves vectors of no norm out of a cosine index; a query of no norm, or of other
    // dimensions, is answered by reading the segment instead.
    #[test]
    fn what_has_no_distance_is_left_to_the_exact_read() {
        let mut data = vectors(100, 4, 11);
        data[5] = vec![0.0; 4];
        let graph = graph(&data, Metric::Cosine);
        let found = graph.search(&[1.0, 2.0, 3.0, 4.0], 200, &[]).unwrap();
        assert_eq!(found.len(), 99);
        assert!(!found.contains(&5));
        assert!(graph.search(&[0.0; 4], 40, &[]).is_none());
        assert!(graph.search(&[1.0; 3], 40, &[]).is_none());
        // ef_search caps what a segment returns, as it caps an index scan.
        assert_eq!(graph.search(&[1.0; 4], 7, &[]).unwrap().len(), 7);
    }

    // T15's rows: whole numbers that repeat, each vector in several rows. One node per row left
    // some segments' graphs unable to reach the nearest rows at all (recall@10 0, T15's 0.7);
    // in these samples of 5000 rows, as a partition's segment holds, every query must find 9 of
    // its 10 nearest.
    #[test]
    fn a_search_finds_the_nearest_rows_among_repeated_vectors() {
        for seed in [7, 17, 24] {
            let mut sample = Rng(seed);
            let data: Vec<Vec<f32>> = (1..=40_000usize)
                .filter(|_| sample.next().is_multiple_of(8))
                .map(|i| {
                    (0..11)
                        .map(|d| ((i * (7 * d + 1)) % 97 + (i / 97 * (d + 3)) % 89) as f32)
                        .collect()
                })
                .collect();
            let graph = graph(&data, Metric::L2);
            for n in 0..20 {
                let query: Vec<f32> = (0..11)
                    .map(|d| ((n * 31 + d * 17) % 180) as f32 + 0.5)
                    .collect();
                let mut exact: Vec<f64> = data
                    .iter()
                    .map(|v| Metric::L2.distance(&query, v))
                    .collect();
                exact.sort_by(f64::total_cmp);
                let found = graph.search(&query, 40, &[]).unwrap();
                let near = found
                    .iter()
                    .take(10)
                    .filter(|&&row| Metric::L2.distance(&query, &data[row as usize]) <= exact[9])
                    .count();
                assert!(
                    near >= 9,
                    "sample {seed}, query {n}: {near} of the nearest 10"
                );
            }
        }
    }

    #[test]
    fn graph_files_belong_to_their_segment() {
        let path = "segments/t.parquet.x/3/p0/00000000000000000001.parquet";
        let file = object(path, &key(2, Metric::L2));
        assert_eq!(file, format!("{path}.2.vector_l2_ops.hnsw"));
        assert_eq!(segment_of(&file), Some(path));
        assert_eq!(segment_of(path), None);
        let lists = object(path, &ivfflat_key(2, Metric::Cosine));
        assert_eq!(lists, format!("{path}.2.vector_cosine_ops.ivfflat"));
        assert_eq!(segment_of(&lists), Some(path));
    }
}
