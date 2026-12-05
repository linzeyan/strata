//! Segment lists (6j): IVFFlat indexes of a segment's vectors, which let a columnstore table's
//! segments answer `ORDER BY v <-> '[…]' LIMIT n` as pgvector's IVFFlat index answers it for the
//! hot rows on the leaves. As pgvector builds one: k-means centers of a sample of the vectors
//! (`lists` of them, the index's option), every vector in the list of its nearest center; a
//! search reads the `ivfflat.probes` lists whose centers are nearest the query. Built once, when
//! a flush or compaction writes the segment or later for an index created since, beside the
//! segment file as `<path>.<key>`, as a segment graph is (hnsw.rs).

use anyhow::{Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes};

use crate::hnsw::Rng;
use crate::storage::is_deleted;
use crate::vector::Metric;

/// pgvector's default for `lists`.
pub const LISTS: usize = 100;

/// Vectors k-means runs on per list, as pgvector samples them (ivfbuild.c, 50 per list).
const SAMPLE_PER_LIST: usize = 50;
/// Lloyd iterations; pgvector runs Elkan's up to 500, until no center moves. Fewer here: the
/// lists only decide which vectors a probe reads, not the distances the search returns.
const ITERATIONS: usize = 10;

pub struct Lists {
    metric: Metric,
    dims: usize,
    /// `dims` floats per center.
    centers: Vec<f32>,
    /// Each list's segment rows and their vectors.
    lists: Vec<(Vec<u32>, Vec<f32>)>,
}

/// The vectors of `rows`, `dims` floats each, in `lists` lists by `metric`.
pub fn build(metric: Metric, lists: usize, dims: usize, rows: &[u32], vectors: &[f32]) -> Lists {
    let count = rows.len();
    let vector = |k: usize| &vectors[k * dims..(k + 1) * dims];
    let k = lists.min(count).max(1);
    // The same lists from the same rows: a segment's lists built again are the same file.
    let mut rng = Rng(0x1f1a_7115_75ee_d5ed);
    let step = count.div_ceil(k * SAMPLE_PER_LIST).max(1);
    let sample: Vec<usize> = (0..count).step_by(step).collect();
    let mut centers: Vec<f32> = Vec::with_capacity(k * dims);
    if count > 0 {
        // k-means++, as pgvector seeds its centers.
        centers.extend_from_slice(vector(sample[(rng.next() as usize) % sample.len()]));
        let mut nearest: Vec<f64> = sample
            .iter()
            .map(|&s| metric_l2(vector(s), &centers[..dims]))
            .collect();
        while centers.len() < k * dims {
            let total: f64 = nearest.iter().map(|d| d * d).sum();
            let pick = if total > 0.0 {
                let mut at = uniform(&mut rng) * total;
                let mut chosen = sample.len() - 1;
                for (i, d) in nearest.iter().enumerate() {
                    at -= d * d;
                    if at <= 0.0 {
                        chosen = i;
                        break;
                    }
                }
                chosen
            } else {
                (rng.next() as usize) % sample.len()
            };
            let start = centers.len();
            centers.extend_from_slice(vector(sample[pick]));
            for (i, &s) in sample.iter().enumerate() {
                nearest[i] = nearest[i].min(metric_l2(vector(s), &centers[start..]));
            }
        }
        for _ in 0..ITERATIONS {
            let mut sums = vec![0f64; k * dims];
            let mut counts = vec![0usize; k];
            for &s in &sample {
                let c = nearest_center(metric, &centers, dims, vector(s));
                counts[c] += 1;
                for (sum, &x) in sums[c * dims..(c + 1) * dims].iter_mut().zip(vector(s)) {
                    *sum += f64::from(x);
                }
            }
            for c in 0..k {
                // An empty list keeps its center.
                if counts[c] == 0 {
                    continue;
                }
                for d in 0..dims {
                    centers[c * dims + d] = (sums[c * dims + d] / counts[c] as f64) as f32;
                }
            }
            if metric == Metric::Cosine {
                // Spherical k-means, as pgvector's for the cosine operator class.
                for center in centers.chunks_mut(dims) {
                    normalize(center);
                }
            }
        }
    }
    let mut out: Vec<(Vec<u32>, Vec<f32>)> = vec![(Vec::new(), Vec::new()); k];
    for (i, &row) in rows.iter().enumerate() {
        let c = nearest_center(metric, &centers, dims, vector(i));
        out[c].0.push(row);
        out[c].1.extend_from_slice(vector(i));
    }
    Lists {
        metric,
        dims,
        centers,
        lists: out,
    }
}

/// Seeding spreads centers by plain distance, whatever the metric: an inner product of a vector
/// with itself is no measure of nearness.
fn metric_l2(a: &[f32], b: &[f32]) -> f64 {
    Metric::L2.distance(a, b)
}

fn uniform(rng: &mut Rng) -> f64 {
    ((rng.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
}

fn normalize(v: &mut [f32]) {
    let norm = v
        .iter()
        .map(|&x| f64::from(x) * f64::from(x))
        .sum::<f64>()
        .sqrt();
    if norm > 0.0 {
        for x in v {
            *x = (f64::from(*x) / norm) as f32;
        }
    }
}

fn nearest_center(metric: Metric, centers: &[f32], dims: usize, v: &[f32]) -> usize {
    let mut best = (f64::INFINITY, 0);
    for (c, center) in centers.chunks(dims).enumerate() {
        let d = metric.distance(v, center);
        // A NaN distance (a center of no norm under cosine) is never nearest.
        if d < best.0 {
            best = (d, c);
        }
    }
    best.1
}

impl Lists {
    /// The segment rows of the first `fetch` of the vectors in the `probes` lists nearest `query`
    /// that `deleted` leaves in, nearest first, as pgvector's index scan returns them with
    /// `ivfflat.probes = probes`; with `max_probes`, its iterative scan, more lists until `fetch`
    /// rows are found or `max_probes` lists read. `None` when the lists have no answer: a query
    /// of other dimensions, which the distance refuses, or of no norm under cosine; the
    /// segment's rows are then read as without them.
    pub fn search(
        &self,
        query: &[f32],
        probes: usize,
        max_probes: Option<usize>,
        fetch: usize,
        deleted: &[u8],
    ) -> Option<Vec<u32>> {
        if self.lists.iter().all(|(rows, _)| rows.is_empty()) {
            return Some(Vec::new());
        }
        if query.len() != self.dims || self.metric.distance(query, query).is_nan() {
            return None;
        }
        let mut order: Vec<(f64, usize)> = self
            .centers
            .chunks(self.dims)
            .map(|center| self.metric.distance(query, center))
            .enumerate()
            .map(|(c, d)| (d, c))
            .collect();
        order.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        let mut found: Vec<(f64, u32)> = Vec::new();
        let most = max_probes.map_or(probes, |m| m.max(probes));
        for (read, &(_, c)) in order.iter().enumerate() {
            if read >= most || (read >= probes && found.len() >= fetch) {
                break;
            }
            let (rows, vectors) = &self.lists[c];
            for (k, &row) in rows.iter().enumerate() {
                if is_deleted(deleted, row as usize) {
                    continue;
                }
                let v = &vectors[k * self.dims..(k + 1) * self.dims];
                found.push((self.metric.distance(query, v), row));
            }
        }
        found.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        found.truncate(fetch);
        Some(found.into_iter().map(|(_, row)| row).collect())
    }

    pub fn write(&self) -> Vec<u8> {
        let vectors: usize = self.lists.iter().map(|(r, _)| r.len()).sum();
        let mut out = Vec::with_capacity(
            MAGIC.len() + 8 + (self.centers.len() + vectors * (self.dims + 1)) * 4,
        );
        out.put_slice(MAGIC);
        out.put_u32_le(self.dims as u32);
        out.put_u32_le(self.lists.len() as u32);
        for &x in &self.centers {
            out.put_f32_le(x);
        }
        for (rows, vectors) in &self.lists {
            out.put_u32_le(rows.len() as u32);
            for &row in rows {
                out.put_u32_le(row);
            }
            for &x in vectors {
                out.put_f32_le(x);
            }
        }
        out
    }

    /// Lists `write` wrote, for distance `metric` (its key's).
    pub fn read(mut bytes: Bytes, metric: Metric) -> Result<Self> {
        let mut take = |n: usize| -> Result<Bytes> {
            ensure!(bytes.remaining() >= n, "segment lists cut short");
            Ok(bytes.split_to(n))
        };
        if take(MAGIC.len())?.as_ref() != MAGIC {
            bail!("not segment lists");
        }
        let mut head = take(8)?;
        let (dims, count) = (head.get_u32_le() as usize, head.get_u32_le() as usize);
        let floats = |bytes: &mut Bytes, n: usize| (0..n).map(|_| bytes.get_f32_le()).collect();
        let centers = floats(&mut take(count * dims * 4)?, count * dims);
        let mut lists = Vec::with_capacity(count);
        for _ in 0..count {
            let n = take(4)?.get_u32_le() as usize;
            let mut ids = take(n * 4)?;
            let rows = (0..n).map(|_| ids.get_u32_le()).collect();
            let vectors = floats(&mut take(n * dims * 4)?, n * dims);
            lists.push((rows, vectors));
        }
        Ok(Self {
            metric,
            dims,
            centers,
            lists,
        })
    }
}

const MAGIC: &[u8] = b"strata-ivfflat-1\n";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::mark_deleted;

    fn vectors(count: usize, dims: usize, seed: u64) -> Vec<f32> {
        let mut rng = Rng(seed);
        (0..count * dims)
            .map(|_| (uniform(&mut rng) * 10.0 - 5.0) as f32)
            .collect()
    }

    fn exact(
        metric: Metric,
        dims: usize,
        vectors: &[f32],
        query: &[f32],
        fetch: usize,
    ) -> Vec<u32> {
        let mut all: Vec<(f64, u32)> = vectors
            .chunks(dims)
            .enumerate()
            .map(|(row, v)| (metric.distance(query, v), row as u32))
            .collect();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        all.into_iter().take(fetch).map(|(_, row)| row).collect()
    }

    // With every list probed, a search reads every vector: the exact answer, as pgvector's with
    // ivfflat.probes = lists. Fewer probes read fewer vectors, and find most of the nearest.
    #[test]
    fn every_list_probed_is_the_exact_answer() {
        let dims = 8;
        let count = 3000;
        let data = vectors(count, dims, 7);
        let rows: Vec<u32> = (0..count as u32).collect();
        for metric in [Metric::L2, Metric::Cosine, Metric::NegativeInnerProduct] {
            let lists = build(metric, 20, dims, &rows, &data);
            let lists = Lists::read(Bytes::from(lists.write()), metric).unwrap();
            for q in 0..5 {
                let query = vectors(1, dims, 100 + q);
                let want = exact(metric, dims, &data, &query, 10);
                assert_eq!(lists.search(&query, 20, None, 10, &[]), Some(want.clone()));
                let some = lists.search(&query, 1, None, 10, &[]).unwrap();
                assert!(some.len() <= 10);
                if metric == Metric::L2 {
                    let recall = some.iter().filter(|r| want.contains(r)).count();
                    let deeper = lists.search(&query, 5, None, 10, &[]).unwrap();
                    let recall5 = deeper.iter().filter(|r| want.contains(r)).count();
                    assert!(recall5 >= recall && recall5 >= 6, "{recall} {recall5}");
                }
            }
        }
    }

    // Deleted rows are passed over, as pgvector's dead tuples; an iterative scan reads more
    // lists until it has `fetch` rows.
    #[test]
    fn deleted_rows_are_left_out_and_iterative_scans_read_on() {
        let dims = 4;
        let data = vectors(400, dims, 3);
        let rows: Vec<u32> = (0..400).collect();
        let lists = build(Metric::L2, 40, dims, &rows, &data);
        let query = vectors(1, dims, 9);
        let all = lists.search(&query, 40, None, 400, &[]).unwrap();
        assert_eq!(all.len(), 400);
        let mut deleted = Vec::new();
        mark_deleted(&mut deleted, 400, all[0] as usize);
        let found = lists.search(&query, 40, None, 5, &deleted).unwrap();
        assert_eq!(found, all[1..6]);
        let one = lists.search(&query, 1, None, 100, &[]).unwrap();
        assert!(one.len() < 100, "one list of 40 holds {} rows", one.len());
        let on = lists.search(&query, 1, Some(40), 100, &[]).unwrap();
        assert_eq!(on.len(), 100);
        // Other dimensions have no distance.
        assert_eq!(lists.search(&[1.0], 1, None, 5, &[]), None);
    }
}
