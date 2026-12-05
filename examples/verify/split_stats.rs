//! 6j: after SPLIT PARTITIONS each half's segments carry the bounds of the rows it keeps (D37), so
//! the planner prunes each half by its own rows: copied from the file, both halves' bounds spanned
//! the rows of the two. Run by the rebalance suite (scripts/verify-rebalance.sh) right after its
//! split, while its aggregator that splits does not compact the shared files.

use anyhow::{Result, ensure};

use crate::common::*;

/// For every partition of `map` that lists a segment file its other half lists too, the bounds of
/// col's id over its segments are those of the ids in its segments: the keys in col's key table
/// (every live row's) that are not hot rows. One snapshot per leaf, so a flush cannot move rows
/// between the two reads.
pub async fn checks(map: &[usize]) -> Result<String> {
    let leaves = connect_leaves().await?;
    let mut shared = 0;
    for (p, &leaf) in map.iter().enumerate() {
        let leaf = &leaves[leaf];
        exec(leaf, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
        let row = first_row(
            leaf,
            &format!(
                "SELECT (SELECT count(*) FROM strata.segments s WHERE table_name = 'col' \
                   AND partition = {p} AND EXISTS (SELECT FROM strata.segments o \
                   WHERE o.path = s.path AND o.partition <> {p})), \
                 (SELECT min(min_values[1]::bigint) || '..' || max(max_values[1]::bigint) \
                   FROM strata.segments WHERE table_name = 'col' AND partition = {p}), \
                 (SELECT min(id) || '..' || max(id) FROM p{p}.\"col:col_pkey\" k \
                   WHERE NOT EXISTS (SELECT FROM p{p}.col h WHERE h.id = k.id))"
            ),
        )
        .await;
        exec(leaf, "COMMIT").await?;
        let row = row?;
        if row[0] == "0" {
            continue;
        }
        shared += 1;
        ensure!(
            row[1] == row[2],
            "partition {p}'s segments, {} of them listed by its other half too, bound col's id \
             by {}, while the ids in them span {}",
            row[0],
            row[1],
            row[2]
        );
    }
    ensure!(shared > 0, "no partition shares a file with its other half");
    Ok(format!(
        "{shared} partitions sharing files with their other half"
    ))
}
