//! ts_rewrite(query, target, substitute) as Postgres 17's tsquery_rewrite (tsquery_rewrite.c):
//! the query and the target made QTNode trees (tsquery_util.c's QT2QTN), their ANDs and ORs
//! flattened (QTNTernary) and children sorted (QTNSort, by pg_qsort, whose order of the children
//! QTNodeCompare finds equal, of other weights or prefixes, the output shows), the target found
//! (findeq, dofindsubquery), and the tree made binary again (QTNBinary) as QTN2QT writes it.

use std::cmp::Ordering;

use crate::tsearch::{Node, Op, Tsquery, legacy_crc32};

#[derive(Clone, Debug)]
enum Item {
    Val {
        word: String,
        weight: u8,
        prefix: bool,
        /// valcrc, an int32.
        crc: i32,
    },
    Opr {
        op: Op,
        distance: u16,
    },
}

/// A QTNode: an operator's children are its right operand first, then its left (QT2QTN).
#[derive(Clone, Debug)]
struct Qtn {
    item: Item,
    children: Vec<Qtn>,
    sign: u32,
    /// QTN_NOCHANGE: a substitute put in, which is not searched again.
    nochange: bool,
}

/// QT2QTN.
fn tree(node: &Node) -> Qtn {
    let opr = |op, distance, children: Vec<Qtn>| Qtn {
        item: Item::Opr { op, distance },
        sign: children.iter().fold(0, |s, c| s | c.sign),
        children,
        nochange: false,
    };
    match node {
        Node::Val {
            word,
            weight,
            prefix,
        } => {
            let crc = legacy_crc32(word.as_bytes()) as i32;
            Qtn {
                item: Item::Val {
                    word: word.clone(),
                    weight: *weight,
                    prefix: *prefix,
                    crc,
                },
                children: Vec::new(),
                sign: 1 << ((crc as u32) % 32),
                nochange: false,
            }
        }
        // No stored query has one (to_tsquery's cleanup removes them): an operand of no lexeme.
        Node::Stop => tree(&Node::Val {
            word: String::new(),
            weight: 0,
            prefix: false,
        }),
        Node::Not(child) => opr(Op::Not, 0, vec![tree(child)]),
        Node::Bin {
            op,
            distance,
            left,
            right,
        } => opr(*op, *distance, vec![tree(right), tree(left)]),
    }
}

/// QTN2QT of a binary tree: the left operand is the second child.
fn node(mut qtn: Qtn) -> Node {
    match qtn.item {
        Item::Val {
            word,
            weight,
            prefix,
            ..
        } => Node::Val {
            word,
            weight,
            prefix,
        },
        Item::Opr { op: Op::Not, .. } => Node::Not(Box::new(node(qtn.children.remove(0)))),
        Item::Opr { op, distance } => {
            let left = qtn
                .children
                .pop()
                .expect("a binary operator's left operand");
            let right = qtn
                .children
                .pop()
                .expect("a binary operator's right operand");
            Node::Bin {
                op,
                distance,
                left: Box::new(node(left)),
                right: Box::new(node(right)),
            }
        }
    }
}

/// QTNodeCompare: the greater type first (an operator before an operand), the greater operator,
/// the more children, the children, a phrase's greater distance; an operand's greater valcrc,
/// then its lexeme bytewise. Weights and prefixes are not compared.
fn compare(a: &Qtn, b: &Qtn) -> Ordering {
    match (&a.item, &b.item) {
        (Item::Opr { .. }, Item::Val { .. }) => Ordering::Less,
        (Item::Val { .. }, Item::Opr { .. }) => Ordering::Greater,
        (
            Item::Opr {
                op: ao,
                distance: ad,
            },
            Item::Opr {
                op: bo,
                distance: bd,
            },
        ) => {
            if ao != bo {
                return (*bo as u8).cmp(&(*ao as u8));
            }
            if a.children.len() != b.children.len() {
                return b.children.len().cmp(&a.children.len());
            }
            for (x, y) in a.children.iter().zip(&b.children) {
                let order = compare(x, y);
                if order != Ordering::Equal {
                    return order;
                }
            }
            match ao {
                Op::Phrase => bd.cmp(ad),
                _ => Ordering::Equal,
            }
        }
        (
            Item::Val {
                word: aw, crc: ac, ..
            },
            Item::Val {
                word: bw, crc: bc, ..
            },
        ) => match ac == bc {
            false => bc.cmp(ac),
            true => aw.as_bytes().cmp(bw.as_bytes()),
        },
    }
}

/// QTNEq.
fn equal(a: &Qtn, b: &Qtn) -> bool {
    a.sign == b.sign && compare(a, b) == Ordering::Equal
}

fn op(qtn: &Qtn) -> Option<Op> {
    match qtn.item {
        Item::Opr { op, .. } => Some(op),
        Item::Val { .. } => None,
    }
}

/// QTNTernary: an AND's or OR's children of the same operator replaced by theirs.
fn ternary(qtn: &mut Qtn) {
    qtn.children.iter_mut().for_each(ternary);
    let Some(this @ (Op::And | Op::Or)) = op(qtn) else {
        return;
    };
    let mut children = Vec::with_capacity(qtn.children.len());
    for child in std::mem::take(&mut qtn.children) {
        match op(&child) == Some(this) {
            true => children.extend(child.children),
            false => children.push(child),
        }
    }
    qtn.children = children;
}

/// QTNSort: a phrase's children keep their order.
fn sort(qtn: &mut Qtn) {
    qtn.children.iter_mut().for_each(sort);
    if qtn.children.len() > 1 && op(qtn) != Some(Op::Phrase) {
        pg_qsort(&mut qtn.children, &compare);
    }
}

/// QTNBinary: of an operator's children past two, the first two made one node of the operator,
/// the last put in the second's place.
fn binary(qtn: &mut Qtn) {
    qtn.children.iter_mut().for_each(binary);
    while qtn.children.len() > 2 {
        let last = qtn.children.pop().expect("more than two");
        let second = std::mem::replace(&mut qtn.children[1], last);
        let first = qtn.children[0].clone();
        qtn.children[0] = Qtn {
            item: qtn.item.clone(),
            sign: first.sign | second.sign,
            children: vec![first, second],
            nochange: false,
        };
    }
}

/// A copy of the substitute, not searched again.
fn substitute(subs: Option<&Qtn>) -> Option<Qtn> {
    subs.map(|s| Qtn {
        nochange: true,
        ..s.clone()
    })
}

/// findeq: the substitute for a node equal to the target, or a node of more children some of
/// which are the target's (an AND or OR) with those replaced by one substitute.
fn findeq(mut node: Qtn, ex: &Qtn, subs: Option<&Qtn>, found: &mut bool) -> Option<Qtn> {
    if node.sign & ex.sign != ex.sign || op(&node).is_some() != op(ex).is_some() || node.nochange {
        return Some(node);
    }
    match (&node.item, &ex.item) {
        (Item::Opr { op: a, .. }, Item::Opr { op: b, .. }) => {
            if a != b {
                return Some(node);
            }
            let (n, m) = (node.children.len(), ex.children.len());
            if n == m {
                if equal(&node, ex) {
                    *found = true;
                    return substitute(subs);
                }
            } else if n > m && m > 0 {
                // Both are sorted: one pass finds the target's children among the node's.
                let mut matched = vec![false; n];
                let (mut i, mut j, mut count) = (0, 0, 0);
                while i < n && j < m {
                    match compare(&node.children[i], &ex.children[j]) {
                        Ordering::Equal => {
                            matched[i] = true;
                            count += 1;
                            i += 1;
                            j += 1;
                        }
                        Ordering::Less => i += 1,
                        Ordering::Greater => break,
                    }
                }
                if count == m {
                    let children = std::mem::take(&mut node.children);
                    node.children = (children.into_iter().zip(matched))
                        .filter(|(_, matched)| !matched)
                        .map(|(c, _)| c)
                        .collect();
                    node.children.extend(substitute(subs));
                    sort(&mut node);
                    *found = true;
                }
            }
            Some(node)
        }
        (Item::Val { crc: a, .. }, Item::Val { crc: b, .. }) if a == b && equal(&node, ex) => {
            *found = true;
            substitute(subs)
        }
        _ => Some(node),
    }
}

/// dofindsubquery: the target replaced at the node, or else in its children, an operator left
/// of no children removed and one of one (but NOT) replaced by it.
fn find(root: Qtn, ex: &Qtn, subs: Option<&Qtn>, found: &mut bool) -> Option<Qtn> {
    let mut root = findeq(root, ex, subs, found)?;
    let Some(this) = op(&root).filter(|_| !root.nochange) else {
        return Some(root);
    };
    root.children = (std::mem::take(&mut root.children).into_iter())
        .filter_map(|c| find(c, ex, subs, found))
        .collect();
    match root.children.len() {
        0 => None,
        1 if this != Op::Not => root.children.pop(),
        _ => Some(root),
    }
}

/// tsquery_rewrite: `query` as it is where it or `target` is empty, an empty substitute removing
/// what it replaces.
pub fn rewrite(query: &Tsquery, target: &Tsquery, subs: &Tsquery) -> Tsquery {
    let (Some(q), Some(t)) = (&query.0, &target.0) else {
        return query.clone();
    };
    let (mut q, mut ex) = (tree(q), tree(t));
    ternary(&mut q);
    sort(&mut q);
    ternary(&mut ex);
    sort(&mut ex);
    let subs = subs.0.as_ref().map(tree);
    match find(q, &ex, subs.as_ref(), &mut false) {
        None => Tsquery(None),
        Some(mut q) => {
            binary(&mut q);
            Tsquery(Some(node(q)))
        }
    }
}

/// tsquery_rewrite_query: `query` with each row's target replaced by its substitute in turn (the
/// tree sorted again after each), a row of a NULL or empty target or a NULL substitute skipped,
/// an empty substitute removing what it replaces; an empty query as it is.
pub fn rewrite_rows(query: &Tsquery, rows: &[(Option<Tsquery>, Option<Tsquery>)]) -> Tsquery {
    let Some(q) = &query.0 else {
        return query.clone();
    };
    let mut q = tree(q);
    ternary(&mut q);
    sort(&mut q);
    let mut current = Some(q);
    for (target, subs) in rows {
        let (Some(Tsquery(Some(t))), Some(subs)) = (target, subs) else {
            continue;
        };
        let Some(q) = current.take() else {
            break;
        };
        let mut ex = tree(t);
        ternary(&mut ex);
        sort(&mut ex);
        let subs = subs.0.as_ref().map(tree);
        current = find(q, &ex, subs.as_ref(), &mut false).map(|mut q| {
            clear(&mut q);
            ternary(&mut q);
            sort(&mut q);
            q
        });
    }
    match current {
        None => Tsquery(None),
        Some(mut q) => {
            binary(&mut q);
            Tsquery(Some(node(q)))
        }
    }
}

/// QTNClearFlags of QTN_NOCHANGE.
fn clear(qtn: &mut Qtn) {
    qtn.nochange = false;
    qtn.children.iter_mut().for_each(clear);
}

/// Postgres's pg_qsort (sort_template.h): insertion sort below 7 elements, a check for sorted
/// input, then Bentley and McIlroy's quicksort with its median of three (of nine past 40). Its
/// order of equal elements is this one's, which a stable sort's is not.
fn pg_qsort<T>(mut a: &mut [T], cmp: &dyn Fn(&T, &T) -> Ordering) {
    let gt = |x: &T, y: &T| cmp(x, y) == Ordering::Greater;
    loop {
        let n = a.len();
        if n < 7 {
            for m in 1..n {
                let mut l = m;
                while l > 0 && gt(&a[l - 1], &a[l]) {
                    a.swap(l, l - 1);
                    l -= 1;
                }
            }
            return;
        }
        if (1..n).all(|m| !gt(&a[m - 1], &a[m])) {
            return;
        }
        let med3 = |a: &[T], i: usize, j: usize, k: usize| match cmp(&a[i], &a[j]) {
            Ordering::Less => match cmp(&a[j], &a[k]) {
                Ordering::Less => j,
                _ if cmp(&a[i], &a[k]) == Ordering::Less => k,
                _ => i,
            },
            _ => match cmp(&a[j], &a[k]) {
                Ordering::Greater => j,
                _ if cmp(&a[i], &a[k]) == Ordering::Less => i,
                _ => k,
            },
        };
        let mut pm = n / 2;
        if n > 7 {
            let (mut pl, mut pn) = (0, n - 1);
            if n > 40 {
                let d = n / 8;
                pl = med3(a, pl, pl + d, pl + 2 * d);
                pm = med3(a, pm - d, pm, pm + d);
                pn = med3(a, pn - 2 * d, pn - d, pn);
            }
            pm = med3(a, pl, pm, pn);
        }
        a.swap(0, pm);
        let (mut pa, mut pb, mut pc, mut pd) = (1, 1, n - 1, n - 1);
        loop {
            while pb <= pc {
                let r = cmp(&a[pb], &a[0]);
                if r == Ordering::Greater {
                    break;
                }
                if r == Ordering::Equal {
                    a.swap(pa, pb);
                    pa += 1;
                }
                pb += 1;
            }
            while pb <= pc {
                let r = cmp(&a[pc], &a[0]);
                if r == Ordering::Less {
                    break;
                }
                if r == Ordering::Equal {
                    a.swap(pc, pd);
                    pd -= 1;
                }
                pc -= 1;
            }
            if pb > pc {
                break;
            }
            a.swap(pb, pc);
            pb += 1;
            pc -= 1;
        }
        let swapn = |a: &mut [T], i: usize, j: usize, k: usize| {
            for x in 0..k {
                a.swap(i + x, j + x);
            }
        };
        let d1 = pa.min(pb - pa);
        swapn(a, 0, pb - d1, d1);
        let d1 = (pd - pc).min(n - pd - 1);
        swapn(a, pb, n - d1, d1);
        let (d1, d2) = (pb - pa, pd - pc);
        if d1 <= d2 {
            if d1 > 1 {
                pg_qsort(&mut a[..d1], cmp);
            }
            if d2 <= 1 {
                return;
            }
            a = &mut std::mem::take(&mut a)[n - d2..];
        } else {
            if d2 > 1 {
                pg_qsort(&mut a[n - d2..], cmp);
            }
            if d1 <= 1 {
                return;
            }
            a = &mut std::mem::take(&mut a)[..d1];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewritten(q: &str, t: &str, s: &str) -> String {
        let p = |t: &str| Tsquery::parse(t).unwrap();
        rewrite(&p(q), &p(t), &p(s)).text()
    }

    /// Postgres 17's answers (tsearch.sql's and others).
    #[test]
    fn rewrites_as_postgres() {
        assert_eq!(rewritten("a & b", "a", "c"), "'b' & 'c'");
        assert_eq!(rewritten("b & a", "x", "y"), "'b' & 'a'");
        assert_eq!(rewritten("a & b & c", "a & c", "z"), "'b' & 'z'");
        assert_eq!(rewritten("a | b", "a", ""), "'b'");
        assert_eq!(rewritten("a", "a", ""), "");
        assert_eq!(
            rewritten("a & b & c & d & e", "b & d", "q"),
            "'q' & 'c' & 'e' & 'a'"
        );
        assert_eq!(
            rewritten("moscow & hotel", "moscow", "moskva | moscow"),
            "( 'moskva' | 'moscow' ) & 'hotel'"
        );
        assert_eq!(rewritten("!a & b", "a", "c & d"), "'b' & !( 'c' & 'd' )");
    }

    /// pg_qsort sorts as a sort does, whatever its order of equal elements.
    #[test]
    fn pg_qsort_sorts() {
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        for n in 0..200 {
            let mut v: Vec<u32> = (0..n)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (x % 50) as u32
                })
                .collect();
            let mut sorted = v.clone();
            sorted.sort();
            pg_qsort(&mut v, &|a: &u32, b: &u32| a.cmp(b));
            assert_eq!(v, sorted);
        }
    }
}
