//! SSZ decoding and merkleization, driven by a type description.
//!
//! Only what a beacon state needs: fixed-size basic types, byte vectors and
//! lists, bitvectors, vectors and lists of fixed-size elements, and
//! containers. A list of variable-size elements is refused.

use sha2::{Digest, Sha256};
use std::sync::LazyLock;

/// A 32-byte merkle node.
pub(crate) type Node = [u8; 32];

/// Length of an SSZ offset.
const OFFSET_LEN: usize = 4;

/// Deepest tree supported. A beacon state's deepest is the validator registry, 2^40 leaves.
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SszError {
    #[error("{what}: {got} bytes where {expected} are required")]
    Length {
        what: &'static str,
        got: usize,
        expected: usize,
    },
    #[error("{what}: {got} bytes is not a multiple of the {element}-byte element")]
    Ragged {
        what: &'static str,
        got: usize,
        element: usize,
    },
    #[error("{what}: {got} elements exceed the limit of {limit}")]
    OverLimit {
        what: &'static str,
        got: u64,
        limit: u64,
    },
    #[error("container offset {offset} is outside {start}..={end}")]
    Offset {
        offset: usize,
        start: usize,
        end: usize,
    },
    #[error("boolean byte {0:#04x} is neither 0 nor 1")]
    Boolean(u8),
    #[error("a list or vector of variable-size elements is not supported")]
    VariableElement,
}

/// An SSZ type.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Ty {
    U8,
    U64,
    U256,
    Bool,
    /// `ByteVector[N]`.
    Bytes(usize),
    /// `ByteList[N]`.
    ByteList(u64),
    /// `Bitvector[N]`.
    Bitvector(usize),
    Vector(&'static Ty, u64),
    List(&'static Ty, u64),
    Container(&'static [Ty]),
}

impl Ty {
    /// The serialized length, when every value of the type has the same one.
    pub(crate) fn fixed_len(&self) -> Option<usize> {
        match *self {
            Self::U8 | Self::Bool => Some(1),
            Self::U64 => Some(8),
            Self::U256 => Some(32),
            Self::Bytes(len) => Some(len),
            Self::Bitvector(bits) => Some(bits.div_ceil(8)),
            Self::Vector(element, count) => element
                .fixed_len()?
                .checked_mul(usize::try_from(count).ok()?),
            Self::List(..) | Self::ByteList(_) => None,
            Self::Container(fields) => fields
                .iter()
                .try_fold(0usize, |sum, field| sum.checked_add(field.fixed_len()?)),
        }
    }

    /// The serialized length of a basic type, which packs into chunks.
    const fn basic_len(&self) -> Option<usize> {
        match self {
            Self::U8 | Self::Bool => Some(1),
            Self::U64 => Some(8),
            Self::U256 => Some(32),
            _ => None,
        }
    }
}

/// `sha256(left ‖ right)`.
pub(crate) fn hash_pair(left: &Node, right: &Node) -> Node {
    let mut hasher = Sha256::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

/// The root of a tree of `2^depth` zero leaves.
pub(crate) fn zero_hash(depth: usize) -> Node {
    static TABLE: LazyLock<[Node; MAX_DEPTH + 1]> = LazyLock::new(|| {
        let mut table = [[0u8; 32]; MAX_DEPTH + 1];
        for depth in 1..=MAX_DEPTH {
            table[depth] = hash_pair(&table[depth - 1], &table[depth - 1]);
        }
        table
    });
    TABLE[depth]
}

/// The depth of the tree that holds `limit` leaves.
pub(crate) const fn depth_for(limit: u64) -> usize {
    if limit <= 1 {
        0
    } else {
        (u64::BITS - (limit - 1).leading_zeros()) as usize
    }
}

/// The root of `chunks` in a tree of `limit` leaves, missing leaves being zero.
pub(crate) fn merkleize(mut layer: Vec<Node>, limit: u64) -> Node {
    let depth = depth_for(limit);
    if layer.is_empty() {
        return zero_hash(depth);
    }
    for level in 0..depth {
        let zero = zero_hash(level);
        layer = layer
            .chunks(2)
            .map(|pair| hash_pair(&pair[0], pair.get(1).unwrap_or(&zero)))
            .collect();
    }
    layer[0]
}

/// `hash(root ‖ length)`, the root of a list of `length` elements.
pub(crate) fn mix_in_length(root: &Node, length: u64) -> Node {
    let mut chunk = [0u8; 32];
    chunk[..8].copy_from_slice(&length.to_le_bytes());
    hash_pair(root, &chunk)
}

/// Serialized basic values as 32-byte chunks, the last one zero-padded.
pub(crate) fn pack(bytes: &[u8]) -> Vec<Node> {
    bytes
        .chunks(32)
        .map(|part| {
            let mut chunk = [0u8; 32];
            chunk[..part.len()].copy_from_slice(part);
            chunk
        })
        .collect()
}

fn chunk_limit(byte_limit: u64) -> u64 {
    byte_limit.div_ceil(32)
}

fn exact(what: &'static str, bytes: &[u8], expected: usize) -> Result<(), SszError> {
    if bytes.len() == expected {
        Ok(())
    } else {
        Err(SszError::Length {
            what,
            got: bytes.len(),
            expected,
        })
    }
}

/// The serialized elements of a list or vector of fixed-size `element`s.
pub(crate) fn elements<'a>(
    what: &'static str,
    element: &Ty,
    bytes: &'a [u8],
) -> Result<std::slice::ChunksExact<'a, u8>, SszError> {
    let len = element
        .fixed_len()
        .filter(|len| *len > 0)
        .ok_or(SszError::VariableElement)?;
    if !bytes.len().is_multiple_of(len) {
        return Err(SszError::Ragged {
            what,
            got: bytes.len(),
            element: len,
        });
    }
    Ok(bytes.chunks_exact(len))
}

/// The roots of the serialized `element`s of a list or vector, and their
/// count: one per element for a composite type, the packed chunks for a
/// basic one.
fn element_chunks(
    what: &'static str,
    element: &Ty,
    bytes: &[u8],
) -> Result<(Vec<Node>, u64), SszError> {
    let parts = elements(what, element, bytes)?;
    let count = parts.len() as u64;
    let chunks = if element.basic_len().is_some() {
        if matches!(element, Ty::Bool) {
            bytes.iter().try_for_each(|byte| boolean(*byte).map(drop))?;
        }
        pack(bytes)
    } else {
        parts
            .map(|part| hash_tree_root(element, part))
            .collect::<Result<_, _>>()?
    };
    Ok((chunks, count))
}

/// The leaves a list or vector of `count` `element`s may hold.
fn leaf_limit(element: &Ty, count: u64) -> u64 {
    element
        .basic_len()
        .map_or(count, |len| chunk_limit(count.saturating_mul(len as u64)))
}

fn boolean(byte: u8) -> Result<bool, SszError> {
    match byte {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(SszError::Boolean(other)),
    }
}

/// The serialized fields of a container, in order.
pub(crate) fn container_fields<'a>(
    fields: &[Ty],
    bytes: &'a [u8],
) -> Result<Vec<&'a [u8]>, SszError> {
    let fixed_part: usize = fields
        .iter()
        .map(|field| field.fixed_len().unwrap_or(OFFSET_LEN))
        .sum();
    if bytes.len() < fixed_part {
        return Err(SszError::Length {
            what: "container",
            got: bytes.len(),
            expected: fixed_part,
        });
    }
    // A fixed field is its bytes; a variable one is the offset where it starts.
    let mut cursor = 0;
    let mut parts: Vec<Result<&[u8], usize>> = Vec::with_capacity(fields.len());
    for field in fields {
        match field.fixed_len() {
            Some(len) => {
                parts.push(Ok(&bytes[cursor..cursor + len]));
                cursor += len;
            }
            None => {
                let offset: [u8; OFFSET_LEN] = bytes[cursor..cursor + OFFSET_LEN]
                    .try_into()
                    .expect("four bytes");
                parts.push(Err(u32::from_le_bytes(offset) as usize));
                cursor += OFFSET_LEN;
            }
        }
    }
    // Each variable field runs to the next one's offset, the last to the end.
    let mut end = bytes.len();
    for part in parts.iter_mut().rev() {
        if let Err(offset) = *part {
            if offset < fixed_part || offset > end {
                return Err(SszError::Offset {
                    offset,
                    start: fixed_part,
                    end,
                });
            }
            *part = Ok(&bytes[offset..end]);
            end = offset;
        }
    }
    if end != fixed_part {
        // The first variable field must start where the fixed part ends; with
        // no variable field the container is exactly its fixed part.
        return Err(SszError::Offset {
            offset: end,
            start: fixed_part,
            end: fixed_part,
        });
    }
    Ok(parts
        .into_iter()
        .map(|part| part.expect("every offset was resolved"))
        .collect())
}

/// `hash_tree_root` of the serialized value `bytes` of type `ty`.
pub(crate) fn hash_tree_root(ty: &Ty, bytes: &[u8]) -> Result<Node, SszError> {
    match *ty {
        Ty::U8 | Ty::U64 | Ty::U256 => {
            exact(
                "integer",
                bytes,
                ty.fixed_len().expect("basic types are fixed"),
            )?;
            Ok(pack(bytes)[0])
        }
        Ty::Bool => {
            exact("boolean", bytes, 1)?;
            boolean(bytes[0])?;
            Ok(pack(bytes)[0])
        }
        Ty::Bytes(len) => {
            exact("byte vector", bytes, len)?;
            Ok(merkleize(pack(bytes), chunk_limit(len as u64)))
        }
        Ty::Bitvector(bits) => {
            exact("bitvector", bytes, bits.div_ceil(8))?;
            Ok(merkleize(pack(bytes), (bits as u64).div_ceil(256)))
        }
        Ty::ByteList(limit) => {
            let len = bytes.len() as u64;
            if len > limit {
                return Err(SszError::OverLimit {
                    what: "byte list",
                    got: len,
                    limit,
                });
            }
            Ok(mix_in_length(
                &merkleize(pack(bytes), chunk_limit(limit)),
                len,
            ))
        }
        Ty::Vector(element, count) => {
            let (chunks, got) = element_chunks("vector", element, bytes)?;
            if got != count {
                return Err(SszError::OverLimit {
                    what: "vector",
                    got,
                    limit: count,
                });
            }
            Ok(merkleize(chunks, leaf_limit(element, count)))
        }
        Ty::List(element, limit) => {
            let (chunks, count) = element_chunks("list", element, bytes)?;
            if count > limit {
                return Err(SszError::OverLimit {
                    what: "list",
                    got: count,
                    limit,
                });
            }
            Ok(mix_in_length(
                &merkleize(chunks, leaf_limit(element, limit)),
                count,
            ))
        }
        Ty::Container(fields) => {
            let roots = fields
                .iter()
                .zip(container_fields(fields, bytes)?)
                .map(|(field, part)| hash_tree_root(field, part))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(merkleize(roots, fields.len() as u64))
        }
    }
}

/// A list's merkle tree, kept so that changing a leaf rehashes one path.
#[derive(Debug, Clone)]
pub(crate) struct ListTree {
    /// `levels[0]` holds the leaves, each next level their parents, down to a
    /// single node. Nodes to the right of a level's end are zero subtrees.
    levels: Vec<Vec<Node>>,
    /// Depth of the whole tree, zero subtrees included.
    depth: usize,
    /// The list's length, mixed into the root.
    length: u64,
}

impl ListTree {
    /// The tree of a list of `length` elements whose leaves are `leaves`, in
    /// a tree of `leaf_limit` leaves.
    pub(crate) fn new(leaves: Vec<Node>, leaf_limit: u64, length: u64) -> Self {
        let mut levels = vec![leaves];
        while levels.last().is_some_and(|level| level.len() > 1) {
            let level = levels.len() - 1;
            let zero = zero_hash(level);
            let parents = levels[level]
                .chunks(2)
                .map(|pair| hash_pair(&pair[0], pair.get(1).unwrap_or(&zero)))
                .collect();
            levels.push(parents);
        }
        Self {
            levels,
            depth: depth_for(leaf_limit),
            length,
        }
    }

    /// Replace leaf `index`.
    pub(crate) fn set_leaf(&mut self, mut index: usize, leaf: Node) {
        self.levels[0][index] = leaf;
        for level in 0..self.levels.len() - 1 {
            let left = self.levels[level][index & !1];
            let right = self.levels[level]
                .get(index | 1)
                .copied()
                .unwrap_or_else(|| zero_hash(level));
            index >>= 1;
            self.levels[level + 1][index] = hash_pair(&left, &right);
        }
    }

    /// The list's `hash_tree_root`.
    pub(crate) fn root(&self) -> Node {
        let top = self.levels.len() - 1;
        let node = self.levels[top].first().map_or_else(
            || zero_hash(self.depth),
            |node| (top..self.depth).fold(*node, |node, level| hash_pair(&node, &zero_hash(level))),
        );
        mix_in_length(&node, self.length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(byte: u8) -> Node {
        [byte; 32]
    }

    #[test]
    fn container_splits_fixed_and_variable_fields() {
        // { u64, List[u8, 8], u8, List[u64, 4] }
        const FIELDS: &[Ty] = &[Ty::U64, Ty::List(&Ty::U8, 8), Ty::U8, Ty::List(&Ty::U64, 4)];
        let mut bytes = Vec::new();
        bytes.extend(7u64.to_le_bytes());
        bytes.extend(17u32.to_le_bytes());
        bytes.push(9);
        bytes.extend(20u32.to_le_bytes());
        bytes.extend([1, 2, 3]);
        bytes.extend(5u64.to_le_bytes());
        let parts = container_fields(FIELDS, &bytes).unwrap();
        assert_eq!(
            parts,
            [
                &7u64.to_le_bytes()[..],
                &[1, 2, 3],
                &[9],
                &5u64.to_le_bytes()
            ]
        );
    }

    #[test]
    fn container_refuses_offsets_that_leave_a_gap_or_run_backwards() {
        const FIELDS: &[Ty] = &[Ty::List(&Ty::U8, 8), Ty::List(&Ty::U8, 8)];
        let encode = |first: u32, second: u32| {
            let mut bytes = Vec::new();
            bytes.extend(first.to_le_bytes());
            bytes.extend(second.to_le_bytes());
            bytes.extend([1, 2, 3, 4]);
            bytes
        };
        assert!(container_fields(FIELDS, &encode(8, 10)).is_ok());
        // The first variable field starts after a gap.
        assert!(container_fields(FIELDS, &encode(9, 10)).is_err());
        // The second starts before the first.
        assert!(container_fields(FIELDS, &encode(10, 8)).is_err());
        // An offset past the end.
        assert!(container_fields(FIELDS, &encode(8, 13)).is_err());
    }

    #[test]
    fn basic_list_packs_and_mixes_in_its_length() {
        // List[uint64, 8] holding [1, 2, 3]: one chunk, two-chunk limit.
        let mut bytes = Vec::new();
        for value in [1u64, 2, 3] {
            bytes.extend(value.to_le_bytes());
        }
        let mut chunk = [0u8; 32];
        chunk[..24].copy_from_slice(&bytes);
        let expected = mix_in_length(&hash_pair(&chunk, &[0u8; 32]), 3);
        assert_eq!(
            hash_tree_root(&Ty::List(&Ty::U64, 8), &bytes).unwrap(),
            expected
        );
    }

    #[test]
    fn empty_list_is_the_zero_subtree_with_length_zero() {
        let expected = mix_in_length(&zero_hash(40), 0);
        const ELEMENT: Ty = Ty::Container(&[Ty::Bytes(32), Ty::U64]);
        assert_eq!(
            hash_tree_root(&Ty::List(&ELEMENT, 1 << 40), &[]).unwrap(),
            expected
        );
    }

    #[test]
    fn list_over_its_limit_is_refused() {
        assert!(matches!(
            hash_tree_root(&Ty::List(&Ty::U8, 2), &[1, 2, 3]),
            Err(SszError::OverLimit {
                got: 3,
                limit: 2,
                ..
            })
        ));
        assert!(matches!(
            hash_tree_root(&Ty::List(&Ty::U64, 2), &[0; 9]),
            Err(SszError::Ragged {
                got: 9,
                element: 8,
                ..
            })
        ));
    }

    #[test]
    fn list_tree_matches_merkleize_before_and_after_updates() {
        for count in [0usize, 1, 2, 3, 5, 8, 13] {
            let mut leaves: Vec<Node> = (0..count).map(|i| node(i as u8 + 1)).collect();
            let mut tree = ListTree::new(leaves.clone(), 1 << 10, count as u64);
            let root = |leaves: &[Node]| {
                mix_in_length(&merkleize(leaves.to_vec(), 1 << 10), leaves.len() as u64)
            };
            assert_eq!(tree.root(), root(&leaves), "{count} leaves");
            for index in 0..count {
                leaves[index] = node(0xa0 + index as u8);
                tree.set_leaf(index, leaves[index]);
                assert_eq!(
                    tree.root(),
                    root(&leaves),
                    "{count} leaves, leaf {index} replaced"
                );
            }
        }
    }
}
