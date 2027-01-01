//! Deterministic selection of one Tantivy-style merge candidate.

use std::cmp::Reverse;
use std::collections::HashMap;

use iceberg::spec::Struct;

use crate::format::segment::MERGE_FANIN;
use crate::table::snapshot::LiveSegment;

/// Log merge policy settings. Defaults match Tantivy 0.27's `LogMergePolicy`.
#[derive(Clone, Debug, PartialEq)]
pub struct MergePolicyConfig {
    /// Smallest ordinary level eligible for a merge (Tantivy default: 8).
    pub min_num_segments: usize,
    /// Maximum live docs for a segment to take part in ordinary level merges (10,000,000).
    pub max_docs_before_merge: u64,
    /// Live-doc counts below this value share the smallest level (10,000).
    pub min_layer_size: u64,
    /// Log2 distance used to start a new level (0.75).
    pub level_log_size: f64,
    /// A level is also eligible when any member's deleted-doc ratio exceeds this value (1.0).
    pub del_docs_ratio_before_merge: f64,
}

impl Default for MergePolicyConfig {
    fn default() -> Self {
        Self {
            min_num_segments: 8,
            max_docs_before_merge: 10_000_000,
            min_layer_size: 10_000,
            level_log_size: 0.75,
            del_docs_ratio_before_merge: 1.0,
        }
    }
}

/// Returns the first eligible merge candidate, capped at the writer's merge fan-in.
///
/// Segments are grouped independently by partition spec and partition tuple. Within each
/// partition, the levels follow Tantivy's 0.27 log merge policy: input is ordered by max docs,
/// while level sizes use live docs. An over-threshold delete can trigger a one-segment
/// expunge; if the fan-in cap would omit every such trigger, one is retained.
pub(super) fn select_merge_candidates(
    segments: &[LiveSegment],
    policy: &MergePolicyConfig,
) -> Vec<LiveSegment> {
    let mut partitions: Vec<Vec<&LiveSegment>> = Vec::new();
    let mut partition_indices: HashMap<(i32, &Struct), usize> = HashMap::new();
    for segment in segments {
        let key = (segment.partition_spec_id, &segment.partition);
        if let Some(&index) = partition_indices.get(&key) {
            partitions[index].push(segment);
        } else {
            partition_indices.insert(key, partitions.len());
            partitions.push(vec![segment]);
        }
    }

    for partition in partitions {
        let mut sorted: Vec<&LiveSegment> = partition
            .into_iter()
            .filter(|segment| live_docs(segment) <= policy.max_docs_before_merge)
            .collect();
        // Stable sorting retains the manifest order for equal-sized segments.
        sorted.sort_by_key(|segment| Reverse(segment.records));
        if sorted.is_empty() {
            continue;
        }

        let mut levels: Vec<Vec<&LiveSegment>> = Vec::new();
        let mut current_max_log_size = f64::MAX;
        for segment in sorted {
            let level_size = policy.min_layer_size.max(live_docs(segment));
            let log_size = (level_size as f64).log2();
            if log_size < current_max_log_size - policy.level_log_size {
                current_max_log_size = log_size;
                levels.push(Vec::new());
            }
            if levels.is_empty() {
                levels.push(Vec::new());
            }
            levels
                .last_mut()
                .expect("a level was initialized")
                .push(segment);
        }

        for level in levels {
            let trigger = level
                .iter()
                .any(|segment| delete_triggered(segment, policy.del_docs_ratio_before_merge));
            if level.len() < policy.min_num_segments && !trigger {
                continue;
            }
            let mut chosen = level;
            // Stable sorting retains the manifest order for equal-sized segments.
            chosen.sort_by_key(|segment| segment.records);
            chosen.truncate(MERGE_FANIN);
            return chosen.into_iter().cloned().collect();
        }
    }
    Vec::new()
}

fn deleted_docs(segment: &LiveSegment) -> u64 {
    segment.delete.as_ref().map_or(0, |delete| delete.records)
}

fn live_docs(segment: &LiveSegment) -> u64 {
    segment.records.saturating_sub(deleted_docs(segment))
}

fn delete_triggered(segment: &LiveSegment, ratio: f64) -> bool {
    segment.records > 0 && deleted_docs(segment) as f64 / segment.records as f64 > ratio
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::snapshot::DeleteRef;

    fn segment(path: &str, records: u64, deleted: u64, spec: i32, partition: i64) -> LiveSegment {
        LiveSegment {
            path: path.to_string(),
            size: records,
            records,
            suffix_start: None,
            delete: (deleted > 0).then(|| DeleteRef {
                path: format!("{path}.del"),
                offset: 0,
                len: 1,
                records: deleted,
            }),
            partition_spec_id: spec,
            partition: Struct::from_iter([Some(iceberg::spec::Literal::long(partition))]),
        }
    }

    fn simple_policy() -> MergePolicyConfig {
        MergePolicyConfig {
            min_num_segments: 2,
            max_docs_before_merge: 100_000,
            min_layer_size: 1,
            level_log_size: 2.0,
            del_docs_ratio_before_merge: 1.0,
        }
    }

    #[test]
    fn merges_only_segments_in_the_same_log_level() {
        let policy = simple_policy();
        let segments = vec![
            segment("a", 100, 0, 0, 1),
            segment("b", 90, 0, 0, 1),
            segment("c", 2, 0, 0, 1),
        ];
        let selected = select_merge_candidates(&segments, &policy);
        assert_eq!(
            selected.iter().map(|s| s.path.as_str()).collect::<Vec<_>>(),
            ["b", "a"]
        );
    }

    #[test]
    fn honors_live_doc_maximum_for_level_merges() {
        let mut policy = simple_policy();
        policy.max_docs_before_merge = 10;
        let segments = vec![segment("large", 11, 0, 0, 1), segment("small", 10, 0, 0, 1)];
        assert!(select_merge_candidates(&segments, &policy).is_empty());
    }

    #[test]
    fn delete_ratio_triggers_single_segment_expunge() {
        let mut policy = simple_policy();
        policy.min_num_segments = 8;
        policy.del_docs_ratio_before_merge = 0.25;
        let segments = vec![segment("deleted", 10, 3, 0, 1)];
        assert_eq!(
            select_merge_candidates(&segments, &policy)[0].path,
            "deleted"
        );
    }

    #[test]
    fn cap_keeps_smallest_segments_and_a_delete_trigger() {
        let mut policy = simple_policy();
        policy.min_num_segments = 2;
        policy.min_layer_size = 1_000;
        policy.del_docs_ratio_before_merge = 0.25;
        let segments = (1..=12)
            .map(|n| segment(&format!("s{n:02}"), n * 10, u64::from(n == 12) * 40, 0, 1))
            .collect::<Vec<_>>();
        let selected = select_merge_candidates(&segments, &policy);
        assert_eq!(selected.len(), MERGE_FANIN);
        assert_eq!(
            selected.iter().map(|s| s.path.as_str()).collect::<Vec<_>>(),
            (1..=10)
                .map(|n| format!("s{n:02}"))
                .collect::<Vec<_>>()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn partition_spec_and_tuple_are_isolated() {
        let policy = simple_policy();
        let segments = vec![segment("a", 100, 0, 1, 1), segment("b", 90, 0, 1, 2)];
        assert!(select_merge_candidates(&segments, &policy).is_empty());
        let segments = vec![segment("a", 100, 0, 1, 1), segment("b", 90, 0, 2, 1)];
        assert!(select_merge_candidates(&segments, &policy).is_empty());
    }
}
