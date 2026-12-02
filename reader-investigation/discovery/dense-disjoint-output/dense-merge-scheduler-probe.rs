use std::{cmp::Ordering,collections::BinaryHeap,hint::black_box,time::Instant};
use winner_tree::WinnerTree;
trait NodeCmp: Eq + Ord {
    /// Returns whether the node still has batch to read.
    fn is_eof(&self) -> bool;

    /// Returns true if the key range of current batch in `self` is behind (exclusive) current
    /// batch in `other`.
    ///
    /// # Panics
    /// Panics if either `self` or `other` is EOF.
    fn is_behind(&self, other: &Self) -> bool;
}

/// Common algorithm of merging sorted batches from multiple nodes.
struct MergeAlgo<T: Ord> {
    /// Holds nodes whose key range of current batch **is** overlapped with the merge window.
    /// Each node yields batches from a `source`.
    ///
    /// Node in this tree **MUST** not be empty. A `merge window` is the (primary key, timestamp)
    /// range of the **winner node** in the `hot` tree.
    hot: WinnerTree<T>,
    /// Holds nodes whose key range of current batch **isn't** overlapped with the merge window.
    ///
    /// Nodes in this heap **MUST** not be empty.
    cold: BinaryHeap<T>,
}

impl<T: NodeCmp> MergeAlgo<T> {
    /// Creates a new merge algorithm from `nodes`.
    ///
    /// All nodes must be initialized.
    fn new(mut nodes: Vec<T>) -> Self {
        // Skips EOF nodes.
        nodes.retain(|node| !node.is_eof());
        let hot = WinnerTree::with_capacity(nodes.len());
        let cold = BinaryHeap::from(nodes);

        let mut algo = MergeAlgo { hot, cold };
        // Initializes the algorithm.
        algo.refill_hot();

        algo
    }

    /// Moves nodes in `cold` heap, whose key range is overlapped with current merge
    /// window to `hot` tree.
    fn refill_hot(&mut self) {
        while !self.cold.is_empty() {
            if let Some(merge_window) = self.hot.peek() {
                let warmest = self.cold.peek().unwrap();
                if warmest.is_behind(merge_window) {
                    // if the warmest node in the `cold` heap is totally after the
                    // `merge_window`, then no need to add more nodes into the `hot`
                    // heap for merge sorting.
                    break;
                }
            }

            let warmest = self.cold.pop().unwrap();
            self.hot.push(warmest);
        }
    }

    /// Returns the hottest node mutably.
    fn hottest_mut(&mut self) -> Option<&mut T> {
        self.hot.winner_mut()
    }

    /// Removes the hottest node before a transition that can fetch a batch.
    fn pop_hot_for_batch_transition(&mut self) -> Option<T> {
        self.hot.pop()
    }

    /// Returns a node to the appropriate heap after a batch transition.
    fn reheap_after_batch_transition(&mut self, node: T) {
        if node.is_eof() {
            self.refill_hot();
            return;
        }

        let node_is_cold = self
            .hot
            .peek()
            .is_none_or(|hottest| node.is_behind(hottest));
        if node_is_cold {
            self.cold.push(node);
        } else {
            self.hot.push(node);
        }
        self.refill_hot();
    }

    /// Repairs the hot tree after mutating its winner and refills the merge window.
    fn repair_hot_root(&mut self) {
        if self.hot.peek().is_some_and(NodeCmp::is_eof) {
            self.hot.pop();
        } else {
            let (winner, second_best) = self.hot.winner_and_second_best();
            let Some(winner) = winner else {
                self.refill_hot();
                return;
            };
            let root_is_cold = second_best.is_some_and(|best| winner.is_behind(best));
            // If the winner still wins (tie included), every cached champion on its
            // path is unchanged and the tree invariant already holds, so the replay
            // can be skipped.
            let winner_lost = second_best.is_some_and(|best| winner < best);
            if root_is_cold {
                self.cold.push(self.hot.pop().unwrap());
            } else if winner_lost {
                self.hot.replay_winner();
            }
        }

        self.refill_hot();
    }

    /// Returns true if there are rows in the hot tree.
    fn has_rows(&self) -> bool {
        !self.hot.is_empty()
    }

    /// Returns true if we can fetch a batch directly instead of a row.
    fn can_fetch_batch(&self) -> bool {
        self.hot.len() == 1
    }

    /// A source can remain hot after the winner changed. A whole winner batch
    /// is still ready if both heaps' next competing rows follow its last row.
    fn can_fetch_disjoint_batch(&mut self) -> bool {
        let (Some(winner), Some(second)) = self.hot.winner_and_second_best() else {
            return false;
        };
        second.is_behind(winner) && self.cold.peek().is_none_or(|next| next.is_behind(winner))
    }
}


#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Block { key: u32, first: i64, last: i64, source: usize }
impl Ord for Block {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.key, other.first, other.source).cmp(&(self.key, self.first, self.source))
    }
}
impl PartialOrd for Block {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
impl NodeCmp for Block {
    fn is_eof(&self) -> bool { false }
    fn is_behind(&self, other: &Self) -> bool {
        (self.key, self.first) > (other.key, other.last)
    }
}
fn inputs(rows: &[i64], series: u32) -> Vec<Vec<Block>> {
    let mut start = 0;
    rows.iter().enumerate().map(|(source, count)| {
        let first = start;
        let last = first + (count - 1) * 30_000;
        start = last + 30_000;
        (0..series).map(|key| Block {key,first,last,source}).collect()
    }).collect()
}
fn trees(input: &[Vec<Block>], mut output: impl FnMut(Block)) {
    let mut offsets = [1; 8];
    let mut algo=MergeAlgo::new(input.iter().map(|v|v[0]).collect());
    while algo.hot.peek().is_some() {
        assert!(algo.can_fetch_batch());
        let block=algo.pop_hot_for_batch_transition().unwrap();
        output(block);
        let position=&mut offsets[block.source];
        if let Some(&next)=input[block.source].get(*position) {
            *position+=1;
            algo.reheap_after_batch_transition(next);
        } else {
            algo.refill_hot();
        }
    }
}
fn heads(input: &[Vec<Block>], mut output: impl FnMut(Block)) {
    let mut next: [Option<Block>; 8]=std::array::from_fn(|i| input.get(i).map(|v|v[0]));
    let mut offsets=[1;8];
    while let Some(winner)=next.iter().flatten().copied().max() {
        assert!(next.iter().flatten().all(|item| item.source==winner.source || item.is_behind(&winner)));
        output(winner);
        let position=&mut offsets[winner.source];
        next[winner.source]=input[winner.source].get(*position).copied();
        *position+=1;
    }
}
fn main() {
    for (table, count, shape) in [
        (1036, 5_120, [149,169,30,133,24,117]),
        (1126, 10_240, [148,170,29,133,25,116]),
    ] {
        let input=inputs(&shape,count);
        let mut a=Vec::new();
        let mut b=Vec::new();
        trees(&input,|block| a.push(block));
        heads(&input,|block| b.push(block));
        assert_eq!(a,b);
        let mut times=[Vec::new(),Vec::new()];
        for i in 0..11 {
            for arm in [i%2,1-i%2] {
                let t=Instant::now();
                for _ in 0..20 {
                    if arm==0 { trees(black_box(&input),|x| {black_box(x);}); }
                    else { heads(black_box(&input),|x| {black_box(x);}); }
                }
                times[arm].push(t.elapsed().as_secs_f64()*1000./20.);
            }
        }
        for arm in &mut times {arm.sort_by(f64::total_cmp);}
        println!("{table}\t{} blocks\t{:.3} -> {:.3} ms",a.len(),times[0][5],times[1][5]);
    }
}
