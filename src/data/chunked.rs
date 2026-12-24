//! This is code responsible for possibly-chunked data.

#[derive(Clone, Default, Debug)]
struct DataChunk<T> {
    /// The start offset of this chunk, should correspond to the time vector
    /// indices. If that updates, this MUST also update.
    start_offset: usize,

    /// The actual value data!
    data: Vec<T>,
}

impl<T> DataChunk<T> {
    fn push(&mut self, item: T) {
        self.data.push(item)
    }
}

/// An iterator created from a [`ChunkedData`].
pub struct ChunkedDataIter<I: Iterator> {
    iter: I,
    size: usize, // TODO: We can probably store this as a `OnceCell` instead to avoid computing it if we don't need it.
}

impl<T, I: Iterator<Item = T>> Iterator for ChunkedDataIter<I> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.iter.next();
        if item.is_some() {
            self.size -= 1;
        }

        item
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.size, Some(self.size))
    }
}

impl<T, I: Iterator<Item = T>> ExactSizeIterator for ChunkedDataIter<I> {}

impl<T, I: Iterator<Item = T> + DoubleEndedIterator> DoubleEndedIterator for ChunkedDataIter<I> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let item = self.iter.next_back();
        if item.is_some() {
            self.size -= 1;
        }

        item
    }
}

/// A struct representing data that may potentially have breaks.
/// If you expect that you may want to store time values but _not_
/// data values, use this to avoid storing blanks.
#[derive(Clone, Default, Debug)]
pub struct ChunkedData<D> {
    next_index: usize,
    is_active: bool,
    chunks: Vec<DataChunk<D>>,
}

impl<D> ChunkedData<D> {
    /// Returns an iterator of items alongside the associated indices for each item.
    pub fn iter_with_index(&self) -> ChunkedDataIter<impl DoubleEndedIterator<Item = (usize, &D)>> {
        let size = self.chunks.iter().map(|dc| dc.data.len()).sum();
        let iter = self.chunks.iter().flat_map(|dc| {
            let start = dc.start_offset;

            dc.data
                .iter()
                .enumerate()
                .map(move |(offset, datum)| (start + offset, datum))
        });

        ChunkedDataIter { iter, size }
    }

    /// Returns an iterator of items.
    pub fn iter(&self) -> ChunkedDataIter<impl DoubleEndedIterator<Item = &D>> {
        let size = self.chunks.iter().map(|dc| dc.data.len()).sum();
        let iter = self.chunks.iter().flat_map(|dc| dc.data.iter());

        ChunkedDataIter { iter, size }
    }

    /// Returns an iterator of owned items. This consumes the [`ChunkedData`].
    ///
    /// Note this is currently not just `into_iter` due to how it's implemented, this is subject to change.
    pub fn into_owned_iter(self) -> ChunkedDataIter<impl DoubleEndedIterator<Item = D>> {
        let size = self.chunks.iter().map(|dc| dc.data.len()).sum();
        let iter = self.chunks.into_iter().flat_map(|dc| dc.data.into_iter());

        ChunkedDataIter { iter, size }
    }

    /// Given a slice that serves as the "base" yielding items `T`, return an iterator of `(T, D)`, where each `D` from
    /// the [`ChunkedData`] has its index associated with that of `base_slice`.
    ///
    /// This is meant to be used alongside a slice of time values.
    ///
    /// Note this will return the minimum of the number of elements in either the base slice or the [`ChunkedData`].
    pub fn iter_along_base<'a, T>(
        &'a self, base_slice: &'a [T],
    ) -> ChunkedDataIter<impl DoubleEndedIterator<Item = (&'a T, &'a D)>> {
        let size = if base_slice.len() >= self.length() {
            // Happy path. We return at most the number of stored elements!
            self.num_elements()
        } else {
            // Uh oh. We need a bit more logic around this step.

            let mut num_returned_elements = 0;

            for dc in self.chunks.iter() {
                let start = dc.start_offset;
                let end = dc.start_offset + dc.data.len();

                if base_slice.len() > end {
                    num_returned_elements += dc.data.len();
                } else if base_slice.len() < start {
                    break;
                } else {
                    // It's somewhere in the middle.
                    num_returned_elements += base_slice.len() - start;
                }
            }

            num_returned_elements
        };

        let iter = self.chunks.iter().flat_map(move |dc| {
            let start = dc.start_offset;
            let to_take = base_slice.len().saturating_sub(start); // Take at most all the values in the chunk, or up to the number of base element indices.

            dc.data
                .iter()
                .take(to_take)
                .enumerate()
                .map(move |(offset, datum)| {
                    let actual_index = start + offset;
                    let base = &base_slice[actual_index];

                    (base, datum)
                })
        });

        ChunkedDataIter { iter, size }
    }

    /// Return how many elements actually are stored in the [`ChunkedData`].
    pub fn num_elements(&self) -> usize {
        self.chunks.iter().map(|dc| dc.data.len()).sum()
    }

    /// Return the "length" of the [`ChunkedData`], _including_ skipped
    /// elements.
    pub fn length(&self) -> usize {
        self.next_index
    }

    /// Push an element.
    pub fn push(&mut self, item: D) {
        if self.is_active {
            let current_chunk = self
                .chunks
                .last_mut()
                .expect("chunks must be initialized with at least a value if is_active is set");
            current_chunk.push(item);
        } else {
            // Start a new chunk.
            self.chunks.push(DataChunk {
                start_offset: self.next_index,
                data: vec![item],
            });
            self.is_active = true;
        }

        self.next_index += 1;
    }

    /// Manually mark that a break is needed in the chunk.
    #[inline]
    pub fn insert_break(&mut self) {
        // "Seal" the latest chunk.
        self.is_active = false;
    }

    /// Push an element. If `item` is [`None`], then it will automatically
    /// insert a break in the chunk if needed.
    pub fn try_push(&mut self, item: Option<D>) {
        match item {
            Some(item) => {
                self.push(item);
            }
            None => self.skip(),
        }
    }

    /// Specifically mark that there is no element here, and to skip it.
    ///
    /// This will insert a break if needed and increment the index.
    pub fn skip(&mut self) {
        self.insert_break();
        self.next_index += 1;
    }

    /// Specifically mark that there is no element `n` times and skip each one.
    ///
    /// This will insert a break if needed and increment the index.
    pub fn skip_n(&mut self, n: usize) {
        self.insert_break();
        self.next_index += n;
    }

    /// Remove all elements up to (and including) `index`, including "skipped"
    /// elements. This will result in the effective length becoming
    /// `prev_length - index - 1`.
    ///
    /// If `index` goes past the number of elements, this function will return
    /// an error containing the stored index in the [`ChunkedData`].
    pub fn prune(&mut self, index: usize) -> Result<(), usize> {
        if self.next_index == 0 || self.next_index - 1 < index {
            return Err(self.next_index);
        }

        let removed = index + 1;
        let was_active = self.is_active;

        self.next_index -= removed;

        self.chunks.retain_mut(|chunk| {
            let end_offset = chunk.start_offset.saturating_add(chunk.data.len());

            if end_offset <= index {
                return false;
            }

            if chunk.start_offset <= index {
                let to_remove = index - chunk.start_offset + 1;

                if to_remove >= chunk.data.len() {
                    return false;
                }

                chunk.data.drain(..to_remove);
                chunk.start_offset = 0;
            } else {
                chunk.start_offset -= removed;
            }

            true
        });

        self.is_active = was_active
            && self.next_index > 0
            && self
                .chunks
                .last()
                .is_some_and(|chunk| chunk.start_offset + chunk.data.len() == self.next_index);

        Ok(())
    }

    /// Shrink the [`ChunkedData`] after.
    pub fn shrink_to_fit(&mut self) {
        for chunk in &mut self.chunks {
            chunk.data.shrink_to_fit();
        }

        self.chunks.shrink_to_fit();
    }

    /// Convenience function to prune _and_ shrink the [`ChunkedData`] after.
    pub fn prune_and_shrink_to_fit(&mut self, index: usize) -> Result<(), usize> {
        self.prune(index)?;
        self.shrink_to_fit();

        Ok(())
    }

    /// Try and return the first element.
    pub fn first(&self) -> Option<&D> {
        self.chunks.first().and_then(|chunk| chunk.data.first())
    }

    /// Try and return the last element.
    pub fn last(&self) -> Option<&D> {
        self.chunks.last().and_then(|chunk| chunk.data.last())
    }

    /// Return whether there are zero elements left stored internally.
    pub fn no_elements(&self) -> bool {
        self.num_elements() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunked_push() {
        let mut data = ChunkedData::default();
        assert!(data.no_elements());

        data.try_push(Some(1));

        assert!(!data.chunks.is_empty());
        assert!(data.is_active);
        assert_eq!(data.chunks.last().as_ref().unwrap().data, vec![1]);
        assert_eq!(data.next_index, 1);

        data.try_push(Some(2));
        data.try_push(None);

        assert!(!data.is_active);
        assert_eq!(data.chunks.len(), 1);
        assert_eq!(data.chunks.first().unwrap().data, vec![1, 2]);
        assert_eq!(data.next_index, 3);

        data.try_push(None);
        assert!(!data.is_active);
        assert_eq!(data.next_index, 4);

        data.try_push(Some(3));
        assert!(data.is_active);
        assert_eq!(data.chunks.last().as_ref().unwrap().data, vec![3]);
        assert_eq!(data.next_index, 5);

        assert_eq!(data.length(), 5);
        assert_eq!(data.num_elements(), 3);
    }

    /// Ensure that if we push nothing at first, we don't incorrectly try and
    /// seal nothing.
    #[test]
    fn chunked_empty_initial_push() {
        let mut data: ChunkedData<u64> = ChunkedData::default();

        data.try_push(None);
        assert!(!data.is_active);

        data.try_push(Some(1));
        assert!(data.is_active);
        assert_eq!(data.next_index, 2);
    }

    const POPULATION: [Option<u64>; 10] = [
        Some(1),
        Some(2),
        Some(3),
        None,
        None,
        None,
        Some(7),
        Some(8),
        Some(9),
        Some(10),
    ];

    fn test_populate(data: &mut ChunkedData<u64>) {
        for p in POPULATION {
            data.try_push(p);
        }
    }

    /// Initialize data, prune, and insert.
    #[track_caller]
    fn test_pruning(to_prune_index: usize) {
        // println!("Trying to prune up to index {to_prune_index}...");

        let mut data = ChunkedData::default();
        test_populate(&mut data);

        assert!(data.prune(to_prune_index).is_ok());

        let removed = to_prune_index + 1;
        let result = data
            .iter_with_index()
            .map(|(a, b)| (a, *b))
            .collect::<Vec<_>>();

        let expected = POPULATION
            .into_iter()
            .skip(removed)
            .enumerate()
            .filter_map(|(a, b)| b.map(|b| (a, b)))
            .collect::<Vec<_>>();

        assert_eq!(result, expected);
        assert_eq!(data.next_index, POPULATION.len() - (to_prune_index + 1));
    }

    #[test]
    fn chunked_prune() {
        test_pruning(0);
        test_pruning(1);
        test_pruning(2);
        test_pruning(3);
        test_pruning(4);
        test_pruning(5);
        test_pruning(6);
        test_pruning(7);
        test_pruning(8);
        test_pruning(9);
    }

    /// Handle if we try and prune something empty.
    #[test]
    fn chunked_prune_empty() {
        let mut data: ChunkedData<u64> = ChunkedData::default();
        assert!(data.prune(0).is_err());
    }

    /// Handle if we try to clear an index past the index stored.
    #[test]
    fn chunked_prune_past_index() {
        let mut data = ChunkedData::default();
        test_populate(&mut data);

        assert!(data.prune(10).is_err());
    }

    #[test]
    fn chunked_prune_without_curr() {
        let mut data = ChunkedData::default();
        test_populate(&mut data);
        data.try_push(None);

        assert!(data.prune(10).is_ok());
    }

    #[test]
    fn chunked_prune_across_missing_samples() {
        let mut data: ChunkedData<u64> = ChunkedData::default();
        data.try_push(None);
        data.try_push(Some(50));
        data.try_push(None);
        data.try_push(Some(75));

        assert!(data.prune(1).is_ok());
        assert_eq!(
            data.iter_with_index()
                .map(|(i, v)| (i, *v))
                .collect::<Vec<_>>(),
            vec![(1, 75)]
        );
    }

    #[test]
    fn chunked_prune_history_with_only_missing_samples() {
        let mut data: ChunkedData<u64> = ChunkedData::default();
        data.try_push(None);
        data.try_push(None);
        data.try_push(None);

        assert!(data.prune(1).is_ok());
        assert_eq!(data.length(), 1);
        assert!(data.no_elements());
        assert!(!data.is_active);
        assert!(data.chunks.is_empty());
    }

    #[test]
    fn chunked_prune_consumed_chunk_updates_active_state() {
        let mut data: ChunkedData<u64> = ChunkedData::default();
        data.try_push(Some(1));

        assert!(data.prune(0).is_ok());
        assert!(data.chunks.is_empty());
        assert!(!data.is_active);

        data.try_push(Some(2));
        assert!(data.is_active);
    }

    #[test]
    fn prune_zero_when_none() {
        let mut data = ChunkedData::default();
        data.try_push(None);
        data.try_push(None);
        data.try_push(None);
        test_populate(&mut data);

        assert!(data.prune(0).is_ok());
        assert_eq!(data.chunks[0].start_offset, 2);
        assert_eq!(data.chunks[1].start_offset, 8);
        assert_eq!(data.next_index, POPULATION.len() + 3 - 1);

        assert!(data.prune(0).is_ok());
        assert_eq!(data.chunks[0].start_offset, 1);
        assert_eq!(data.chunks[1].start_offset, 7);
        assert_eq!(data.next_index, POPULATION.len() + 3 - 2);

        assert!(data.prune(0).is_ok());
        assert_eq!(data.chunks[0].start_offset, 0);
        assert_eq!(data.chunks[1].start_offset, 6);
        assert_eq!(data.next_index, POPULATION.len() + 3 - 3);

        assert!(data.prune(0).is_ok());
        assert_eq!(data.chunks[0].start_offset, 0);
        assert_eq!(data.chunks[0].data.as_slice(), &[2, 3]);
        assert_eq!(data.chunks[1].start_offset, 5);
        assert_eq!(data.next_index, POPULATION.len() + 3 - 4);
    }

    #[test]
    fn first_last() {
        let mut data = ChunkedData::default();
        test_populate(&mut data);

        assert_eq!(data.first(), Some(&1));
        assert_eq!(data.last(), Some(&10));
    }

    #[test]
    fn iter() {
        let mut data = ChunkedData::default();
        test_populate(&mut data);

        assert_eq!(
            data.into_owned_iter().collect::<Vec<_>>(),
            POPULATION.iter().filter_map(|v| *v).collect::<Vec<_>>(),
        );
    }

    #[test]
    fn reverse_iter() {
        let mut data = ChunkedData::default();
        test_populate(&mut data);

        assert_eq!(
            data.into_owned_iter().rev().collect::<Vec<_>>(),
            POPULATION
                .iter()
                .filter_map(|v| *v)
                .rev()
                .collect::<Vec<_>>(),
        );
    }

    #[test]
    fn iterator_len_tracks_remaining_items() {
        let mut data = ChunkedData::default();
        data.push(1);
        data.push(2);
        data.push(3);

        let mut iter = data.iter();
        assert_eq!(iter.len(), 3);
        assert_eq!(iter.next(), Some(&1));
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.next_back(), Some(&3));
        assert_eq!(iter.len(), 1);
        assert_eq!(iter.next(), Some(&2));
        assert_eq!(iter.len(), 0);
        assert_eq!(iter.next(), None);
        assert_eq!(iter.len(), 0);
    }

    #[track_caller]
    fn base_slice_test(
        data: &ChunkedData<u32>, base_slice: &[u32], expected: &[(u32, u32)],
        base_slice_index: usize, expected_slice_index: usize,
    ) {
        let base_slice = &base_slice[0..base_slice_index];

        assert_eq!(
            data.iter_along_base(base_slice).len(),
            expected_slice_index,
            "the returned size of the iterator should match"
        );
        assert_eq!(
            data.iter_along_base(base_slice)
                .map(|(a, b)| (*a, *b))
                .collect::<Vec<_>>(),
            expected[0..expected_slice_index],
            "the actual generated values should match"
        );
    }

    #[test]
    fn base_slice_simple() {
        let mut data = ChunkedData::default();
        data.push(1);
        data.push(2);
        data.push(3);

        let base_slice = [1, 2, 3, 4, 5];
        let expected = [(1, 1), (2, 2), (3, 3)];

        // Test with a larger base slice
        base_slice_test(&data, &base_slice, &expected, 5, 3);

        // Test with an exact base slice
        base_slice_test(&data, &base_slice, &expected, 3, 3);

        // Test with a smaller base slice
        base_slice_test(&data, &base_slice, &expected, 2, 2);
        base_slice_test(&data, &base_slice, &expected, 1, 1);
        base_slice_test(&data, &base_slice, &expected, 0, 0);
    }

    #[test]
    fn base_slice_chunked() {
        let mut data = ChunkedData::default();
        data.push(1);
        data.push(2);
        data.push(3);
        data.skip_n(3);
        data.push(7);
        data.push(8);
        data.push(9);

        let base_slice = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let expected = [(1, 1), (2, 2), (3, 3), (7, 7), (8, 8), (9, 9)];

        // Test with a larger base slice
        base_slice_test(&data, &base_slice, &expected, 10, 6);

        // Test with an exact base slice
        base_slice_test(&data, &base_slice, &expected, 9, 6);

        // Test with a smaller base slice
        base_slice_test(&data, &base_slice, &expected, 8, 5);
        base_slice_test(&data, &base_slice, &expected, 7, 4);
        base_slice_test(&data, &base_slice, &expected, 6, 3);
        base_slice_test(&data, &base_slice, &expected, 5, 3);
        base_slice_test(&data, &base_slice, &expected, 4, 3);
        base_slice_test(&data, &base_slice, &expected, 3, 3);
        base_slice_test(&data, &base_slice, &expected, 2, 2);
        base_slice_test(&data, &base_slice, &expected, 1, 1);
        base_slice_test(&data, &base_slice, &expected, 0, 0);
    }
}
