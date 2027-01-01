//! Request-local planner control. No thread-local state or retained callback.
//! Every tick denotes one actually executed, counted operation. Callers flush
//! before publishing a result; dropping an interrupted plan publishes nothing.

use formualizer_common::ExcelError;

pub(crate) struct PlanControl<F> {
    total: u64,
    pending: u64,
    checkpoint: F,
}

impl<F: FnMut(u64) -> Result<(), ExcelError>> PlanControl<F> {
    /// Check cancellation before any planning allocation.
    pub fn new(checkpoint: F) -> Result<Self, ExcelError> {
        let mut control = Self {
            total: 0,
            pending: 0,
            checkpoint,
        };
        control.flush()?;
        Ok(control)
    }

    pub fn until_checkpoint(&self) -> u64 {
        4096 - self.pending
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn tick(&mut self) -> Result<(), ExcelError> {
        self.total += 1;
        self.pending += 1;
        if self.pending == 4096 {
            self.flush()?;
        }
        Ok(())
    }

    /// For bounded fixed-size operations such as histogram initialization.
    /// Split even a crossing batch so no callback delta can exceed 4096.
    pub fn charge(&mut self, mut units: u64) -> Result<(), ExcelError> {
        while units != 0 {
            let batch = units.min(self.until_checkpoint());
            self.total += batch;
            self.pending += batch;
            units -= batch;
            if self.pending == 4096 {
                self.flush()?;
            }
        }
        Ok(())
    }

    /// In-place heap sort polls each comparison and needs no scratch buffer.
    /// Equal keys need no stable ordering; cancellation stops at the first error.
    pub fn sort_unstable_by_key<T, K: Ord>(
        &mut self,
        values: &mut [T],
        mut key: impl FnMut(&T) -> K,
    ) -> Result<(), ExcelError> {
        let mut sift = |values: &mut [T], mut root: usize| -> Result<(), ExcelError> {
            while root < values.len() / 2 {
                let mut child = 2 * root + 1;
                if child + 1 < values.len() {
                    self.tick()?;
                    if key(&values[child]) < key(&values[child + 1]) {
                        child += 1;
                    }
                }
                self.tick()?;
                if key(&values[root]) >= key(&values[child]) {
                    break;
                }
                values.swap(root, child);
                root = child;
            }
            Ok(())
        };
        for root in (0..values.len() / 2).rev() {
            sift(values, root)?;
        }
        for end in (1..values.len()).rev() {
            values.swap(0, end);
            sift(&mut values[..end], 0)?;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), ExcelError> {
        (self.checkpoint)(self.pending)?;
        self.pending = 0;
        Ok(())
    }
}
