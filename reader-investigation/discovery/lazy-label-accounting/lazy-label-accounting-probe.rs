use std::any::Any;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;

use datatypes::error::{InvalidSeriesSnafu, Result};

/// A label with shared UTF-8 name and value strings.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub struct Label {
    /// Label name.
    pub name: Arc<str>,
    /// Label value.
    pub value: Arc<str>,
}

/// The PromQL-visible labels of one series: an optional metric name (`__name__`)
/// plus its name-sorted ordinary labels.
///
/// The metric name is only the `__name__` value (see [`Self::name`]); this type is
/// the whole label set a PromQL series shows. It is neither a canonical
/// matching/grouping identity nor a storage identity (read key / primary key).
#[derive(Clone, Debug)]
pub struct SeriesLabels {
    name: Option<Arc<str>>,
    tags: LabelStorage,
}

impl serde::Serialize for SeriesLabels {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        (&self.name, self.tags()).serialize(serializer)
    }
}
impl<'de> serde::Deserialize<'de> for SeriesLabels {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let (name, tags): (Option<Arc<str>>, Vec<Label>) =
            serde::Deserialize::deserialize(deserializer)?;
        Self::try_new(name, tags).map_err(serde::de::Error::custom)
    }
}

/// Shared, bounded series metadata and the owner of its memory reservation.
/// Columns map logical label names to UTF-8 arrays; null labels are absent.
pub struct SeriesLabelBatch {
    batch: RecordBatch,
    columns: Vec<(Arc<str>, usize)>,
    _owner: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for SeriesLabelBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesLabelBatch")
            .field("rows", &self.batch.num_rows())
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

impl SeriesLabelBatch {
    /// Validates mappings once. The owner must account for the retained backing buffers.
    pub fn try_new(
        batch: RecordBatch,
        mut columns: Vec<(Arc<str>, usize)>,
        owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        columns.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if columns.iter().any(|(name, index)| {
            name.as_ref() == "__name__"
                || batch
                    .columns()
                    .get(*index)
                    .is_none_or(|a| !a.as_any().is::<StringArray>())
        }) || columns.windows(2).any(|p| p[0].0 == p[1].0)
        {
            return invalid_series("invalid batch label mapping");
        }
        Ok(Self {
            batch,
            columns,
            _owner: owner,
        })
    }

    /// Estimates retained buffers and one row view per batch row, including lazy
    /// owned-label materialization. Shared buffers are conservatively counted per
    /// array. Additional independent views of a row need their own reservation.
    /// This is a reservation estimate, not an allocator-exact accounting contract.
    pub fn estimated_size(&self) -> usize {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let row_views = self
            .batch
            .num_rows()
            .saturating_mul(std::mem::size_of::<BatchLabels>() + arc_header);
        let mut bytes = self
            .batch
            .get_array_memory_size()
            .saturating_add(std::mem::size_of::<Self>() + arc_header)
            .saturating_add(
                self.columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(Arc<str>, usize)>()),
            )
            .saturating_add(row_views);
        for (name, column) in &self.columns {
            bytes = bytes.saturating_add(name.len() + arc_header);
            for row in 0..self.batch.num_rows() {
                if let Some(value) = self.value(*column, row) {
                    // Vec-to-Arc conversion may temporarily retain both label arrays.
                    bytes = bytes
                        .saturating_add(2 * std::mem::size_of::<Label>())
                        .saturating_add(value.len())
                        .saturating_add(arc_header + std::mem::align_of::<usize>());
                }
            }
        }
        bytes.saturating_add(self.batch.num_rows().saturating_mul(arc_header))
    }

    fn value(&self, column: usize, row: usize) -> Option<&str> {
        let strings = self
            .batch
            .column(column)
            .as_any()
            .downcast_ref::<StringArray>()?;
        (!strings.is_null(row)).then(|| strings.value(row))
    }
}

#[derive(Clone, Debug)]
enum LabelStorage {
    Owned(Arc<[Label]>),
    Batch(Arc<BatchLabels>),
}

#[derive(Debug)]
struct BatchLabels {
    batch: Arc<SeriesLabelBatch>,
    row: usize,
    // Existing consumers requesting owned labels share one lazy materialization.
    materialized: OnceLock<Arc<[Label]>>,
}

impl PartialEq for SeriesLabels {
    fn eq(&self, other: &Self) -> bool {
        if self.name != other.name {
            return false;
        }
        if let (LabelStorage::Batch(a), LabelStorage::Batch(b)) = (&self.tags, &other.tags)
            && Arc::ptr_eq(a, b)
        {
            return true;
        }
        self.tags() == other.tags()
    }
}
impl Eq for SeriesLabels {}

impl std::hash::Hash for SeriesLabels {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.name, state);
        std::hash::Hash::hash(self.tags(), state);
    }
}

impl SeriesLabels {
    /// Creates a metric name, sorting labels and rejecting duplicates or `__name__` tags.
    pub fn try_new(name: Option<Arc<str>>, mut tags: Vec<Label>) -> Result<Self> {
        tags.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if tags.iter().any(|tag| tag.name.as_ref() == "__name__") {
            return invalid_series("__name__ must be stored as the metric name");
        }
        if tags.windows(2).any(|pair| pair[0].name == pair[1].name) {
            return invalid_series("duplicate label name");
        }
        Ok(Self {
            name,
            tags: LabelStorage::Owned(tags.into()),
        })
    }

    /// Returns the metric name, if present.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Returns ordinary labels sorted by name.
    pub fn tags(&self) -> &[Label] {
        match &self.tags {
            LabelStorage::Owned(tags) => tags,
            LabelStorage::Batch(labels) => labels.materialized.get_or_init(|| {
                labels
                    .batch
                    .columns
                    .iter()
                    .filter_map(|(name, column)| {
                        labels.batch.value(*column, labels.row).map(|value| Label {
                            name: name.clone(),
                            value: Arc::from(value),
                        })
                    })
                    .collect::<Vec<_>>()
                    .into()
            }),
        }
    }

    /// Estimates ordinary label text and per-label overhead from the current storage.
    pub fn tag_bytes(&self, per_label: usize) -> usize {
        let add_label = |bytes: usize, name: &str, value: &str| {
            bytes
                .saturating_add(per_label)
                .saturating_add(name.len())
                .saturating_add(value.len())
        };
        let add_owned = |tags: &[Label]| {
            tags.iter()
                .fold(0, |bytes, tag| add_label(bytes, &tag.name, &tag.value))
        };
        match &self.tags {
            LabelStorage::Owned(tags) => add_owned(tags),
            LabelStorage::Batch(labels) => {
                if let Some(tags) = labels.materialized.get() {
                    return add_owned(tags);
                }
                labels
                    .batch
                    .columns
                    .iter()
                    .fold(0, |bytes, (name, column)| {
                        match labels.batch.value(*column, labels.row) {
                            Some(value) => add_label(bytes, name, value),
                            None => bytes,
                        }
                    })
            }
        }
    }

    /// Creates a shared row view without encoding keys or allocating owned label strings.
    pub fn from_batch(
        name: Option<Arc<str>>,
        batch: Arc<SeriesLabelBatch>,
        row: usize,
    ) -> Result<Self> {
        if row >= batch.batch.num_rows() {
            return invalid_series("series label row out of bounds");
        }
        Ok(Self {
            name,
            tags: LabelStorage::Batch(Arc::new(BatchLabels {
                batch,
                row,
                materialized: OnceLock::new(),
            })),
        })
    }

    /// Returns a label value, distinguishing absence from an empty value.
    pub fn get(&self, label: &str) -> Option<&str> {
        if label == "__name__" {
            self.name()
        } else if let LabelStorage::Batch(labels) = &self.tags {
            let i = labels
                .batch
                .columns
                .binary_search_by(|(name, _)| name.as_ref().cmp(label))
                .ok()?;
            labels.batch.value(labels.batch.columns[i].1, labels.row)
        } else {
            self.tags()
                .binary_search_by(|tag| tag.name.as_ref().cmp(label))
                .ok()
                .map(|index| self.tags()[index].value.as_ref())
        }
    }

    /// Sets the metric name or an ordinary label, preserving other shared labels.
    pub fn set(&mut self, label: &str, value: Arc<str>) -> Result<()> {
        if label == "__name__" {
            self.name = Some(value);
            return Ok(());
        }
        match self
            .tags()
            .binary_search_by(|tag| tag.name.as_ref().cmp(label))
        {
            Ok(index) => {
                let mut tags = self.tags().to_vec();
                tags[index].value = value;
                self.tags = LabelStorage::Owned(tags.into());
            }
            Err(index) => {
                let mut tags = self.tags().to_vec();
                tags.insert(
                    index,
                    Label {
                        name: Arc::from(label),
                        value,
                    },
                );
                self.tags = LabelStorage::Owned(tags.into());
            }
        }
        Ok(())
    }

    /// Removes a label or clears the metric name.
    pub fn remove(&mut self, label: &str) {
        if label == "__name__" {
            self.name = None;
        } else if let Ok(index) = self
            .tags()
            .binary_search_by(|tag| tag.name.as_ref().cmp(label))
        {
            let mut tags = self.tags().to_vec();
            tags.remove(index);
            self.tags = LabelStorage::Owned(tags.into());
        }
    }

    /// Keeps only the named labels and metric name.
    pub fn keep_only(&mut self, labels: &[&str]) {
        if !labels.contains(&"__name__") {
            self.name = None;
        }
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        if kept.len() != self.tags().len() {
            self.tags = LabelStorage::Owned(kept.into());
        }
    }

    /// Removes the selected labels and metric name.
    pub fn remove_all(&mut self, labels: &[&str]) {
        if labels.contains(&"__name__") {
            self.name = None;
        }
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| !labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        if kept.len() != self.tags().len() {
            self.tags = LabelStorage::Owned(kept.into());
        }
    }
}

fn invalid_series<T>(reason: &str) -> Result<T> {
    InvalidSeriesSnafu {
        reason: reason.to_string(),
    }
    .fail()
}

fn main() {
    use arrow::array::ArrayRef;
    use std::{hint::black_box, time::Instant};

    const ROWS: usize = 4096;
    const ROUNDS: usize = 24;
    let overhead = std::mem::size_of::<Label>();
    for count in [6, 12, 18] {
        let names: Vec<_> = (0..count).map(|column| format!("tag_{column:02}")).collect();
        let arrays = names.iter().enumerate().map(|(column, name)| {
            let array = StringArray::from_iter((0..ROWS).map(|row| {
                if (row + column) % 11 == 0 {
                    None
                } else if (row + column) % 13 == 0 {
                    Some(String::new())
                } else {
                    Some(format!("label-{column}-{row:05}"))
                }
            }));
            (name.clone(), Arc::new(array) as ArrayRef)
        });
        let arrow = RecordBatch::try_from_iter(arrays).unwrap();
        let columns = names.iter().enumerate().map(|(i, name)| (Arc::from(name.as_str()), i)).collect();
        let batch = Arc::new(SeriesLabelBatch::try_new(arrow, columns, Arc::new(())).unwrap());
        let fresh = || (0..ROWS).map(|row| SeriesLabels::from_batch(None, batch.clone(), row).unwrap()).collect::<Vec<_>>();
        let baseline = |labels: &SeriesLabels| {
            let tags = labels.tags();
            std::mem::size_of_val(tags) + tags.iter().map(|tag| tag.name.len() + tag.value.len()).sum::<usize>()
        };
        for labels in fresh() {
            let expected = labels.tag_bytes(overhead);
            let LabelStorage::Batch(view) = &labels.tags else { unreachable!() };
            assert!(view.materialized.get().is_none());
            assert_eq!(baseline(&labels), expected);
            assert_eq!(labels.tag_bytes(overhead), expected);
        }
        for reads in [1, 2, 4] {
            let mut samples = [Vec::new(), Vec::new()];
            for round in 0..ROUNDS {
                for arm in [round % 2, 1 - round % 2] {
                    let labels = fresh();
                    let start = Instant::now();
                    for _ in 0..reads {
                        for label in black_box(&labels) {
                            black_box(if arm == 0 { baseline(label) } else { label.tag_bytes(overhead) });
                        }
                    }
                    samples[arm].push(start.elapsed().as_nanos() as f64 / ROWS as f64);
                }
            }
            for arm in &mut samples { arm.sort_by(f64::total_cmp); }
            println!("{count} tags, {reads} sizing calls per row: {:.1} -> {:.1} ns per row",
                samples[0][ROUNDS / 2], samples[1][ROUNDS / 2]);
        }
    }
}
