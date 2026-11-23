// use crate::storage::roaring::ColorsStorage;
use crate::bucket_colors::ColorRun;
use crate::color_assigner::ColorRemap;
use crate::storage::ColorsSerializerTrait;
use crate::storage::serializer::ColorsSerializer;
use config::ColorIndexType;
use dashmap::DashMap;
use hashes::dummy_hasher::DummyHasherBuilder;
use rand::{RngCore, thread_rng};
use siphasher::sip128::{Hasher128, SipHasher13};
use std::cell::RefCell;
use std::hash::Hash;
use std::mem::ManuallyDrop;
use std::path::Path;

pub struct ColorsMemMapWriter<C: ColorsSerializerTrait> {
    colors: DashMap<u128, ColorIndexType, DummyHasherBuilder>,
    colors_storage: ManuallyDrop<ColorsSerializer<C>>,
    hash_keys: (u64, u64),
    /// Where the colors of the sets go in the colormap, if not where they are.
    remap: Option<ColorRemap>,
}

thread_local! {
    /// The runs of a set remapped, as it is written.
    static REMAPPED_RUNS: RefCell<Vec<ColorRun>> = const { RefCell::new(Vec::new()) };
}

impl<C: ColorsSerializerTrait> ColorsMemMapWriter<C> {
    /// The colormap of the colors `color_names` name, in `file`. With a `remap`, the sets given
    /// to [`Self::get_id`] are of the colors before it, and are written remapped: `color_names`
    /// names the colors after it.
    pub fn new(
        file: impl AsRef<Path>,
        color_names: &[String],
        remap: Option<ColorRemap>,
        threads_count: usize,
        print_stats: bool,
    ) -> anyhow::Result<Self> {
        let mut rng = thread_rng();
        Ok(Self {
            colors: DashMap::with_hasher_and_shard_amount(
                DummyHasherBuilder,
                // Increase the number of shards to decrease stall while inserting new colors
                (rayon::current_num_threads() * 8).next_power_of_two(),
            ),
            colors_storage: ManuallyDrop::new(ColorsSerializer::new(
                file,
                color_names,
                threads_count,
                print_stats,
            )?),
            hash_keys: (rng.next_u64(), rng.next_u64()),
            remap,
        })
    }

    /// Hashes the canonical run list rather than the colors it stands for.
    ///
    /// The keys are drawn per process and never written anywhere, so what is fed
    /// to the hash is free to change; what is not free to change is that one set
    /// has exactly one spelling, or the same set would get two ids. Coalescing
    /// in [`crate::bucket_colors::canonicalize`] is what guarantees it, and every
    /// caller goes through it before looking up an id.
    fn hash_colors(&self, colors: &[ColorRun]) -> u128 {
        let mut hasher = SipHasher13::new_with_keys(self.hash_keys.0, self.hash_keys.1);
        colors.hash(&mut hasher);
        hasher.finish128().as_u128()
    }

    /// The id of the set of `colors`, in canonical form, written to the colormap the first time.
    /// Sets are told apart before any remap, as a remap moves the colors of different sets to
    /// different ones: a set is remapped only when it is written.
    #[inline(always)]
    pub fn get_id(&self, colors: &[ColorRun]) -> ColorIndexType {
        let hash = self.hash_colors(colors);

        match self.colors.entry(hash) {
            dashmap::Entry::Occupied(occupied_entry) => *occupied_entry.get(),
            dashmap::Entry::Vacant(vacant_entry) => {
                let color = match &self.remap {
                    Some(remap) => REMAPPED_RUNS.with_borrow_mut(|runs| {
                        self.colors_storage
                            .serialize_colors(remap.map_runs(colors, runs))
                    }),
                    None => self.colors_storage.serialize_colors(colors),
                };
                vacant_entry.insert(color);
                color
            }
        }
    }
}

impl<C: ColorsSerializerTrait> Drop for ColorsMemMapWriter<C> {
    fn drop(&mut self) {
        unsafe { ManuallyDrop::take(&mut self.colors_storage).finalize() };
    }
}

#[cfg(test)]
#[path = "../../../dev/colors/colors_memmap_writer/tests.rs"]
mod tests;
