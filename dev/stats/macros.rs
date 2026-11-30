use super::StatId;

#[macro_export]
macro_rules! stats {
    (stats.assembler.$name:ident = $($items:tt)*) => {
        {
            use $crate::generate_stat_id;
            let value = $($items)*;
            $crate::stats::with_shard(|stats| stats.assembler.$name = value);
        }
    };
    (stats.$name:ident = $($items:tt)*) => {
        {
            use $crate::generate_stat_id;
            let value = ($($items)*);
            $crate::stats::with_shard(|stats| stats.$name = value);
        }
    };
    (stats.$name:ident.$($items:tt)*) => {
        {
            use $crate::generate_stat_id;
            $crate::stats::with_shard(|stats| { stats.$name.$($items)*; });
        }
    };
    (let stats.start_time = $($items:tt)*) => {
        $crate::stats::set_start_time($($items)*)
    };
    ($($items:tt)*) => {
        $($items)*
    };
}

pub fn generate_stat_id() -> StatId {
    use std::sync::atomic::{AtomicU64, Ordering};
    static BLOCK_ID: AtomicU64 = AtomicU64::new(1);
    StatId(BLOCK_ID.fetch_add(1, Ordering::SeqCst))
}

#[macro_export]
macro_rules! generate_stat_id {
    () => {
        $crate::stats::macros::generate_stat_id()
    };
}

#[macro_export]
macro_rules! get_stat_opt {
    (stats.start_time) => {
        $crate::stats::start_time()
    };
}
