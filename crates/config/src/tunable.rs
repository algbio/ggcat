//! Settings that a development build can override from the environment.
//!
//! Each entry of a [`tunables!`] block is a constant in a normal build. With the `tunables`
//! feature, it is read from `GGCAT_<NAME>` once per process instead. Call sites read both forms
//! the same way, as `*config::NAME`, so production code never holds an environment read: a
//! leftover variable cannot change a production run.

use std::ops::Deref;
use std::sync::OnceLock;

/// A setting that is a compile-time constant in a normal build. `*X` gives its value.
#[repr(transparent)]
pub struct Tunable<T>(T);

impl<T> Tunable<T> {
    pub const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for Tunable<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        &self.0
    }
}

/// Declares settings that are constants in a normal build and environment overrides in a
/// `tunables` build. Each entry is doc comments, then optionally `#[min = v]`, `#[max = v]` and
/// `#[env = "NAME"]`, in this order, then `pub const NAME: Type = value;`. The variable is
/// `GGCAT_NAME` unless `#[env]` names another one.
macro_rules! tunables {
    (
        $(
            $(#[doc = $doc:expr])*
            $(#[min = $min:expr])?
            $(#[max = $max:expr])?
            $(#[env = $env:literal])?
            pub const $name:ident : $ty:ty = $value:expr;
        )*
    ) => {
        $(
            $(#[doc = $doc])*
            #[cfg(not(feature = "tunables"))]
            pub const $name: $crate::Tunable<$ty> = $crate::Tunable::new($value);

            $(#[doc = $doc])*
            #[cfg(feature = "tunables")]
            pub static $name: ::std::sync::LazyLock<$ty> = ::std::sync::LazyLock::new(|| {
                $crate::tunables_env::read::<$ty>(
                    tunables!(@env $name $(, $env)?),
                    $value,
                    tunables!(@opt $($min)?),
                    tunables!(@opt $($max)?),
                )
            });
        )*

        /// The environment variable of every tunable.
        pub const TUNABLE_NAMES: &[&str] = &[$(tunables!(@env $name $(, $env)?)),*];

        /// Reads every tunable, so that a bad value stops the process at startup.
        #[cfg(feature = "tunables")]
        pub(crate) fn force_all() {
            $(let _ = *$name;)*
        }
    };
    (@env $name:ident) => { concat!("GGCAT_", stringify!($name)) };
    (@env $name:ident, $env:literal) => { $env };
    (@opt) => { None };
    (@opt $value:expr) => { Some($value) };
}

/// What [`init_tunables`] found, for the caller to log.
pub struct TunablesReport {
    /// `"default"` or `"tunables"`: whether this binary can read tunables from the environment.
    pub mode: &'static str,
    /// Variable, value and default of each overridden tunable.
    pub overridden: Vec<(String, String, String)>,
    /// Tunable variables that are set but ignored, because this is not a `tunables` build.
    pub ignored: Vec<String>,
    /// `GGCAT_*` variables that name no tunable, likely misspelled. Variables of tests use the
    /// reserved `GGCAT_TEST_` prefix and are not listed.
    pub unknown: Vec<String>,
}

/// Checks the tunables once per process. In a `tunables` build it reads them all, so that a bad
/// value stops the process here. In both builds it lists the `GGCAT_*` variables that name no
/// tunable. Later calls return an empty report.
pub fn init_tunables() -> TunablesReport {
    const MODE: &str = if cfg!(feature = "tunables") {
        "tunables"
    } else {
        "default"
    };
    static ONCE: OnceLock<()> = OnceLock::new();
    let mut first = false;
    ONCE.get_or_init(|| first = true);
    let mut report = TunablesReport {
        mode: MODE,
        overridden: Vec::new(),
        ignored: Vec::new(),
        unknown: Vec::new(),
    };
    if !first {
        return report;
    }

    report.unknown = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .filter(|name| name.starts_with("GGCAT_") && !name.starts_with("GGCAT_TEST_"))
        .filter(|name| !crate::TUNABLE_NAMES.contains(&name.as_str()))
        .collect();

    #[cfg(not(feature = "tunables"))]
    {
        report.ignored = crate::TUNABLE_NAMES
            .iter()
            .filter(|name| std::env::var_os(name).is_some())
            .map(|name| name.to_string())
            .collect();
    }

    #[cfg(feature = "tunables")]
    {
        crate::force_all();
        crate::check_tunables();
        report.overridden = crate::tunables_env::take_overrides();
    }

    report
}
