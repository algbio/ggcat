use super::*;

#[test]
fn integers() {
    assert_eq!(<u64 as TunableValue>::parse("4096"), Ok(4096));
    assert_eq!(<u64 as TunableValue>::parse("always"), Ok(u64::MAX));
    assert_eq!(<u8 as TunableValue>::parse("255"), Ok(255));
    assert!(<u8 as TunableValue>::parse("256").is_err());
    assert!(<u64 as TunableValue>::parse("").is_err());
    assert!(<u64 as TunableValue>::parse("-1").is_err());
    assert!(<u64 as TunableValue>::parse("+1").is_err());
    assert!(<u64 as TunableValue>::parse("1e3").is_err());
    assert!(<usize as TunableValue>::parse(" 1").is_err());
}

#[test]
fn floats_and_bools() {
    assert_eq!(<f64 as TunableValue>::parse("8.5"), Ok(8.5));
    assert!(<f64 as TunableValue>::parse("eight").is_err());
    assert_eq!(<bool as TunableValue>::parse("1"), Ok(true));
    assert_eq!(<bool as TunableValue>::parse("false"), Ok(false));
    assert!(<bool as TunableValue>::parse("yes").is_err());
}

#[test]
fn memory_sizes() {
    let parse = |text| <MemoryDataSize as TunableValue>::parse(text).map(|size| size.as_bytes());
    assert_eq!(parse("4096"), Ok(4096));
    assert_eq!(parse("4KiB"), Ok(4096));
    assert_eq!(parse("2MiB"), Ok(2 << 20));
    assert_eq!(parse("1GiB"), Ok(1 << 30));
    assert!(parse("4 KiB").is_err());
    assert!(parse("4KB").is_err());
    assert!(parse("KiB").is_err());
}

#[test]
fn durations() {
    assert_eq!(
        <Duration as TunableValue>::parse("10"),
        Ok(Duration::from_secs(10))
    );
    assert_eq!(
        <Duration as TunableValue>::parse("0.5"),
        Ok(Duration::from_millis(500))
    );
    assert!(<Duration as TunableValue>::parse("-1").is_err());
}

// Each test below uses its own variable name, so the tests can run in parallel.

#[test]
fn read_unset_gives_default() {
    assert_eq!(read::<u64>("GGCAT_TEST_TUNABLE_UNSET", 7, Some(1), None), 7);
}

#[test]
fn read_set_value_is_recorded() {
    unsafe { std::env::set_var("GGCAT_TEST_TUNABLE_SET", "12") };
    assert_eq!(
        read::<u64>("GGCAT_TEST_TUNABLE_SET", 7, Some(1), Some(16)),
        12
    );
    let overrides = take_overrides();
    assert!(overrides.contains(&(
        "GGCAT_TEST_TUNABLE_SET".to_string(),
        "12".to_string(),
        "7".to_string()
    )));
}

#[test]
#[should_panic(expected = "out of range")]
fn read_rejects_above_max() {
    unsafe { std::env::set_var("GGCAT_TEST_TUNABLE_MAX", "20") };
    read::<usize>("GGCAT_TEST_TUNABLE_MAX", 13, Some(1), Some(16));
}

#[test]
#[should_panic(expected = "out of range")]
fn read_rejects_below_min() {
    unsafe { std::env::set_var("GGCAT_TEST_TUNABLE_MIN", "0") };
    read::<u64>("GGCAT_TEST_TUNABLE_MIN", 8, Some(1), None);
}

#[test]
#[should_panic(expected = "not a decimal integer")]
fn read_rejects_bad_text() {
    unsafe { std::env::set_var("GGCAT_TEST_TUNABLE_TEXT", "lots") };
    read::<u64>("GGCAT_TEST_TUNABLE_TEXT", 8, None, None);
}
