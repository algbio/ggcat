use crate::cn_nthash::CanonicalNtHashIteratorFactory;
use crate::tests::test_hash_function;

#[test]
fn cn_nthash_test() {
    test_hash_function::<CanonicalNtHashIteratorFactory>(&(32..512).collect::<Vec<_>>(), true);
}
