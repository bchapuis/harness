//! E10 (spec §12): a call or a facet accessor an entity does not declare does
//! not compile, a property no runtime test can express.

#[test]
fn invalid_entity_calls_do_not_compile() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/unhandled_entity_ask.rs");
    t.compile_fail("tests/compile_fail/kv_without_facet.rs");
    #[cfg(feature = "sql")]
    t.compile_fail("tests/compile_fail/sql_without_facet.rs");
}
