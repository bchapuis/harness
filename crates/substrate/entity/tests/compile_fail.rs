//! E10 (entity §10): a call or a facet accessor an entity does not declare does
//! not compile, and neither does a facet accessor in a hook (entity-facets §3.2)
//! nor a watch or an alarm that nothing handles (entity §3.1): properties no
//! runtime test can express.

#[test]
fn invalid_entity_calls_do_not_compile() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/unhandled_entity_ask.rs");
    t.compile_fail("tests/compile_fail/kv_without_facet.rs");
    t.compile_fail("tests/compile_fail/hook_stages_a_write.rs");
    t.compile_fail("tests/compile_fail/watch_without_terminated.rs");
    t.compile_fail("tests/compile_fail/alarm_without_handler.rs");
    #[cfg(feature = "sql")]
    t.compile_fail("tests/compile_fail/sql_without_facet.rs");
}
