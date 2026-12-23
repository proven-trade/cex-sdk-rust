//! Unsupported capabilities must be compile errors.

#[test]
fn unsupported_capabilities_do_not_compile() {
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
