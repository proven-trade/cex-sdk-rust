//! What a venue lacks must be a compile error.

#[test]
fn unsupported_capabilities_do_not_compile() {
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
