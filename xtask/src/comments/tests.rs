use std::collections::{HashMap, HashSet};

use super::rust_scope::{PublicLibScope, compute_public_lib_files};
use super::{Lang, check_source, check_source_with_visibility};

#[test]
fn rejects_untagged_inline_block_and_private_doc_comments() {
    let src = r#"
// plain narration
fn foo() {
    let x = 1; // trailing note
    /* block comment */
    let _ = x;
}
/// private doc comment in binary crate
fn bar() {}
"#;
    let v = check_source("crates/kat-daemon/src/foo.rs", Lang::Rust, src);
    assert_eq!(v.len(), 4, "got: {v:#?}");
    assert_eq!(v[0].line, 2);
    assert_eq!(v[1].line, 4);
    assert_eq!(v[2].line, 5);
    assert_eq!(v[3].line, 8);
}

#[test]
fn allows_tagged_blocks_clap_docs_public_lib_docs_and_directives() {
    let daemon = r#"
// EXTERNAL: macOS XNU ignores MSG_DONTWAIT on AF_UNIX SOCK_STREAM.
// Continuation line stays part of the EXTERNAL block.
#[derive(clap::Args)]
struct RunArgs {
    /// Compiled into --help output.
    verbose: bool,
}
// SAFETY: pointer is non-null and initialized.
unsafe fn ok() {}
"#;
    let v = check_source("crates/kat-daemon/src/run.rs", Lang::Rust, daemon);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");

    let lib = "/// Public API doc.\npub fn api() {}\n";
    let v = check_source("crates/kat-proto/src/lib.rs", Lang::Rust, lib);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");

    let pkg = "// swift-tools-version:6.0\nimport PackageDescription\n";
    let v = check_source("app/Package.swift", Lang::Swift, pkg);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");
}

#[test]
fn rejects_empty_tag_stubs_even_after_allowed_comment_and_directive() {
    let src = "// EXTERNAL:\n// SAFETY:   \n";
    let v = check_source("crates/kat-init/src/foo.rs", Lang::Rust, src);
    assert_eq!(v.len(), 2, "got: {v:#?}");

    let chained = "// EXTERNAL: real rule.\n// SAFETY:\n";
    let v = check_source("crates/kat-init/src/foo.rs", Lang::Rust, chained);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 2);

    let after_directive = "// swift-tools-version:6.0\n// stray comment\n";
    let v = check_source("app/Package.swift", Lang::Swift, after_directive);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 2);
}

#[test]
fn requires_real_top_of_file_license_header() {
    let ok = "// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.\nimport Foundation\n";
    assert!(check_source("app/Sources/KatamaranApp/A.swift", Lang::Swift, ok).is_empty());

    let fake_after_code = "import Foundation\n// TODO: check Apache-2.0 stuff\n";
    let v = check_source(
        "app/Sources/KatamaranApp/A.swift",
        Lang::Swift,
        fake_after_code,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");

    let fake_top_todo = "// TODO: fix Apache-2.0 license\nimport Foundation\n";
    let v = check_source(
        "app/Sources/KatamaranApp/A.swift",
        Lang::Swift,
        fake_top_todo,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
}

#[test]
fn rejects_ordinary_c_block_comments_and_handles_c_line_splicing() {
    let src = "/* ordinary comment */\nint x = 0;\n";
    let v = check_source("crates/kat-term/src/helper.c", Lang::C, src);
    assert_eq!(v.len(), 1, "got: {v:#?}");

    let v = check_source("crates/kat-term/include/kat_term.h", Lang::C, src);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");

    let spliced = "/\\\n/ spliced comment\nint y = 1;\n";
    let v = check_source("crates/kat-term/src/helper.c", Lang::C, spliced);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);

    let spliced_block = "/\\\n* spliced block *\\\n/\nint z = 2;\n";
    let v = check_source("crates/kat-term/src/helper.c", Lang::C, spliced_block);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);
}

#[test]
fn checks_cross_file_module_visibility_for_public_lib_crates() {
    let mut sources = HashMap::new();
    sources.insert(
        "crates/kat-vmm/src/lib.rs".into(),
        "pub mod public_mod;\nmod private_mod;\nmod reexported_mod;\npub use reexported_mod::Item;\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/public_mod.rs".into(),
        "pub fn a() {}\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/private_mod.rs".into(),
        "/// hidden\npub fn b() {}\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/reexported_mod.rs".into(),
        "/// reexported\npub struct Item;\n".into(),
    );

    let pub_files = compute_public_lib_files(&sources);
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/lib.rs"),
        Some(&PublicLibScope::Full)
    );
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/public_mod.rs"),
        Some(&PublicLibScope::Full)
    );
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/reexported_mod.rs"),
        Some(&PublicLibScope::ReexportedItems(HashSet::from([
            "Item".to_string()
        ])))
    );
    assert!(!pub_files.contains_key("crates/kat-vmm/src/private_mod.rs"));
}

#[test]
fn handles_transitive_whole_module_and_cfg_test_module_exports() {
    let mut sources = HashMap::new();
    sources.insert(
        "crates/kat-vmm/src/lib.rs".into(),
        r#"mod a;
pub use a::Item;
mod whole;
pub use whole as public_whole;
mod self_reexport;
pub use self_reexport::{self};
#[cfg(test)]
pub mod test_helpers;
"#
        .into(),
    );
    sources.insert(
        "crates/kat-vmm/src/a/mod.rs".into(),
        "mod b;\npub use b::Item;\npub mod hidden_sub;\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/a/b.rs".into(),
        "/// Exported transitively.\npub struct Item;\n/// Not exported.\npub struct Secret;\n"
            .into(),
    );
    sources.insert(
        "crates/kat-vmm/src/a/hidden_sub.rs".into(),
        "pub struct Hidden;\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/whole.rs".into(),
        "//! Whole module re-exported.\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/self_reexport.rs".into(),
        "//! Self re-exported.\n".into(),
    );
    sources.insert(
        "crates/kat-vmm/src/test_helpers.rs".into(),
        "/// Test helper doc.\npub fn helper() {}\n".into(),
    );

    let pub_files = compute_public_lib_files(&sources);
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/a/b.rs"),
        Some(&PublicLibScope::ReexportedItems(HashSet::from([
            "Item".to_string()
        ])))
    );
    assert!(!pub_files.contains_key("crates/kat-vmm/src/a/hidden_sub.rs"));
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/whole.rs"),
        Some(&PublicLibScope::Full)
    );
    assert_eq!(
        pub_files.get("crates/kat-vmm/src/self_reexport.rs"),
        Some(&PublicLibScope::Full)
    );
    assert!(!pub_files.contains_key("crates/kat-vmm/src/test_helpers.rs"));
}

#[test]
fn rejects_private_and_binary_docs_in_public_lib_crates() {
    let src = r#"
/// Public API doc.
pub fn api() {
    let s = "{";
    /// Doc inside function body.
    pub fn nested() {}
}
/// Private helper doc.
fn helper() {}
/// Crate-only doc.
pub(crate) fn internal() {}
pub enum Mode {
    /// Public enum variant doc.
    Fast {
        /// Variant field doc.
        flag: bool,
    },
}
pub trait Runner {
    /// Trait item doc.
    fn run(&self) {
        /// Doc inside default trait method body.
        pub fn inner() {}
    }
}
mod private_mod {
    //! Inner doc in private module.
    /// Doc in private module.
    pub fn hidden() {}
}
#[cfg(test)]
mod tests {
    /// Test helper doc.
    pub fn test_helper() {}
}
"#;
    let v = check_source("crates/kat-proto/src/example.rs", Lang::Rust, src);
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![5, 8, 10, 22, 27, 28, 33], "got: {v:#?}");

    let bin_file = "/// Binary target doc.\npub fn main() {}\n";
    let v = check_source(
        "crates/kat-vmm/src/bin/katamaran-vm.rs",
        Lang::Rust,
        bin_file,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");

    let tests_file = "/// Doc in tests.rs.\npub fn helper() {}\n";
    let v = check_source(
        "crates/kat-vmm/src/fscache/tests.rs",
        Lang::Rust,
        tests_file,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
}

#[test]
fn handles_cfg_test_before_doc_and_comma_terminated_fields() {
    let src = r#"#[cfg(test)]
/// Must fail even in Full scope.
pub fn test_only() {}
pub struct Carrier {
    #[cfg(test)]
    pub test_field: u32,
}
/// Valid doc on following struct must not be hidden by prior cfg(test) field.
pub struct Next {
    /// Valid field doc.
    pub value: u32,
}
"#;
    let v = check_source("crates/kat-proto/src/example.rs", Lang::Rust, src);
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![2], "got: {v:#?}");
}

#[test]
fn allows_docs_in_reexported_inline_pub_mod_and_complex_impls() {
    let mut sources = HashMap::new();
    sources.insert(
        "crates/kat-nfs/src/lib.rs".into(),
        "mod proto;\npub use proto::{Exported, nfsstat};\n".into(),
    );
    let proto_src = r#"pub mod nfsstat {
    //! Allowed inner doc inside re-exported inline pub mod.
    /// Allowed const doc inside re-exported inline pub mod.
    pub const OK: u32 = 0;
}
pub struct Exported<F>(F);
pub struct Internal<F>(F);
unsafe impl<T> Exported<T> {
    /// Allowed doc on unsafe generic impl of Exported.
    pub fn a(&self) {}
}
impl<F: Fn() -> usize> Exported<F> {
    /// Allowed doc when generic bound contains arrow.
    pub fn b(&self) {}
}
impl<F: Fn() -> Exported<u8>> Internal<F> {
    /// Rejected doc on non-exported impl whose bound mentions Exported.
    pub fn c(&self) {}
}
"#;
    sources.insert("crates/kat-nfs/src/proto.rs".into(), proto_src.into());
    let pub_files = compute_public_lib_files(&sources);
    let v = check_source_with_visibility(
        "crates/kat-nfs/src/proto.rs",
        Lang::Rust,
        proto_src,
        pub_files.get("crates/kat-nfs/src/proto.rs"),
    );
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![17], "got: {v:#?}");
}

#[test]
fn recognizes_exact_clap_derives_and_ignores_brackets_in_attr_strings() {
    let src = r#"
/// Top-level CLI description.
#[derive(
    Debug,
    clap::Parser,
)]
struct Cli {
    /// Uses brackets and brace in attr strings.
    #[arg(value_name = "[HOST:]PORT", default_value = "}")]
    fmt: String,
    /// Second flag after bracketed string.
    flag: bool,
}
#[derive(MyParser)]
struct NotClap {
    /// Should be rejected because MyParser is not clap::Parser.
    x: u32,
}
"#;
    let v = check_source("crates/kat-daemon/src/cli.rs", Lang::Rust, src);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 16);
}

#[test]
fn tightens_clap_backward_scan_and_cfg_attr_derive_parsing() {
    let src = r#"/// Unrelated private doc above array constant must fail.
const ITEMS: [&str; 1] = [
    "a",
];
#[derive(clap::Parser)]
struct Cli {
    /// Allowed flag doc.
    flag: bool,
}
#[cfg_attr(unix, doc = "derive(Parser)")]
struct FakeCfgAttr {
    /// Must be rejected.
    x: u32,
}
#[cfg_attr(unix, derive(Debug), derive(clap::Parser))]
struct RealCfgAttr {
    /// Allowed flag doc.
    y: u32,
}
"#;
    let v = check_source("crates/kat-daemon/src/cli.rs", Lang::Rust, src);
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![1, 12], "got: {v:#?}");
}

#[test]
fn handles_escaped_quote_and_backslash_char_literals() {
    let multiline =
        "fn f() {\n    let a = '\\'';\n    let b = '\\\\';\n    let c = 1; // note\n}\n";
    let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, multiline);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 4);

    let same_line_quote = "fn f() { let a = '\\''; // note\n}\n";
    let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, same_line_quote);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);

    let same_line_slash = "fn f() { let b = '\\\\'; // note\n}\n";
    let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, same_line_slash);
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);
}

#[test]
fn handles_swift_bare_and_extended_regexes_and_interpolations() {
    let rust = r##"
const A: &str = "https://example.com // not a comment";
const B: &str = r#"/* still not a comment */ // nope"#;
const C: char = '/';
"##;
    let v = check_source("crates/kat-daemon/src/s.rs", Lang::Rust, rust);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");

    let swift = r####"
let url = "\(foo("http://" + sock))"
let raw = #"{"url":"https://github.com/a/b"}"#
let rx1 = #/https://example\.com\/#still-regex/*not a comment*/#
let rx2 = /https:\/\/example\.com\/\*not-a-comment\*\//
let multi = """
// inside multiline string
/* also inside */
"""
"####;
    let v = check_source("app/Sources/KatamaranApp/S.swift", Lang::Swift, swift);
    assert!(v.is_empty(), "unexpected violations: {v:#?}");

    let swift_interp_comment = "let s = \"\\(1 /* hidden comment */ + 2)\"\n";
    let v = check_source(
        "app/Sources/KatamaranApp/S.swift",
        Lang::Swift,
        swift_interp_comment,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);

    let swift_return_rx = "func f() -> Any { return /https:\\/\\/a\\/\\/b/ }\n";
    assert!(
        check_source(
            "app/Sources/KatamaranApp/S.swift",
            Lang::Swift,
            swift_return_rx
        )
        .is_empty()
    );

    let swift_slash_op = "let f: (Int, Int) -> Int = (/) // trailing comment\n";
    let v = check_source(
        "app/Sources/KatamaranApp/S.swift",
        Lang::Swift,
        swift_slash_op,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);

    let swift_bang_div_line = "let r = opt!/2 // trailing comment\n";
    let v = check_source(
        "app/Sources/KatamaranApp/S.swift",
        Lang::Swift,
        swift_bang_div_line,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);

    let swift_bang_div_block = "let r = opt!/2/* block */\n";
    let v = check_source(
        "app/Sources/KatamaranApp/S.swift",
        Lang::Swift,
        swift_bang_div_block,
    );
    assert_eq!(v.len(), 1, "got: {v:#?}");
    assert_eq!(v[0].line, 1);
}

#[test]
fn enforces_reexported_item_scope_cfg_test_attrs_clap_attrs_and_spliced_c_tags() {
    let mut sources = HashMap::new();
    sources.insert(
        "crates/kat-vmm/src/lib.rs".into(),
        "mod inner;\npub use inner::{Exported, LIMIT, make_limit};\n".into(),
    );
    let inner_src = r#"//! Private module doc should fail.
/// Exported struct doc is allowed.
pub struct Exported;
/// Exported const doc is allowed.
pub const LIMIT: usize = 1;
/// Exported const fn doc is allowed.
pub const fn make_limit() -> usize { 1 }
/// Non-exported pub struct doc should fail.
pub struct InternalOnly;
/// Test-only pub fn doc should fail.
#[cfg(test)]
pub fn test_only() {}
"#;
    sources.insert("crates/kat-vmm/src/inner.rs".into(), inner_src.into());
    let pub_files = compute_public_lib_files(&sources);
    let v = check_source_with_visibility(
        "crates/kat-vmm/src/inner.rs",
        Lang::Rust,
        inner_src,
        pub_files.get("crates/kat-vmm/src/inner.rs"),
    );
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![1, 8, 10], "got: {v:#?}");

    let clap_src = r#"
/// Top-level doc across preceding multiline attribute.
#[command(
    name = "kat",
    about = "demo"
)]
#[derive(clap::Parser)]
struct Cli {
    /// Flag doc.
    flag: bool,
}
#[doc = "derive(Parser)"]
struct FakeDerive {
    /// Must be rejected.
    x: u32,
}
"#;
    let v = check_source("crates/kat-daemon/src/cli.rs", Lang::Rust, clap_src);
    let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
    assert_eq!(lines, vec![14], "got: {v:#?}");

    let spliced_c = "/\\\n/ SAFETY: spliced safety note\nint a = 1;\n";
    assert!(check_source("crates/kat-term/src/helper.c", Lang::C, spliced_c).is_empty());
}
