//! CSS, SCSS, and Less share kebab-case names, at-keywords and dimensions.
//! A dimension or hex color must match the whole node by text: the grammar
//! exposes just the unit of `10px` or the `#` of `#fff` as a leaf.
use crate::config::*;
use std::sync::LazyLock;

// In a preprocessor, `#name` can be two leaves, as in the Less namespace
// `#add.paint()`. Only group a possible color. The grammar also uses
// color_value for URL fragments like `url(#fffff)`, regardless of length.
struct HexLiteral;

impl Tokenizer for HexLiteral {
    fn match_len(&self, input: &str) -> Option<usize> {
        let rest = input.strip_prefix('#')?;
        let n = rest.bytes().take_while(u8::is_ascii_hexdigit).count();
        let tail = &rest[n..];
        (n > 0
            && !tail.starts_with(|c: char| c.is_alphanumeric() || matches!(c, '_' | '-'))
            && !tail.trim_start().starts_with(['.', '>']))
        .then_some(n + 1)
    }
}

fn stylesheet(language: &str) -> LangConfig {
    // SCSS can split `#hello-world` at the dash in url(). Token runs also
    // match a single leaf, so the same pattern still matches an ID selector.
    let name = if language == "scss" {
        r"^(?:--?|[_\p{XID_Start}])[_\p{XID_Continue}]*"
    } else {
        r"^-{0,2}[A-Za-z_][A-Za-z0-9_-]*"
    };
    let mut toks = vec![
        regex_rule(name, TokKind::Token),
        regex_rule(r"^(?:[0-9]|\.[0-9])[0-9A-Za-z_.%]*", TokKind::Str),
        dq_string(),
        sq_string(),
        regex_rule(r"^@[0-9A-Za-z_-]+", TokKind::Token),
        regex_rule(r"^![A-Za-z]+", TokKind::Token),
    ];
    if language == "css" {
        toks.push(regex_rule(r"^#[0-9A-Za-z_-]+", TokKind::Str));
    } else {
        toks.push(TokenRule::new(HexLiteral, TokKind::Str));
        // Keep a qualified variable together, as in the source leaf.
        let variable = if language == "scss" {
            r"^(?:[_\p{XID_Start}][\p{XID_Continue}-]*\.)?\$[\p{XID_Continue}-]+"
        } else {
            r"^[A-Za-z_]+\.@[A-Za-z_-][A-Za-z0-9_-]*"
        };
        toks.push(regex_rule(variable, TokKind::Token));
    }
    LangConfig::from_registry(language, toks)
}

pub fn css() -> LangConfig {
    static CFG: LazyLock<LangConfig> = LazyLock::new(|| stylesheet("css"));
    CFG.clone()
}

pub fn scss() -> LangConfig {
    static CFG: LazyLock<LangConfig> = LazyLock::new(|| stylesheet("scss"));
    CFG.clone()
}

pub fn less() -> LangConfig {
    static CFG: LazyLock<LangConfig> = LazyLock::new(|| stylesheet("less"));
    CFG.clone()
}

#[cfg(test)]
mod tests {
    use super::{css, less, scss};
    use crate::lang::testutil::*;

    #[test]
    fn declaration_value() {
        let ms = matches(css(), r"color: \V", "a { color: red; }");
        assert_eq!(cap(&ms, "V").as_deref(), Some("red"));
    }

    /// Conformance over CSS forms: kebab names, dimensions, colors, at-rules.
    #[test]
    fn literal_forms() {
        for (lit, ctx) in [
            ("font-size", "a { font-size: 10px; }"),
            ("--main-color", "a { --main-color: blue; }"),
            (".foo-bar", ".foo-bar { color: red; }"),
            ("#fff", "a { color: #fff; }"),
            ("#0d6efd", "a { color: #0d6efd; }"),
            ("#id", "#id { color: red; }"),
            ("#cafe-bar", "#cafe-bar { color: red; }"),
            ("#abc", "#abc { color: red; }"),
            ("10px", "a { width: 10px; }"),
            ("1.5em", "a { width: 1.5em; }"),
            ("100%", "a { width: 100%; }"),
            ("@media screen", "@media screen {}"),
            ("!important", "a { color: red !important; }"),
        ] {
            assert!(!matches(css(), lit, ctx).is_empty(), "CSS `{lit}`");
        }
    }

    #[test]
    fn hash_literals() {
        for cfg in [css(), scss(), less()] {
            for id in ["#add", "#face", "#bed", "#ffff", "#fffff", "#hello-world"] {
                let src = format!("{id} {{ color: red; }}");
                assert!(has_kind(&matches(cfg.clone(), id, &src), "id_selector"));
            }
            for value in ["#add", "#face", "#bed", "#ffff", "#fff", "#fffff"] {
                let url = format!("url({value})");
                let src = format!("a {{ filter: {url}; }}");
                assert!(has_kind(
                    &matches(cfg.clone(), &url, &src),
                    "call_expression"
                ));
            }
            assert!(matches(cfg.clone(), "#ffff", "#fffff {}").is_empty());
            assert!(!matches(cfg, "url(#id)", "a { filter: url(#id); }").is_empty());
        }
    }

    #[test]
    fn scss_url_fragment() {
        let src = "a { filter: url(#hello-world); }";
        assert!(!matches(scss(), "url(#hello-world)", src).is_empty());
        assert!(!matches(scss(), "#hello-world", src).is_empty());
    }

    #[test]
    fn less_hash_lookup() {
        assert!(!matches(less(), "#abc[primary]", "a { color: #abc[primary]; }").is_empty());
    }

    #[test]
    fn scss_unicode_variable() {
        assert!(!matches(scss(), "color: theme.$größe", "a { color: theme.$größe; }").is_empty());
    }

    #[test]
    fn less_hex_named_namespace() {
        for call in ["#add.paint()", "#face > .paint()", "#bed.paint()"] {
            let src = format!("a {{ {call}; }}");
            assert!(
                has_kind(&matches(less(), call, &src), "mixin_statement"),
                "{call}"
            );
        }
    }

    #[test]
    fn plain_css_patterns_match_in_css_scss_and_less() {
        let cases = [
            (r"color: \V", "a { color: red; }", Some("red")),
            (r"font-size: \V", "a { font-size: 10px; }", Some("10px")),
            (
                r"--main-color: \V",
                "a { --main-color: #fff; }",
                Some("#fff"),
            ),
            (r"width: 100%", "a { width: 100%; }", None),
            (
                r"@media screen { \* }",
                "@media screen { a { color: red; } }",
                None,
            ),
            (
                r"color: red !important",
                "a { color: red !important; }",
                None,
            ),
        ];
        for ext in [".css", ".scss", "scss", ".less", "less"] {
            let cfg = crate::lang::by_name(ext).unwrap_or_else(|| panic!("{ext} not registered"));
            for (pat, src, expected_v) in &cases {
                let ms = matches(cfg.clone(), pat, src);
                assert!(!ms.is_empty(), "{ext}: `{pat}` failed on `{src}`");
                assert!(
                    !ms.iter().any(|m| m.kind == "ERROR"),
                    "{ext}: `{pat}` matched ERROR on `{src}`"
                );
                if let Some(val) = expected_v {
                    assert_eq!(cap(&ms, "V").as_deref(), Some(*val), "{ext}: `{pat}`");
                }
            }
        }
    }

    #[test]
    fn scss_nested_declaration_after_include() {
        let src = ".card {\n  @include clearfix;\n  .title {\n    color: red;\n  }\n}\n";
        let ms = matches(scss(), r"color: \V", src);
        assert!(has_kind(&ms, "declaration"));
        assert!(!has_kind(&ms, "ERROR"));
        assert_eq!(cap(&ms, "V").as_deref(), Some("red"));
    }

    #[test]
    fn scss_variables_and_dollar_is_literal() {
        let src = "$primary: #0d6efd;\n$spacing: 1rem !default;\na { color: $primary; width: my-lib.$gutter; }\n";
        let ms = matches(scss(), r"$primary: \V", src);
        assert!(has_kind(&ms, "declaration"));
        assert_eq!(cap(&ms, "V").as_deref(), Some("#0d6efd"));

        let ms_default = matches(scss(), r"\VAR: 1rem !default", src);
        assert_eq!(cap(&ms_default, "VAR").as_deref(), Some("$spacing"));

        // `$` is literal (metavar sigil is `\`), so `$primary` matches only `$primary`.
        assert!(has_kind(
            &matches(scss(), r"color: $primary", src),
            "declaration"
        ));
        assert!(matches(scss(), r"color: $secondary", src).is_empty());

        // Namespaced Sass module variable.
        assert!(has_kind(
            &matches(scss(), r"width: my-lib.$gutter", src),
            "declaration"
        ));
    }

    #[test]
    fn scss_mixin_and_include_with_arguments() {
        let src = "@mixin btn($bg, $fg: white) {\n  background: $bg;\n  color: $fg;\n}\n.cta {\n  @include btn($primary, $fg: black);\n}\n";
        let def = matches(scss(), r"@mixin \NAME(\(P*\))", src);
        assert!(has_kind(&def, "mixin_statement"));
        assert_eq!(cap(&def, "NAME").as_deref(), Some("btn"));
        assert_eq!(cap(&def, "P").as_deref(), Some("$bg, $fg: white"));

        let inc = matches(scss(), r"@include \NAME(\(ARGS*\))", src);
        assert!(has_kind(&inc, "include_statement"));
        assert_eq!(cap(&inc, "NAME").as_deref(), Some("btn"));
        assert_eq!(cap(&inc, "ARGS").as_deref(), Some("$primary, $fg: black"));
    }

    #[test]
    fn scss_control_flow_if_and_each() {
        let src = "@if $dark == true {\n  body { color: #fff; }\n} @else {\n  body { color: #000; }\n}\n@each $name, $hex in $colors {\n  .text-#{$name} { color: $hex; }\n}\n";
        let if_ms = matches(scss(), r"@if \COND", src);
        assert!(has_kind(&if_ms, "if_statement"));
        assert_eq!(cap(&if_ms, "COND").as_deref(), Some("$dark == true"));

        let each_ms = matches(scss(), r"@each \K, \V in \MAP", src);
        assert!(has_kind(&each_ms, "each_statement"));
        assert_eq!(cap(&each_ms, "K").as_deref(), Some("$name"));
        assert_eq!(cap(&each_ms, "V").as_deref(), Some("$hex"));
        assert_eq!(cap(&each_ms, "MAP").as_deref(), Some("$colors"));

        let decls = matches(scss(), r"color: \V", src);
        let vals: Vec<&str> = decls
            .iter()
            .filter(|m| m.kind == "declaration")
            .filter_map(|m| m.capture_text("V"))
            .collect();
        assert_eq!(vals, vec!["#fff", "#000", "$hex"]);
    }

    #[test]
    fn scss_nesting_suffix_and_interpolation() {
        let src = ".btn {\n  &:hover { color: blue; }\n  &-lg { padding: 12px; }\n  .is-#{$state} { display: block; }\n}\n";
        let hover = matches(scss(), r"&:hover { color: \V; }", src);
        assert_eq!(cap(&hover, "V").as_deref(), Some("blue"));

        let suffix = matches(scss(), r"&-lg { padding: \V; }", src);
        assert_eq!(cap(&suffix, "V").as_deref(), Some("12px"));

        let interp = matches(scss(), r"#{\X}", src);
        assert!(has_kind(&interp, "interpolation"));
        assert_eq!(cap(&interp, "X").as_deref(), Some("$state"));

        let sel = matches(scss(), r".is-#{$state}", src);
        assert!(!sel.is_empty());
        assert!(!has_kind(&sel, "ERROR"));
    }

    #[test]
    fn scss_placeholder_and_extend() {
        let src = "%message-shared {\n  border: 1px solid #ccc;\n}\n.success {\n  @extend %message-shared;\n  color: green;\n}\n";
        let ph = matches(scss(), r"%message-shared", src);
        assert!(has_kind(&ph, "placeholder"));

        let ext = matches(scss(), r"@extend %\NAME", src);
        assert!(has_kind(&ext, "extend_statement"));
        assert_eq!(cap(&ext, "NAME").as_deref(), Some("message-shared"));

        let color = matches(scss(), r"color: \V", src);
        assert!(has_kind(&color, "declaration"));
        assert_eq!(cap(&color, "V").as_deref(), Some("green"));
    }

    #[test]
    fn scss_maps() {
        let src = "$theme-colors: (\n  \"primary\": #0d6efd,\n  danger: #dc3545,\n);\n";
        let quoted = matches(scss(), r#""primary": \V"#, src);
        assert!(has_kind(&quoted, "map_pair"));
        assert_eq!(cap(&quoted, "V").as_deref(), Some("#0d6efd"));

        let bare = matches(scss(), r"danger: \V", src);
        assert!(has_kind(&bare, "map_pair"));
        assert_eq!(cap(&bare, "V").as_deref(), Some("#dc3545"));
    }

    #[test]
    fn scss_line_comments_with_braces_and_quotes() {
        let src = ".box {\n  // ignore { color: fake; } and \"unclosed\n  color: red; // color: nope; } '\n}\n";
        let ms = matches(scss(), r"color: \V", src);
        let vals: Vec<&str> = ms.iter().filter_map(|m| m.capture_text("V")).collect();
        assert_eq!(vals, vec!["red"]);
        assert!(has_kind(&ms, "declaration"));
    }

    #[test]
    fn less_nested_declaration_after_mixin_call() {
        let src = ".card {\n  .clearfix();\n  .title {\n    color: red;\n  }\n}\n";
        let ms = matches(less(), r"color: \V", src);
        assert!(has_kind(&ms, "declaration"));
        assert!(!has_kind(&ms, "ERROR"));
        assert_eq!(cap(&ms, "V").as_deref(), Some("red"));
    }

    #[test]
    fn less_variables_and_interpolation() {
        let src = "@primary: #1890ff;\n@prefix: ant;\n.@{prefix}-btn {\n  color: @primary;\n  width: theme.@gutter;\n}\n";
        let var_decl = matches(less(), r"@primary: \V", src);
        assert!(has_kind(&var_decl, "declaration"));
        assert_eq!(cap(&var_decl, "V").as_deref(), Some("#1890ff"));

        assert!(has_kind(
            &matches(less(), r"color: @primary", src),
            "declaration"
        ));
        assert!(matches(less(), r"color: @secondary", src).is_empty());

        assert!(has_kind(
            &matches(less(), r"width: theme.@gutter", src),
            "declaration"
        ));

        let interp = matches(less(), r"@{\X}", src);
        assert!(has_kind(&interp, "interpolation"));
        assert_eq!(cap(&interp, "X").as_deref(), Some("prefix"));

        let sel = matches(less(), r".@{prefix}-btn", src);
        assert!(!sel.is_empty());
        assert!(!has_kind(&sel, "ERROR"));
    }

    #[test]
    fn less_mixin_definition_call_and_guards() {
        let src = ".border-radius(@r: 4px) when (@r > 0px) {\n  border-radius: @r;\n}\n.btn {\n  .border-radius(8px);\n  #bundle.button();\n}\n";
        let def = matches(less(), r".border-radius(\(P*\))", src);
        assert!(has_kind(&def, "mixin_definition"));
        assert!(has_kind(&def, "mixin_statement"));

        let guard = matches(less(), r"when (\COND)", src);
        assert!(has_kind(&guard, "when_condition"));
        assert_eq!(cap(&guard, "COND").as_deref(), Some("@r > 0px"));

        let ns = matches(less(), r"#bundle.button()", src);
        assert!(has_kind(&ns, "mixin_statement"));
    }

    #[test]
    fn less_escape_operations_plugin_maps_and_comments() {
        let src = "@plugin \"my-plugin\";\n@base: 10px;\n#colors {\n  primary: #1890ff;\n}\n.box {\n  // ignore { color: fake; } and \"unclosed\n  width: ~\"calc(100% - 10px)\";\n  padding: @base * 2;\n  color: #colors[primary]; // color: nope; } '\n}\n";
        let plugin = matches(less(), r#"@plugin "my-plugin""#, src);
        assert!(has_kind(&plugin, "plugin_statement"));

        let esc = matches(less(), r#"width: ~"calc(100% - 10px)""#, src);
        assert!(has_kind(&esc, "declaration"));

        let op = matches(less(), r"@base * \N", src);
        assert!(has_kind(&op, "binary_expression"));
        assert_eq!(cap(&op, "N").as_deref(), Some("2"));

        let map_entry = matches(less(), r"primary: \V", src);
        assert!(has_kind(&map_entry, "declaration"));
        assert_eq!(cap(&map_entry, "V").as_deref(), Some("#1890ff"));

        let color = matches(less(), r"color: \V", src);
        assert_eq!(color.len(), 1);
    }

    #[test]
    fn scss_and_less_variable_index_terms_soundness() {
        use crate::{Boundary, Pattern, index_terms};
        use std::collections::HashSet;

        for (cfg, pat_str, src) in [
            (scss(), r"color: $primary", "a { color: $primary; }"),
            (
                scss(),
                r"width: my-lib.$gutter",
                "a { width: my-lib.$gutter; }",
            ),
            (less(), r"color: @primary", "a { color: @primary; }"),
            (
                less(),
                r"width: theme.@gutter",
                "a { width: theme.@gutter; }",
            ),
        ] {
            let pat = Pattern::compile(pat_str, &cfg).unwrap();
            assert!(!pat.matches(src).is_empty(), "`{pat_str}` must match");
            let idx: HashSet<String> = index_terms(src, &cfg, 3).into_iter().collect();
            for clause in pat.prefilter(3).clauses() {
                let ok = clause.any_of.iter().any(|t| match t.boundary {
                    Boundary::Word => idx.contains(&t.text),
                    Boundary::Substring => idx.iter().any(|term| term.contains(&t.text)),
                });
                assert!(
                    ok,
                    "index_terms {idx:?} missed prefilter clause {clause:?} for `{pat_str}`"
                );
            }
        }
    }
}
