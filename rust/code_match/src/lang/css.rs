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
        for lang in [".css", ".scss", "scss", ".less", "less"] {
            let cfg = crate::lang::by_name(lang).unwrap();
            let src = "a { color: red; font-size: 10px; --main-color: #fff; }";
            for (name, val) in [
                ("color", "red"),
                ("font-size", "10px"),
                ("--main-color", "#fff"),
            ] {
                let ms = matches(cfg.clone(), &format!(r"{name}: \V"), src);
                assert_eq!(cap(&ms, "V").as_deref(), Some(val), "{lang}: {name}");
                assert!(!has_kind(&ms, "ERROR"));
            }
        }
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
            ("width: 100%", "a { width: 100%; }"),
            (r"@media screen { \* }", "@media screen { a {} }"),
            ("color: red !important", "a { color: red !important; }"),
        ] {
            for cfg in [css(), scss(), less()] {
                let ms = matches(cfg, lit, ctx);
                assert!(!ms.is_empty() && !has_kind(&ms, "ERROR"), "{lit}: {ctx}");
            }
        }
    }

    #[test]
    fn color_match_ranges() {
        for cfg in [css(), scss(), less()] {
            for (pattern, src) in [
                ("#fff", "a { color: #fff; }"),
                ("color: #fff", "a { color: #fff; }"),
                ("#add", "a { filter: url(#add); }"),
            ] {
                let ms = matches(cfg.clone(), pattern, src);
                assert_eq!(ms.iter().map(|m| m.text).collect::<Vec<_>>(), [pattern]);
            }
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
    fn less_hash_lookup() {
        for name in ["#colors", "#abc"] {
            let src = format!("{name} {{ primary: #1890ff; }} a {{ color: {name}[primary]; }}");
            let ms = matches(less(), r"primary: \V", &src);
            assert_eq!(cap(&ms, "V").as_deref(), Some("#1890ff"));
            assert!(!matches(less(), &format!("{name}[primary]"), &src).is_empty());
        }
    }

    #[test]
    fn nested_declarations_skip_comments() {
        for (cfg, call) in [(scss(), "@include clearfix"), (less(), ".clearfix()")] {
            let src = format!(
                r#".card {{
                {call}; // {{ color: fake; }} "unclosed
                .title {{ /* color: ignored; */ color: red; }} // color: nope; }} '
            }}"#
            );
            let ms = matches(cfg, r"color: \V", &src);
            assert_eq!(ms.len(), 1);
            assert!(has_kind(&ms, "declaration"));
            assert_eq!(cap(&ms, "V").as_deref(), Some("red"));
        }
    }

    #[test]
    fn literal_variables() {
        for (cfg, var, other) in [
            (scss(), "$primary", "$secondary"),
            (less(), "@primary", "@secondary"),
        ] {
            let src = format!("{var}: #0d6efd; a {{ color: {var}; }}");
            let ms = matches(cfg.clone(), &format!(r"{var}: \V"), &src);
            assert_eq!(cap(&ms, "V").as_deref(), Some("#0d6efd"));
            assert!(matches(cfg, &format!("color: {other}"), &src).is_empty());
        }
        let ms = matches(scss(), r"\VAR: 1rem !default", "$spacing: 1rem !default;");
        assert_eq!(cap(&ms, "VAR").as_deref(), Some("$spacing"));
    }

    #[test]
    fn scss_mixin_arguments() {
        let src = "@mixin btn($bg, $fg: white) { color: $fg; } .cta { @include btn($primary, $fg: black); }";
        for (keyword, kind, args) in [
            ("@mixin", "mixin_statement", "$bg, $fg: white"),
            ("@include", "include_statement", "$primary, $fg: black"),
        ] {
            let ms = matches(scss(), &format!(r"{keyword} \NAME(\(P*\))"), src);
            assert!(has_kind(&ms, kind));
            assert_eq!(cap(&ms, "NAME").as_deref(), Some("btn"));
            assert_eq!(cap(&ms, "P").as_deref(), Some(args));
        }
    }

    #[test]
    fn scss_control_flow() {
        let src = "@if $dark == true { a { color: #fff; } } @else { a { color: #000; } }
                   @each $name, $hex in $colors { .text-#{$name} { color: $hex; } }";
        let cond = matches(scss(), r"@if \COND", src);
        assert!(has_kind(&cond, "if_statement"));
        assert_eq!(cap(&cond, "COND").as_deref(), Some("$dark == true"));
        let each = matches(scss(), r"@each \K, \V in \MAP", src);
        assert!(has_kind(&each, "each_statement"));
        for (key, value) in [("K", "$name"), ("V", "$hex"), ("MAP", "$colors")] {
            assert_eq!(cap(&each, key).as_deref(), Some(value));
        }
        let ms = matches(scss(), r"color: \V", src);
        let vals: Vec<_> = ms.iter().filter_map(|m| m.capture_text("V")).collect();
        assert_eq!(vals, ["#fff", "#000", "$hex"]);
    }

    #[test]
    fn scss_nesting() {
        let src = ".btn { &:hover { color: blue; } &-lg { padding: 12px; } }";
        for (pat, val) in [
            (r"&:hover { color: \V; }", "blue"),
            (r"&-lg { padding: \V; }", "12px"),
        ] {
            assert_eq!(cap(&matches(scss(), pat, src), "V").as_deref(), Some(val));
        }
    }

    #[test]
    fn scss_placeholder_and_extend() {
        let src = "%message-shared { color: red; } .success { @extend %message-shared; }";
        assert!(has_kind(
            &matches(scss(), "%message-shared", src),
            "placeholder"
        ));
        let ext = matches(scss(), r"@extend %\NAME", src);
        assert!(has_kind(&ext, "extend_statement"));
        assert_eq!(cap(&ext, "NAME").as_deref(), Some("message-shared"));
    }

    #[test]
    fn scss_maps() {
        let src = r#"$theme-colors: ("primary": #0d6efd, danger: #dc3545);"#;
        for (pat, val) in [(r#""primary": \V"#, "#0d6efd"), (r"danger: \V", "#dc3545")] {
            let ms = matches(scss(), pat, src);
            assert!(has_kind(&ms, "map_pair"));
            assert_eq!(cap(&ms, "V").as_deref(), Some(val));
        }
    }

    #[test]
    fn interpolation() {
        for (cfg, selector, pat, value) in [
            (scss(), ".is-#{$state}", r"#{\X}", "$state"),
            (less(), ".@{prefix}-btn", r"@{\X}", "prefix"),
        ] {
            let src = format!("{selector} {{ display: block; }}");
            let ms = matches(cfg.clone(), pat, &src);
            assert!(has_kind(&ms, "interpolation"));
            assert_eq!(cap(&ms, "X").as_deref(), Some(value));
            let sel = matches(cfg, selector, &src);
            assert!(!sel.is_empty() && !has_kind(&sel, "ERROR"));
        }
    }

    #[test]
    fn less_mixin_and_guard() {
        let src = ".radius(@r: 4px) when (@r > 0px) { border-radius: @r; } .btn { .radius(8px); }";
        let ms = matches(less(), r".radius(\(P*\))", src);
        assert!(has_kind(&ms, "mixin_definition"));
        assert!(has_kind(&ms, "mixin_statement"));
        let guard = matches(less(), r"when (\COND)", src);
        assert!(has_kind(&guard, "when_condition"));
        assert_eq!(cap(&guard, "COND").as_deref(), Some("@r > 0px"));
    }

    #[test]
    fn less_namespaces() {
        for call in [
            "#bundle.button()",
            "#add.paint()",
            "#face > .paint()",
            "#bed.paint()",
        ] {
            let src = format!("a {{ {call}; }}");
            let ms = matches(less(), call, &src);
            assert!(has_kind(&ms, "mixin_statement"), "{call}");
        }
    }

    #[test]
    fn less_plugin_escape_and_operations() {
        let src = r#"@plugin "my-plugin";
            .box { width: ~"calc(100% - 10px)"; padding: @base * 2; }"#;
        for (pat, kind) in [
            (r#"@plugin "my-plugin""#, "plugin_statement"),
            (r#"width: ~"calc(100% - 10px)""#, "declaration"),
        ] {
            assert!(has_kind(&matches(less(), pat, src), kind));
        }
        let op = matches(less(), r"@base * \N", src);
        assert!(has_kind(&op, "binary_expression"));
        assert_eq!(cap(&op, "N").as_deref(), Some("2"));
    }
}
