//! Prefilter tests: required-content extraction + the index-free `might_match`
//! scan. The load-bearing property is **no false negatives** — anything that
//! actually matches must pass the prefilter.

use std::collections::HashSet;

use cocoindex_code_match::{
    Boundary, Pattern, Prefilter, index_terms, lang, regex_required_literals,
};

fn prefilter(pat: &str, min_len: usize) -> Prefilter {
    Pattern::compile(pat, &lang::python())
        .expect("valid pattern")
        .prefilter(min_len)
}

fn terms(src: &str, min_len: usize) -> HashSet<String> {
    index_terms(src, &lang::python(), min_len)
        .into_iter()
        .collect()
}

#[test]
fn identifier_terms_are_word_bounded() {
    let pf = prefilter(r"foobar(\X)", 3);
    assert!(pf.might_match("y = foobar(z)"));
    assert!(!pf.might_match("y = other(z)")); // foobar absent
    assert!(!pf.might_match("y = foobarbaz(z)")); // word boundary: foobar not a whole token
}

#[test]
fn keywords_and_punct_are_not_required() {
    // `if`/`return` are keywords, `(`/`)`/`:` punctuation → not extracted. Only the
    // identifiers `cond` and `val` are required, so a structurally different file
    // with both still passes.
    let pf = prefilter(r"if cond: return val", 3);
    assert!(pf.might_match("while cond:\n    yield val"));
    assert!(!pf.might_match("if cond: pass")); // `val` missing
}

#[test]
fn string_content_runs_required() {
    let pf = prefilter(r#""hello world""#, 3);
    assert!(pf.might_match(r#"msg = "say hello to the world""#)); // both runs present
    assert!(!pf.might_match(r#"msg = "hello there""#)); // `world` missing
}

#[test]
fn regex_substring_literal() {
    // `.*foobar.*` → required substring `foobar`, NOT word-bounded.
    let pf = prefilter(r"\(/.*foobar.*/\)", 3);
    assert!(pf.might_match("name = xfoobary")); // mid-token substring is fine
    assert!(!pf.might_match("name = foo_bar")); // no contiguous `foobar`
}

#[test]
fn regex_alternation_is_a_disjunction() {
    let pf = prefilter(r"\(/get|set/\)", 3);
    assert!(pf.might_match("o.getValue()")); // get
    assert!(pf.might_match("o.setValue()")); // set
    assert!(!pf.might_match("o.value()")); // neither
}

#[test]
fn min_len_drops_short_terms() {
    // `io` (2 chars) is dropped at min_len 3 → not required; `read` (4) stays.
    let pf = prefilter(r"io.read(\X)", 3);
    assert!(pf.might_match("xyz.read(q)")); // io not required
    assert!(!pf.might_match("io.write(q)")); // read missing
}

#[test]
fn empty_prefilter_passes_everything() {
    // Pure metavars + punctuation → no extractable terms → always "maybe".
    let pf = prefilter(r"\A = \B", 3);
    assert!(pf.clauses().is_empty());
    assert!(pf.might_match("literally anything"));
}

#[test]
fn no_false_negative_on_a_real_match() {
    // The core soundness property: a source the precise matcher accepts must pass
    // the prefilter.
    let src = "def handler(req):\n    return process(req)\n";
    let pat = Pattern::compile(r"return process(\X)", &lang::python()).unwrap();
    assert!(
        !pat.matches(src).is_empty(),
        "sanity: pattern really matches"
    );
    assert!(
        pat.prefilter(3).might_match(src),
        "prefilter must never reject a real match",
    );
}

#[test]
fn index_terms_extracts_identifiers_and_string_content() {
    let t = terms(
        "def handler(req):\n    return process(req, \"hello world\")\n",
        3,
    );
    for want in ["handler", "req", "process", "hello", "world"] {
        assert!(t.contains(want), "expected {want:?} in {t:?}");
    }
    assert!(!t.contains("def"), "keyword must be excluded");
    assert!(!t.contains("return"), "keyword must be excluded");
}

#[test]
fn index_terms_skips_comments_and_short_terms() {
    let t = terms("x = 1  # secret note\nvalue = compute()\n", 3);
    assert!(t.contains("value"));
    assert!(t.contains("compute"));
    assert!(!t.contains("secret"), "comment text must be skipped");
    assert!(!t.contains("note"));
    assert!(!t.contains("x"), "below min_len");
}

#[test]
fn index_terms_supply_every_required_term_of_a_match() {
    // Index-path soundness: every clause a matching pattern requires is satisfiable
    // from the source's index terms (Word => token present; Substring => substring
    // of some indexed token, as an n-gram index would resolve).
    let src = "def f():\n    return process(item, \"payload data\")\n";
    check_index(&lang::python(), r#"process(\X, "payload data")"#, src);
}

#[test]
fn stylesheet_literal_terms() {
    for pattern in [
        "color: $primary",
        "width: my-lib.$gutter",
        "color: theme.$größe",
        "@include theme.button($red)",
    ] {
        check_index(&lang::scss(), pattern, &format!("a {{ {pattern}; }}"));
    }
    check_index(
        &lang::scss(),
        "#hello-world",
        "a { filter: url(#hello-world); }",
    );
    for pattern in ["color: @primary", "width: theme.@gutter"] {
        check_index(&lang::less(), pattern, &format!("a {{ {pattern}; }}"));
    }
    for cfg in [lang::css(), lang::scss(), lang::less()] {
        for pattern in [
            "color: #0d6efd",
            "width: 100%",
            "font-size: 1.5em",
            "filter: url(#fff)",
            "filter: url(#hello-world)",
            "background: url(//cdn-site.test/a.png)",
        ] {
            check_index(&cfg, pattern, &format!("a {{ {pattern}; }}"));
        }
        check_index(&cfg, "#hello-world", "#hello-world { color: red; }");
    }
}

fn check_index(cfg: &cocoindex_code_match::LangConfig, pattern: &str, src: &str) {
    let pat = Pattern::compile(pattern, cfg).unwrap();
    assert!(!pat.matches(src).is_empty(), "{pattern}");
    for min_len in [1, 3] {
        let idx = index_terms(src, cfg, min_len);
        let pf = pat.prefilter(min_len);
        assert!(pf.might_match(src), "{pattern}");
        for clause in pf.clauses() {
            assert!(
                clause.any_of.iter().any(|t| match t.boundary {
                    Boundary::Word => idx.contains(&t.text),
                    Boundary::Substring => idx.iter().any(|term| term.contains(&t.text)),
                }),
                "{pattern}: missing {clause:?} in {idx:?}"
            );
        }
    }
}

#[test]
fn extracted_terms_match_literally_not_as_regex() {
    // A regex matcher's extracted literal contains a `.` (escaped in the regex).
    // `might_match` uses aho-corasick *literal* search, so the `.` matches only a
    // literal dot — no re-interpretation of the term as a regex.
    let pf = prefilter(r"\(/foo\.bar/\)", 3);
    assert!(pf.might_match("x = foo.bar")); // literal `foo.bar`
    assert!(!pf.might_match("x = fooXbar")); // `.` is literal, not "any char"
}

#[test]
fn matches_prefiltered_skips_on_reject_and_agrees_on_accept() {
    let pat = Pattern::compile(r"return process(\X)", &lang::python()).unwrap();
    let pf = pat.prefilter(3);

    // Accept: identical to a plain match.
    let hit = "def f():\n    return process(x)\n";
    assert_eq!(
        pat.matches_prefiltered(hit, &pf).len(),
        pat.matches(hit).len(),
    );
    assert_eq!(pat.matches_prefiltered(hit, &pf).len(), 1);

    // Reject: `process` absent → prefilter short-circuits → empty (no parse needed).
    let miss = "def f():\n    return other(x)\n";
    assert!(!pf.might_match(miss));
    assert!(pat.matches_prefiltered(miss, &pf).is_empty());
}

#[test]
fn index_terms_in_tree_matches_the_parsing_variant() {
    use tree_sitter::Parser;
    let src = "def f():\n    return process(item, \"payload\")\n";
    let cfg = lang::python();
    let mut parser = Parser::new();
    parser.set_language(&cfg.language).unwrap();
    let tree = parser.parse(src, None).unwrap();

    let mut a = cocoindex_code_match::index_terms_in_tree(&tree, src, 3);
    let mut b = cocoindex_code_match::index_terms(src, &cfg, 3);
    a.sort();
    b.sort();
    assert_eq!(a, b);
    assert!(a.contains(&"process".to_string()));
}

#[test]
fn regex_on_optional_metavar_is_not_required() {
    // An optional metavar's regex must NOT become a required term — the node may be
    // absent, so requiring its literal would falsely reject (e.g. `f(\(A?:/x.*/\))`
    // matching `f()`). A `One`-cardinality regex *is* still required.
    let opt = Pattern::compile(r"f(\(A?:/x.*/\))", &lang::python())
        .unwrap()
        .prefilter(1);
    assert!(opt.might_match("f()"), "optional-absent call must pass");

    let one = Pattern::compile(r"f(\(A:/x.*/\))", &lang::python())
        .unwrap()
        .prefilter(1);
    assert!(!one.might_match("f()"), "a One-metavar regex is required");
    assert!(one.might_match("f(xyz)"));
}

#[test]
fn regex_on_a_run_required_only_for_one_or_more() {
    // A `+` run is ≥1 node *each* matching `re`, so `re`'s required literal IS
    // required → can reject a source lacking it.
    let plus = Pattern::compile(r"[\(/foo[0-9]/+\)]", &lang::typescript())
        .unwrap()
        .prefilter(1);
    assert!(
        !plus.might_match("[bar]"),
        "`+` run regex literal is required"
    );
    assert!(plus.might_match("[foo1]"));
    // A `*` run can be empty, so its regex literal must NOT be required (else `[]`
    // would be a false negative).
    let star = Pattern::compile(r"[\(/foo[0-9]/*\)]", &lang::typescript())
        .unwrap()
        .prefilter(1);
    assert!(
        star.might_match("[]"),
        "`*` run can be empty — must not reject"
    );
}

#[test]
fn clause_structure_is_exposed() {
    let pf = prefilter(r"foobar", 3);
    let clauses = pf.clauses();
    assert_eq!(clauses.len(), 1);
    assert_eq!(clauses[0].any_of.len(), 1);
    assert_eq!(clauses[0].any_of[0].text, "foobar");
    assert_eq!(clauses[0].any_of[0].boundary, Boundary::Word);
}

// ---- `regex_required_literals`: the standalone regex extraction ----

/// Build the expected CNF from string slices.
fn cnf(clauses: &[&[&str]]) -> Vec<Vec<String>> {
    clauses
        .iter()
        .map(|c| c.iter().map(|s| s.to_string()).collect())
        .collect()
}

#[test]
fn regex_literals_plain_literal() {
    assert_eq!(regex_required_literals("foobar"), cnf(&[&["foobar"]]));
}

#[test]
fn regex_literals_concatenation_with_a_class_in_the_middle() {
    assert_eq!(
        regex_required_literals(r"foo\d+bar"),
        cnf(&[&["foo"], &["bar"]])
    );
}

#[test]
fn regex_literals_alternation_is_one_disjunctive_clause() {
    assert_eq!(regex_required_literals("get|set"), cnf(&[&["get", "set"]]));
}

#[test]
fn regex_literals_unconstrained_branch_drops_the_alternation() {
    assert_eq!(regex_required_literals("foo|.*"), cnf(&[]));
}

#[test]
fn regex_literals_optional_group_is_not_required() {
    assert_eq!(regex_required_literals("foo(bar)?"), cnf(&[&["foo"]]));
}

#[test]
fn regex_literals_repetition_with_min_one_is_required() {
    assert_eq!(regex_required_literals("(abc)+"), cnf(&[&["abc"]]));
    assert_eq!(regex_required_literals("(abc)*"), cnf(&[]));
}

#[test]
fn regex_literals_anchors_and_word_boundaries_contribute_nothing() {
    assert_eq!(regex_required_literals("^foo$"), cnf(&[&["foo"]]));
    assert_eq!(regex_required_literals(r"\bfoo\b"), cnf(&[&["foo"]]));
    assert_eq!(regex_required_literals(r"^\b$"), cnf(&[]));
}

#[test]
fn regex_literals_invalid_regex_yields_nothing() {
    assert_eq!(regex_required_literals("foo("), cnf(&[]));
    assert_eq!(regex_required_literals("["), cnf(&[]));
}

#[test]
fn regex_literals_non_ascii_literal() {
    assert_eq!(
        regex_required_literals("héllo_wörld"),
        cnf(&[&["héllo_wörld"]])
    );
    assert_eq!(
        regex_required_literals(r"日本\d+語"),
        cnf(&[&["日本"], &["語"]])
    );
}

#[test]
fn regex_literals_nested_alternation_keeps_every_alternative() {
    // Soundness: `setx` matches `(get|set)x|put`, so the clause must list `set`
    // — one representative *term* per branch would reject it.
    assert_eq!(
        regex_required_literals("(get|set)x|put"),
        cnf(&[&["get", "set", "put"]])
    );
}

#[test]
fn regex_nested_alternation_does_not_reject_a_real_match() {
    // `setx` matches through the nested `set` alternative. A clause holding one
    // representative term per branch (`{get, put}`) rejected this source.
    let src = "setx = 1\n";
    let pat = Pattern::compile(r"\(/(get|set)x|put/\)", &lang::python()).unwrap();
    assert!(
        !pat.matches(src).is_empty(),
        "sanity: pattern really matches"
    );
    assert!(
        pat.prefilter(3).might_match(src),
        "prefilter must never reject a real match",
    );
}

#[test]
fn regex_literals_case_is_not_folded() {
    // `(?i)foo` compiles to character classes (case-insensitive), not a literal,
    // so nothing is extracted — a caller wanting case-insensitive matching passes
    // the raw pattern and chooses a case-insensitive search itself.
    assert_eq!(regex_required_literals("(?i)foo"), cnf(&[]));
    assert_eq!(regex_required_literals("Foo"), cnf(&[&["Foo"]]));
}

#[test]
fn regex_literals_agree_with_the_pattern_prefilter() {
    // The standalone extraction and the regex-metavar clauses of a compiled
    // pattern are one function: no divergence between the two prefilters.
    for re in [
        "foobar",
        r"foo\d+bar",
        "get|set",
        "(get|set)x|put",
        "foo(bar)?",
        "foo|.*",
        "(?i)foo",
    ] {
        let pat = format!(r"\(/{re}/\)");
        let clauses: Vec<Vec<String>> = prefilter(&pat, 1)
            .clauses()
            .iter()
            .map(|c| {
                assert!(c.any_of.iter().all(|t| t.boundary == Boundary::Substring));
                c.any_of.iter().map(|t| t.text.clone()).collect()
            })
            .collect();
        assert_eq!(clauses, regex_required_literals(re), "pattern {pat:?}");
    }
}
