//! The language registry: programming language names, aliases, file
//! extensions, and tree-sitter grammars.
//!
//! Entries are per-language **singletons** (aliases share one `Arc`), so a
//! `&'static ProgrammingLanguageInfo` doubles as the language/grammar
//! identity: compare with [`std::ptr::eq`] to ask "same grammar?".

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use unicase::UniCase;

/// Tree-sitter language information for syntax-aware parsing.
pub struct TreeSitterLanguageInfo {
    pub tree_sitter_lang: tree_sitter::Language,
    pub terminal_node_kind_ids: HashSet<u16>,
}

impl TreeSitterLanguageInfo {
    fn new(
        lang_fn: impl Into<tree_sitter::Language>,
        terminal_node_kinds: impl IntoIterator<Item = &'static str>,
    ) -> Self {
        let tree_sitter_lang: tree_sitter::Language = lang_fn.into();
        let terminal_node_kind_ids = terminal_node_kinds
            .into_iter()
            .filter_map(|kind| {
                let id = tree_sitter_lang.id_for_node_kind(kind, true);
                if id != 0 {
                    Some(id)
                } else {
                    // Node kind not found - this is a configuration issue
                    None
                }
            })
            .collect();
        Self {
            tree_sitter_lang,
            terminal_node_kind_ids,
        }
    }
}

/// Information about a programming language.
pub struct ProgrammingLanguageInfo {
    /// The main name of the language.
    /// It's expected to be consistent with the language names listed at:
    ///   https://github.com/Goldziher/tree-sitter-language-pack?tab=readme-ov-file#available-languages
    pub name: Arc<str>,

    /// Optional tree-sitter language info for syntax-aware parsing.
    pub treesitter_info: Option<TreeSitterLanguageInfo>,
}

static LANGUAGE_INFO_BY_NAME: LazyLock<HashMap<UniCase<String>, &'static ProgrammingLanguageInfo>> =
    LazyLock::new(|| {
        let mut map = HashMap::new();

        // Adds a language to the global map of languages.
        // `name` is the main name of the language, used to set the `name` field of the `ProgrammingLanguageInfo`.
        // `aliases` are the other names of the language, which can be language names or file extensions (e.g. `.js`, `.py`).
        // Each entry is a leaked per-language singleton, so `&'static ProgrammingLanguageInfo`
        // is also the language identity (aliases share the same reference).
        let mut add = |name: &'static str,
                       aliases: &[&'static str],
                       treesitter_info: Option<TreeSitterLanguageInfo>| {
            let config: &'static ProgrammingLanguageInfo =
                Box::leak(Box::new(ProgrammingLanguageInfo {
                    name: Arc::from(name),
                    treesitter_info,
                }));
            for name in std::iter::once(name).chain(aliases.iter().copied()) {
                if map.insert(UniCase::new(name.to_string()), config).is_some() {
                    panic!("Language `{name}` already exists");
                }
            }
        };

        // Languages sorted alphabetically by name
        add("actionscript", &[".as"], None);
        add("ada", &[".ada", ".adb", ".ads"], None);
        add("agda", &[".agda"], None);
        add("apex", &[".cls", ".trigger"], None);
        add("arduino", &[".ino"], None);
        add("asm", &[".asm", ".a51", ".i", ".nas", ".nasm", ".s"], None);
        add(
            "astro",
            &[".astro"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_astro_next::LANGUAGE,
                [],
            )),
        );
        add(
            "bash",
            &[".sh", ".bash", "sh", "shell"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_bash::LANGUAGE, [])),
        );
        add("beancount", &[".beancount"], None);
        add("bibtex", &[".bib", ".bibtex"], None);
        add("bicep", &[".bicep", ".bicepparam"], None);
        add("bitbake", &[".bb", ".bbappend", ".bbclass"], None);
        add(
            "c",
            &[".c", ".cats", ".h.in", ".idc"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_c::LANGUAGE, [])),
        );
        add("cairo", &[".cairo"], None);
        add("capnp", &[".capnp"], None);
        add("chatito", &[".chatito"], None);
        add("clarity", &[".clar"], None);
        add(
            "clojure",
            &[
                ".clj", ".boot", ".cl2", ".cljc", ".cljs", ".cljs.hl", ".cljscm", ".cljx", ".hic",
            ],
            None,
        );
        add(
            "cmake",
            &[".cmake", ".cmake.in"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_cmake::LANGUAGE, [])),
        );
        add(
            "commonlisp",
            &[
                ".lisp", ".asd", ".cl", ".l", ".lsp", ".ny", ".podsl", ".sexp",
            ],
            None,
        );
        add(
            "cpp",
            &[
                ".cpp", ".h", ".c++", ".cc", ".cp", ".cppm", ".cxx", ".h++", ".hh", ".hpp", ".hxx",
                ".inl", ".ipp", ".ixx", ".tcc", ".tpp", ".txx", "c++",
            ],
            Some(TreeSitterLanguageInfo::new(tree_sitter_cpp::LANGUAGE, [])),
        );
        add("cpon", &[".cpon"], None);
        add(
            "csharp",
            &[".cs", ".cake", ".cs.pp", ".csx", ".linq", "cs", "c#"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_c_sharp::LANGUAGE,
                [],
            )),
        );
        add(
            "css",
            &[".css"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_css::LANGUAGE, [])),
        );
        add("csv", &[".csv"], None);
        add("cuda", &[".cu", ".cuh"], None);
        add("d", &[".d", ".di"], None);
        add(
            "dart",
            &[".dart"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_dart::LANGUAGE, [])),
        );
        add("dockerfile", &[".dockerfile", ".containerfile"], None);
        add(
            "dtd",
            &[".dtd"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_xml::LANGUAGE_DTD,
                [],
            )),
        );
        add("elisp", &[".el"], None);
        add("elixir", &[".ex", ".exs"], None);
        add(
            "elm",
            &[".elm"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_elm::LANGUAGE, [])),
        );
        add("embeddedtemplate", &[".ets"], None);
        add(
            "erlang",
            &[
                ".erl", ".app", ".app.src", ".escript", ".hrl", ".xrl", ".yrl",
            ],
            None,
        );
        add("fennel", &[".fnl"], None);
        add("firrtl", &[".fir"], None);
        add("fish", &[".fish"], None);
        add(
            "fortran",
            &[".f", ".f90", ".f95", ".f03", "f", "f90", "f95", "f03"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_fortran::LANGUAGE,
                [],
            )),
        );
        add("fsharp", &[".fs", ".fsi", ".fsx"], None);
        add("func", &[".func"], None);
        add("gdscript", &[".gd"], None);
        add("gitattributes", &[".gitattributes"], None);
        add("gitignore", &[".gitignore"], None);
        add("gleam", &[".gleam"], None);
        add("glsl", &[".glsl", ".vert", ".frag"], None);
        add("gn", &[".gn", ".gni"], None);
        add(
            "go",
            &[".go", "golang"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_go::LANGUAGE, [])),
        );
        add("gomod", &["go.mod"], None);
        add("gosum", &["go.sum"], None);
        add("graphql", &[".graphql", ".gql"], None);
        add(
            "groovy",
            &[".groovy", ".grt", ".gtpl", ".gvy", ".gradle"],
            None,
        );
        add("hack", &[".hack"], None);
        add("hare", &[".ha"], None);
        add("haskell", &[".hs", ".hs-boot", ".hsc"], None);
        add("haxe", &[".hx"], None);
        add(
            "hcl",
            &[".hcl", ".tf", "tf", "terraform"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_hcl::LANGUAGE, [])),
        );
        add("heex", &[".heex"], None);
        add("hlsl", &[".hlsl"], None);
        add(
            "html",
            &[".html", ".htm", ".hta", ".html.hl", ".xht", ".xhtml"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_html::LANGUAGE, [])),
        );
        add("hyprlang", &[".hl"], None);
        add("ini", &[".ini", ".cfg"], None);
        add("ispc", &[".ispc"], None);
        add("janet", &[".janet"], None);
        add(
            "java",
            &[".java", ".jav", ".jsh"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_java::LANGUAGE, [])),
        );
        add(
            "javascript",
            &[
                ".js",
                "._js",
                ".bones",
                ".cjs",
                ".es",
                ".es6",
                ".gs",
                ".jake",
                ".javascript",
                ".jsb",
                ".jscad",
                ".jsfl",
                ".jslib",
                ".jsm",
                ".jspre",
                ".jss",
                ".jsx",
                ".mjs",
                ".njs",
                ".pac",
                ".sjs",
                ".ssjs",
                ".xsjs",
                ".xsjslib",
                "js",
            ],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_javascript::LANGUAGE,
                [],
            )),
        );
        add(
            "json",
            &[
                ".json",
                ".4DForm",
                ".4DProject",
                ".avsc",
                ".geojson",
                ".gltf",
                ".har",
                ".ice",
                ".JSON-tmLanguage",
                ".json.example",
                ".jsonl",
                ".mcmeta",
                ".sarif",
                ".tact",
                ".tfstate",
                ".tfstate.backup",
                ".topojson",
                ".webapp",
                ".webmanifest",
                ".yy",
                ".yyp",
            ],
            Some(TreeSitterLanguageInfo::new(tree_sitter_json::LANGUAGE, [])),
        );
        add("jsonnet", &[".jsonnet"], None);
        add(
            "julia",
            &[".jl", "jl"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_julia::LANGUAGE, [])),
        );
        add("kdl", &[".kdl"], None);
        add(
            "kotlin",
            &[".kt", ".ktm", ".kts", "kt"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_kotlin_ng::LANGUAGE,
                [],
            )),
        );
        add("latex", &[".tex"], None);
        add(
            "less",
            &[".less"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_less::language(),
                [],
            )),
        );
        add("linkerscript", &[".ld"], None);
        add("llvm", &[".ll"], None);
        add(
            "lua",
            &[
                ".lua",
                ".nse",
                ".p8",
                ".pd_lua",
                ".rbxs",
                ".rockspec",
                ".wlua",
            ],
            Some(TreeSitterLanguageInfo::new(tree_sitter_lua::LANGUAGE, [])),
        );
        add("luau", &[".luau"], None);
        add("magik", &[".magik"], None);
        add(
            "make",
            &[".mak", ".make", ".makefile", ".mk", ".mkfile"],
            None,
        );
        add(
            "markdown",
            &[
                ".md",
                ".livemd",
                ".markdown",
                ".mdown",
                ".mdwn",
                ".mdx",
                ".mkd",
                ".mkdn",
                ".mkdown",
                ".ronn",
                ".scd",
                ".workbook",
                "md",
            ],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_md::LANGUAGE,
                ["inline", "indented_code_block", "fenced_code_block"],
            )),
        );
        add("mermaid", &[".mmd"], None);
        add("meson", &["meson.build"], None);
        add("netlinx", &[".axi"], None);
        add(
            "nim",
            &[".nim", ".nim.cfg", ".nimble", ".nimrod", ".nims"],
            None,
        );
        add("ninja", &[".ninja"], None);
        add(
            "nix",
            &[".nix"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_nix::LANGUAGE, [])),
        );
        add("nqc", &[".nqc"], None);
        add(
            "pascal",
            &[
                ".pas", ".dfm", ".dpr", ".lpr", ".pascal", "pas", "dpr", "delphi",
            ],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_pascal::LANGUAGE,
                [],
            )),
        );
        add("pem", &[".pem"], None);
        add(
            "perl",
            &[
                ".pl", ".al", ".cgi", ".fcgi", ".perl", ".ph", ".plx", ".pm", ".psgi", ".t",
            ],
            None,
        );
        add("pgn", &[".pgn"], None);
        add(
            "php",
            &[".php"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_php::LANGUAGE_PHP,
                [],
            )),
        );
        add("po", &[".po"], None);
        add("pony", &[".pony"], None);
        add("powershell", &[".ps1"], None);
        add("prisma", &[".prisma"], None);
        add("properties", &[".properties"], None);
        add("proto", &[".proto"], None);
        add("psv", &[".psv"], None);
        add("puppet", &[".pp"], None);
        add("purescript", &[".purs"], None);
        add(
            "python",
            &[".py", ".pyw", ".pyi", ".pyx", ".pxd", ".pxi", "py"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_python::LANGUAGE,
                [],
            )),
        );
        add("qmljs", &[".qml"], None);
        add(
            "r",
            &[".r"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_r::LANGUAGE, [])),
        );
        add("racket", &[".rkt"], None);
        add("rbs", &[".rbs"], None);
        add("re2c", &[".re"], None);
        add("rego", &[".rego"], None);
        add("requirements", &["requirements.txt"], None);
        add("ron", &[".ron"], None);
        add("rst", &[".rst"], None);
        add(
            "ruby",
            &[".rb", "rb"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_ruby::LANGUAGE, [])),
        );
        add(
            "rust",
            &[".rs", "rs"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_rust::LANGUAGE, [])),
        );
        add(
            "scala",
            &[".scala"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_scala::LANGUAGE, [])),
        );
        add("scheme", &[".ss"], None);
        add(
            "scss",
            &[".scss"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_scss_modern::LANGUAGE,
                [],
            )),
        );
        add("slang", &[".slang"], None);
        add("smali", &[".smali"], None);
        add("smithy", &[".smithy"], None);
        add(
            "solidity",
            &[".sol", "sol"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_solidity::LANGUAGE,
                [],
            )),
        );
        add("sparql", &[".sparql"], None);
        add(
            "sql",
            &[".sql"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_sequel::LANGUAGE,
                [],
            )),
        );
        add("squirrel", &[".nut"], None);
        add("starlark", &[".star", ".bzl"], None);
        add(
            "svelte",
            &[".svelte"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_svelte_ng::LANGUAGE,
                [],
            )),
        );
        add(
            "swift",
            &[".swift"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_swift::LANGUAGE, [])),
        );
        add("tablegen", &[".td"], None);
        add("tcl", &[".tcl"], None);
        add("thrift", &[".thrift"], None);
        add(
            "toml",
            &[".toml"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_toml_ng::LANGUAGE,
                [],
            )),
        );
        add("tsv", &[".tsv"], None);
        add(
            "tsx",
            &[".tsx"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_typescript::LANGUAGE_TSX,
                [],
            )),
        );
        add("twig", &[".twig"], None);
        add(
            "typescript",
            &[".ts", "ts"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_typescript::LANGUAGE_TYPESCRIPT,
                [],
            )),
        );
        add("typst", &[".typ"], None);
        add("udev", &[".rules"], None);
        add("ungrammar", &[".ungram"], None);
        add("uxntal", &[".tal"], None);
        add("verilog", &[".vh"], None);
        add("vhdl", &[".vhd", ".vhdl"], None);
        add("vim", &[".vim"], None);
        add(
            "vue",
            &[".vue"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_vue_next::LANGUAGE,
                [],
            )),
        );
        add("wast", &[".wast"], None);
        add("wat", &[".wat"], None);
        add("wgsl", &[".wgsl"], None);
        add("xcompose", &[".xcompose"], None);
        add(
            "xml",
            &[".xml"],
            Some(TreeSitterLanguageInfo::new(
                tree_sitter_xml::LANGUAGE_XML,
                [],
            )),
        );
        add(
            "yaml",
            &[".yaml", ".yml", "yml"],
            Some(TreeSitterLanguageInfo::new(tree_sitter_yaml::LANGUAGE, [])),
        );
        add("yuck", &[".yuck"], None);
        add("zig", &[".zig"], None);

        map
    });

/// Get programming language info by name or file extension.
///
/// The lookup is case-insensitive and supports both language names
/// (e.g., "rust", "python") and file extensions (e.g., ".rs", ".py").
pub fn get_language_info(name: &str) -> Option<&'static ProgrammingLanguageInfo> {
    LANGUAGE_INFO_BY_NAME
        .get(&UniCase::new(name.to_string()))
        .copied()
}

/// One entry of the registry's alias table: a registered name — a language
/// name or a file extension — and the language it resolves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LanguageAlias {
    pub alias: &'static str,
    pub language: &'static str,
}

/// Every registered alias with the language it resolves to, sorted by alias.
///
/// The registry's identity, for a consumer whose stored work depends on what
/// a file name resolves to (a memoized walk that decides a file's eligibility
/// by [`detect_language`]): hash the entries it cares about, and a newly
/// recognized extension moves the hash where nothing else would. Sorted so
/// the hash is stable across processes.
pub fn language_aliases() -> Vec<LanguageAlias> {
    let mut aliases: Vec<LanguageAlias> = LANGUAGE_INFO_BY_NAME
        .iter()
        .map(|(alias, info)| LanguageAlias {
            alias: alias.as_str(),
            language: info.name.as_ref(),
        })
        .collect();
    aliases.sort_unstable();
    aliases
}

/// Detect programming language from a filename.
///
/// Returns the language name if the file extension is recognized.
pub fn detect_language(filename: &str) -> Option<&'static str> {
    let last_dot = filename.rfind('.')?;
    let extension = &filename[last_dot..];
    get_language_info(extension).map(|info| info.name.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_language_aliases_lists_the_registry_sorted() {
        let aliases = language_aliases();
        let entry = |alias, language| LanguageAlias { alias, language };
        assert!(aliases.contains(&entry(".rs", "rust")));
        assert!(aliases.contains(&entry("rust", "rust")));
        assert!(
            aliases.windows(2).all(|w| w[0].alias < w[1].alias),
            "sorted by alias, no duplicates"
        );
        for LanguageAlias { alias, language } in &aliases {
            let info = get_language_info(alias).expect("every listed alias resolves");
            assert_eq!(info.name.as_ref(), *language, "alias {alias:?}");
        }
    }

    #[test]
    fn test_get_language_info() {
        let rust_info = get_language_info(".rs").unwrap();
        assert_eq!(rust_info.name.as_ref(), "rust");
        assert!(rust_info.treesitter_info.is_some());

        let py_info = get_language_info(".py").unwrap();
        assert_eq!(py_info.name.as_ref(), "python");

        // Case insensitive
        let rust_upper = get_language_info(".RS").unwrap();
        assert_eq!(rust_upper.name.as_ref(), "rust");

        // Unknown extension
        assert!(get_language_info(".unknown").is_none());
    }

    #[test]
    fn test_detect_language() {
        assert_eq!(detect_language("test.rs"), Some("rust"));
        assert_eq!(detect_language("main.py"), Some("python"));
        assert_eq!(detect_language("app.js"), Some("javascript"));
        assert_eq!(detect_language("style.css"), Some("css"));
        assert_eq!(detect_language("style.scss"), Some("scss"));
        assert_eq!(detect_language("style.less"), Some("less"));
        assert_eq!(detect_language("App.svelte"), Some("svelte"));
        assert_eq!(detect_language("App.vue"), Some("vue"));
        assert_eq!(detect_language("script.jl"), Some("julia"));
        assert_eq!(detect_language("noextension"), None);
        assert_eq!(detect_language("unknown.xyz"), None);
    }

    #[test]
    fn test_scss_and_less_have_treesitter() {
        let css = get_language_info(".css").unwrap();
        assert_eq!(css.name.as_ref(), "css");
        assert!(css.treesitter_info.is_some());

        let scss = get_language_info(".scss").unwrap();
        assert_eq!(scss.name.as_ref(), "scss");
        assert!(scss.treesitter_info.is_some());
        assert!(!std::ptr::eq(css, scss));

        let less = get_language_info(".less").unwrap();
        assert_eq!(less.name.as_ref(), "less");
        assert!(less.treesitter_info.is_some());
        assert!(!std::ptr::eq(css, less));
    }

    #[test]
    fn test_svelte_and_vue_have_treesitter() {
        let svelte = get_language_info(".svelte").unwrap();
        assert_eq!(svelte.name.as_ref(), "svelte");
        assert!(svelte.treesitter_info.is_some());

        let vue = get_language_info(".vue").unwrap();
        assert_eq!(vue.name.as_ref(), "vue");
        assert!(vue.treesitter_info.is_some());
    }

    #[test]
    fn test_julia_has_treesitter() {
        let julia = get_language_info(".jl").unwrap();
        assert_eq!(julia.name.as_ref(), "julia");
        assert!(julia.treesitter_info.is_some());
    }

    #[test]
    fn test_dart_has_treesitter() {
        let dart = get_language_info(".dart").unwrap();
        assert_eq!(dart.name.as_ref(), "dart");
        assert!(dart.treesitter_info.is_some());
    }

    #[test]
    fn test_lua_has_treesitter() {
        let lua = get_language_info(".lua").unwrap();
        assert_eq!(lua.name.as_ref(), "lua");
        assert!(lua.treesitter_info.is_some());
    }
    #[test]
    fn test_nix_has_treesitter() {
        let nix = get_language_info(".nix").unwrap();
        assert_eq!(nix.name.as_ref(), "nix");
        assert!(nix.treesitter_info.is_some());
    }

    #[test]
    fn test_astro_has_treesitter() {
        let astro = get_language_info(".astro").unwrap();
        assert_eq!(astro.name.as_ref(), "astro");
        assert!(astro.treesitter_info.is_some());
    }
}
