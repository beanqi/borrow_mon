use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

const MAX_PROD_LINES_PER_FILE: usize = 350;
const BANNED_SYNC_TOKENS: &[&str] = &["Mutex", "RwLock", "DashMap", "dashmap", "parking_lot"];
const UNSAFE_SANDBOX_FILE: &str = "src/collectors/gate_soup.rs";

const HARNESS_DOC_LIMITS: &[(&str, usize)] = &[
    ("AGENTS.md", 60),
    ("ARCHITECTURE.md", 120),
    (".agents/skills/design-principles/SKILL.md", 80),
    (".agents/skills/project-goals/SKILL.md", 80),
    (".agents/skills/empirical-research/SKILL.md", 80),
    (".agents/skills/code-review/SKILL.md", 80),
];

enum ScanMode {
    Prod,
    PendingCfgTest,
    InCfgTest(usize),
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).unwrap_or_else(|e| panic!("failed to read {dir:?}: {e}"));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to read dir entry in {dir:?}: {e}"))
            .path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn strip_line_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_str = false;
    let mut escaped = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
        } else if b == b'"' {
            in_str = true;
        } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            return &line[..i];
        }
        i += 1;
    }
    line
}

fn brace_counts(code: &str) -> (usize, usize) {
    let open = code.bytes().filter(|&b| b == b'{').count();
    let close = code.bytes().filter(|&b| b == b'}').count();
    (open, close)
}

fn next_cfg_test_mode(code: &str) -> ScanMode {
    let (open, close) = brace_counts(code);
    if open > close {
        ScanMode::InCfgTest(open - close)
    } else if (open > 0 && open == close) || code.ends_with(';') {
        ScanMode::Prod
    } else {
        ScanMode::PendingCfgTest
    }
}

fn extract_production_lines(source: &str) -> Vec<(usize, &str)> {
    let mut mode = ScanMode::Prod;
    let mut prod_lines = Vec::new();

    for (idx, raw_line) in source.lines().enumerate() {
        let code = strip_line_comment(raw_line).trim();
        match mode {
            ScanMode::Prod => {
                if code.starts_with("#[cfg(test)]") {
                    mode = next_cfg_test_mode(code);
                } else {
                    prod_lines.push((idx + 1, code));
                }
            }
            ScanMode::PendingCfgTest => {
                mode = next_cfg_test_mode(code);
            }
            ScanMode::InCfgTest(depth) => {
                let (open, close) = brace_counts(code);
                let next_depth = (depth + open).saturating_sub(close);
                mode = if next_depth == 0 {
                    ScanMode::Prod
                } else {
                    ScanMode::InCfgTest(next_depth)
                };
            }
        }
    }

    prod_lines
}

fn contains_ident(code: &str, ident: &str) -> bool {
    code.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|tok| tok == ident)
}

fn scan_source_violations(rel_path: &str, source: &str, violations: &mut Vec<String>) {
    let prod_lines = extract_production_lines(source);
    if prod_lines.len() > MAX_PROD_LINES_PER_FILE {
        violations.push(format!(
            "{rel_path}: {} production lines exceeds limit of {MAX_PROD_LINES_PER_FILE} \
             (split module or delete dead logic before adding code)",
            prod_lines.len()
        ));
    }

    for (line_no, code) in prod_lines {
        for token in BANNED_SYNC_TOKENS {
            if code.contains(token) {
                violations.push(format!(
                    "{rel_path}:{line_no}: banned shared-state primitive `{token}` in `{code}` \
                     (use mpsc channels + single-writer Engine instead)"
                ));
            }
        }
        if rel_path != UNSAFE_SANDBOX_FILE
            && (code.contains("allow(unsafe_code)") || contains_ident(code, "unsafe"))
        {
            violations.push(format!(
                "{rel_path}:{line_no}: `unsafe` is strictly sandboxed to `{UNSAFE_SANDBOX_FILE}` \
                 (found `{code}`)"
            ));
        }
    }
}

#[test]
fn enforce_source_size_and_single_writer_rules() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    collect_rs_files(&root.join("src"), &mut files);
    files.sort();
    assert!(!files.is_empty(), "expected at least one .rs file in src/");

    let mut violations = Vec::new();
    for file in files {
        let rel = file
            .strip_prefix(root)
            .unwrap_or(&file)
            .display()
            .to_string();
        let content = fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", file.display()));
        scan_source_violations(&rel, &content, &mut violations);
    }

    assert!(
        violations.is_empty(),
        "Repository source hygiene check failed:\n- {}",
        violations.join("\n- ")
    );
}

#[test]
fn enforce_harness_docs_and_pre_commit_hook() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut violations = Vec::new();

    for (rel_path, max_lines) in HARNESS_DOC_LIMITS {
        let full_path = root.join(rel_path);
        match fs::read_to_string(&full_path) {
            Ok(content) => {
                let count = content.lines().count();
                if count > *max_lines {
                    violations.push(format!(
                        "{rel_path}: {count} lines exceeds anti-bloat cap of {max_lines} lines"
                    ));
                }
            }
            Err(e) => violations.push(format!("{rel_path}: missing required harness doc ({e})")),
        }
    }

    let hook_path = root.join(".githooks/pre-commit");
    match fs::metadata(&hook_path) {
        Ok(meta) => {
            if meta.permissions().mode() & 0o111 == 0 {
                violations.push(".githooks/pre-commit is not executable (chmod +x)".to_string());
            }
        }
        Err(e) => violations.push(format!(".githooks/pre-commit: missing git hook ({e})")),
    }

    assert!(
        violations.is_empty(),
        "Harness configuration hygiene failed:\n- {}",
        violations.join("\n- ")
    );
}

#[test]
fn scanner_ignores_cfg_test_and_comments_but_catches_prod_locks() {
    let clean_with_big_test = format!(
        "fn ok() {{}}\n// Mutex mentioned in comment only\n#[cfg(test)]\nmod tests {{\n{}\n    \
         fn t() {{ let _ = std::sync::Mutex::new(1); }}\n}}\n",
        "    // test line\n".repeat(400)
    );
    let mut clean_violations = Vec::new();
    scan_source_violations("src/sample.rs", &clean_with_big_test, &mut clean_violations);
    assert!(clean_violations.is_empty(), "{clean_violations:?}");

    let dirty_prod = "use tokio::sync::RwLock;\nfn bad() {}\n";
    let mut dirty_violations = Vec::new();
    scan_source_violations("src/bad.rs", dirty_prod, &mut dirty_violations);
    assert_eq!(dirty_violations.len(), 1);
    assert!(dirty_violations[0].contains("RwLock"));

    let unapproved_unsafe = "#[allow(unsafe_code)]\nunsafe fn leak() {}\n";
    let mut unsafe_violations = Vec::new();
    scan_source_violations("src/other.rs", unapproved_unsafe, &mut unsafe_violations);
    assert_eq!(unsafe_violations.len(), 2);

    let mut sandboxed_ok = Vec::new();
    scan_source_violations(UNSAFE_SANDBOX_FILE, unapproved_unsafe, &mut sandboxed_ok);
    assert!(sandboxed_ok.is_empty(), "{sandboxed_ok:?}");
}
