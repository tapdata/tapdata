#!/usr/bin/env python3
"""
TapData L1/L2 集成测试声明式分类、动态选类与 Failsafe 报告防假绿门禁脚本（兼容开源与闭源双格式）。

支持两种 .github/it-classification.json 格式：
  - 开源仓格式：{"schema": 1, "tests": [{"module", "class", "layer", "policy", "editions", ...}]}
  - 闭源仓格式：{"schemaVersion": 1, "modules": {"<mod>": {"sourceRoots": [...], "classes": {"<fqcn>": {"tier", "domain", "policy", "requiresExternalDb"}}}}}

提供三个子命令：
  1. check-classification：校验仓内所有 **/src/it/java/**/*IT.java 是否 100% 登记且无孤儿条目；
  2. list-classes：按模块、策略、版本与 git diff 变更计算精确实跑类清单（供 Maven -Dit.test）；
  3. verify-reports：逐条比对预期类清单与 failsafe-reports/TEST-*.xml，阻断漏跑/跳过/失败/非法 XFAIL，并汇总覆盖率。
"""
import argparse
from dataclasses import dataclass
import json
import os
import re
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

DEFAULT_CLASSIFICATION = Path('.github/it-classification.json')
VALID_LAYERS = {
    'tm-l1-lite',
    'tm-l1',
    'tm-l1-mongo',
    'tm-l2',
    'tm-enterprise-l1-lite',
    'tm-enterprise-l1',
    'tm-enterprise-l2',
    'engine-l1-lite',
    'engine-l1',
    'engine-l2',
    'iengine-enterprise-l1-lite',
    'iengine-enterprise-l1',
    'iengine-enterprise-l2',
}
VALID_ENTERPRISE_TIERS = {'L1-lite', 'L1', 'L2'}
VALID_POLICIES = {'pr-required', 'pr-on-change', 'release-only'}
VALID_EDITIONS = {'oss', 'enterprise'}
XFAIL_WRAPPERS = frozenset((
    'expectKnownDefectAssertion',
    'expectKnownDefectException',
    'expectKnownDefect',
))
JAVA_DECL_KEYWORDS = frozenset(('void', 'boolean', 'int', 'long', 'String', 'Object', 'T'))
DEFECT_TOKEN_RE = re.compile(r'(?:\bTAP-\d{1,10}\b|\b[A-Z]{1,16}-DEF-\d{1,10}\b|#\d{1,10}\b)')


@dataclass(frozen=True)
class VerifyOptions:
    layers: set[str] | None = None
    allow_skipped_mongo: bool = False
    root: Path | None = None
    forbid_xfail: bool = False
    forbid_defect_refs: set[str] | None = None
    jacoco_xml_path: Path | None = None
    changed_files: list[str] | None = None
    include_changed_on_change: bool = False
    exclude_policies: set[str] | None = None
    expected_classes: set[str] | None = None
    allow_empty: bool = False


def _scan_closed(source: str, start: int, closer: str) -> int:
    end = source.find(closer, start)
    return len(source) if end < 0 else end + len(closer)


def _scan_quoted(source: str, pos: int, quote: str) -> int:
    n = len(source)
    i = pos + 1
    while i < n:
        ch = source[i]
        if ch == '\\':
            i += 2
        elif ch == quote:
            return i + 1
        else:
            i += 1
    return n


def _scan_text_block(source: str, pos: int) -> int:
    n = len(source)
    i = pos + 3
    while i < n:
        if source[i] == '\\':
            i += 2
        elif source.startswith('"""', i):
            return i + 3
        else:
            i += 1
    return n


def _scan_ident_end(source: str, pos: int) -> int:
    n = len(source)
    i = pos + 1
    while i < n and (source[i].isalnum() or source[i] in ('_', '$')):
        i += 1
    return i


def _scan_java_token(source: str, pos: int) -> tuple[str, int]:
    if source.startswith('//', pos):
        end = source.find('\n', pos + 2)
        return 'COMMENT', (len(source) if end < 0 else end)
    if source.startswith('/*', pos):
        return 'COMMENT', _scan_closed(source, pos + 2, '*/')
    if source.startswith('"""', pos):
        return 'TEXTBLOCK', _scan_text_block(source, pos)
    ch = source[pos]
    if ch == '"':
        return 'STRING', _scan_quoted(source, pos, '"')
    if ch == "'":
        return 'CHAR', _scan_quoted(source, pos, "'")
    if ch.isalpha() or ch in ('_', '$'):
        return 'IDENT', _scan_ident_end(source, pos)
    return 'SYM', pos + 1


def _lex_java_code_tokens(source: str) -> list[tuple[str, str, int]]:
    """Lex Java source into non-comment tokens (kind, text, line_no) in linear O(N) time."""
    tokens: list[tuple[str, str, int]] = []
    n = len(source)
    pos = 0
    line_no = 1
    while pos < n:
        ch = source[pos]
        if ch.isspace():
            if ch == '\n':
                line_no += 1
            pos += 1
            continue
        kind, end = _scan_java_token(source, pos)
        text = source[pos:end]
        if kind != 'COMMENT':
            tokens.append((kind, text, line_no))
        line_no += text.count('\n')
        pos = end
    return tokens


def _is_valid_defect_ref(ref: str) -> bool:
    return bool(DEFECT_TOKEN_RE.search(ref))


def _validate_xfail_invocation(
    tokens: list[tuple[str, str, int]],
    idx: int,
    file_name: str,
) -> tuple[str | None, str | None]:
    """Validate token sequence starting at wrapper IDENT; return (valid_ref, error_msg)."""
    _, wrapper, line_no = tokens[idx]
    if idx + 2 >= len(tokens):
        return None, f'{file_name}:L{line_no} {wrapper}(...) truncated invocation'
    arg_kind, arg_text, _ = tokens[idx + 2]
    next_sep = tokens[idx + 3] if idx + 3 < len(tokens) else None
    is_single_literal_arg = arg_kind == 'STRING' and next_sep is not None and next_sep[1] in (',', ')')
    if not is_single_literal_arg:
        return None, f'{file_name}:L{line_no} {wrapper}(...) must pass a single string literal defect ref'
    defect_ref = arg_text[1:-1].strip()
    if not _is_valid_defect_ref(defect_ref):
        return None, f'{file_name}:L{line_no} {wrapper}("{defect_ref}") missing valid defect ID (#N / DEF-N / TAP-N)'
    return defect_ref, None


def _is_xfail_call_at(tokens: list[tuple[str, str, int]], idx: int) -> bool:
    kind, text, _ = tokens[idx]
    if kind != 'IDENT' or text not in XFAIL_WRAPPERS:
        return False
    if idx + 1 >= len(tokens) or tokens[idx + 1][1] != '(':
        return False
    return not (idx > 0 and tokens[idx - 1][0] == 'IDENT' and tokens[idx - 1][1] in JAVA_DECL_KEYWORDS)


def scan_xfail_calls(source_file: Path) -> tuple[list[str], list[str]]:
    """Lex-scan Java code for expectKnownDefect* invocations; ignore comments and plain string literals."""
    raw = source_file.read_text(encoding='utf-8', errors='ignore')
    if 'expectKnownDefect' not in raw:
        return [], []
    tokens = _lex_java_code_tokens(raw)
    refs: list[str] = []
    invalid: list[str] = []
    for idx in range(len(tokens)):
        if not _is_xfail_call_at(tokens, idx):
            continue
        ref, err = _validate_xfail_invocation(tokens, idx, source_file.name)
        if err:
            invalid.append(err)
        elif ref:
            refs.append(ref)
    return refs, invalid


def extract_xfail_refs(source_file: Path) -> list[str]:
    refs, _ = scan_xfail_calls(source_file)
    return refs


def defect_ref_tokens(ref: str) -> set[str]:
    cleaned = ref.strip()
    tokens = {cleaned}
    if 'tapdata-baseit#' in cleaned:
        tokens.add('#' + cleaned.split('tapdata-baseit#', 1)[1])
    if '/' in cleaned:
        tokens.add(cleaned.rsplit('/', 1)[-1])
    tokens.update(DEFECT_TOKEN_RE.findall(cleaned))
    return tokens


def resolve_source_root(classification_path: Path, root: Path | None) -> Path | None:
    if root is not None:
        return root.resolve()
    resolved = classification_path.resolve()
    return resolved.parent.parent if resolved.parent.name == '.github' else None


def find_it_source_file(root: Path | None, module: str, fqcn: str) -> Path | None:
    if root is None:
        return None
    candidate = root / module / 'src/it/java' / f"{fqcn.replace('.', '/')}.java"
    return candidate if candidate.is_file() else None


def _is_abstract_java_class(source: str, expected_class_name: str) -> bool:
    """Detect an actual top-level `abstract class <ExpectedName>` declaration while ignoring comments, strings, and inner classes."""
    tokens = _lex_java_code_tokens(source)
    for idx in range(len(tokens) - 2):
        k0, t0, _ = tokens[idx]
        k1, t1, _ = tokens[idx + 1]
        k2, t2, _ = tokens[idx + 2]
        if k0 == 'IDENT' and t0 == 'abstract' and k1 == 'IDENT' and t1 == 'class' and k2 == 'IDENT' and t2 == expected_class_name:
            return True
    return False


def discover_it_classes(root: Path) -> dict[tuple[str, str], Path]:
    found: dict[tuple[str, str], Path] = {}
    for path in sorted(root.glob('**/src/it/java/**/*IT.java')):
        content = path.read_text(encoding='utf-8', errors='ignore')
        if _is_abstract_java_class(content, path.stem):
            continue
        rel = path.relative_to(root).as_posix()
        parts = rel.split('/src/it/java/', 1)
        if len(parts) != 2:
            continue
        module, java_rel = parts[0], parts[1]
        found[(module, java_rel[:-5].replace('/', '.'))] = path
    return found


def _normalize_enterprise_modules(modules: dict[str, Any], path: Path) -> list[dict]:
    normalized: list[dict] = []
    for mod_name, mod_cfg in modules.items():
        classes = (mod_cfg or {}).get('classes', {})
        if not isinstance(classes, dict):
            raise ValueError(f'Invalid classes map for module "{mod_name}" in {path}')
        for fqcn, raw_meta in classes.items():
            meta = raw_meta or {}
            tier = str(meta.get('tier', '')).strip()
            triggers = [str(t).strip() for t in (meta.get('triggers') or []) if str(t).strip()]
            weight = meta['weight'] if 'weight' in meta else 1
            normalized.append({
                'module': mod_name.strip(),
                'class': fqcn.strip(),
                'tier': tier,
                'layer': f'{mod_name}-{tier.lower()}' if tier else '',
                'policy': str(meta.get('policy', '')).strip(),
                'triggers': triggers,
                'editions': ['enterprise'],
                'requires_mongo': bool(meta.get('requiresExternalDb', False)),
                'weight': weight,
            })
    return normalized


def load_classification(path: Path) -> dict:
    resolved = path.resolve()
    if resolved.suffix.lower() != '.json':
        raise ValueError(f'Classification path must be a .json file: {path}')
    raw = json.loads(resolved.read_text(encoding='utf-8'))
    if raw.get('schema') == 1 and isinstance(raw.get('tests'), list):
        return {'format': 'oss-v1', 'tests': raw['tests']}
    if raw.get('schemaVersion') == 1 and isinstance(raw.get('modules'), dict):
        return {'format': 'enterprise-v1', 'tests': _normalize_enterprise_modules(raw['modules'], path)}
    raise ValueError(f'Invalid classification schema in {path}')


def _validate_classification_entry(
    idx: int, entry: dict, fmt: str, declared: set[tuple[str, str]]
) -> list[str]:
    errors: list[str] = []
    module = entry.get('module', '').strip()
    cls = entry.get('class', '').strip()
    if not module or not cls:
        return [f'Entry #{idx}: missing module or class']
    key = (module, cls)
    if key in declared:
        errors.append(f'Duplicate classification entry: {module}:{cls}')
    declared.add(key)

    if fmt == 'enterprise-v1':
        tier = entry.get('tier', '')
        if tier not in VALID_ENTERPRISE_TIERS:
            errors.append(f'Invalid tier "{tier}" for {module}:{cls}')
    elif entry.get('layer', '').strip() not in VALID_LAYERS:
        errors.append(f'Invalid layer "{entry.get("layer", "").strip()}" for {module}:{cls}')

    policy = entry.get('policy', '').strip()
    if policy not in VALID_POLICIES:
        errors.append(f'Invalid policy "{policy}" for {module}:{cls}')
    editions = entry.get('editions', [])
    if not editions or any(e not in VALID_EDITIONS for e in editions):
        errors.append(f'Invalid editions {editions} for {module}:{cls}')
    weight = entry.get('weight', 1)
    if isinstance(weight, bool) or not isinstance(weight, int) or weight < 1:
        errors.append(f'Invalid weight {weight!r} for {module}:{cls} (must be integer >= 1)')
    return errors


def check_classification(root: Path, classification_path: Path) -> list[str]:
    errors: list[str] = []
    discovered = discover_it_classes(root)
    data = load_classification(classification_path)
    declared: set[tuple[str, str]] = set()
    for idx, entry in enumerate(data['tests']):
        errors.extend(_validate_classification_entry(idx, entry, data['format'], declared))

    for module, cls in sorted(set(discovered.keys()) - declared):
        errors.append(f'Unclassified IT class (must register in {classification_path.name}): {module}:{cls}')
    for module, cls in sorted(declared - set(discovered.keys())):
        errors.append(f'Stale classification entry (source file not found): {module}:{cls}')
    return errors


def parse_failsafe_reports(reports_dir: Path) -> dict[str, dict[str, int]]:
    observed: dict[str, dict[str, int]] = {}
    if not reports_dir.is_dir():
        return observed
    for xml_file in sorted(reports_dir.glob('TEST-*.xml')):
        root = ET.parse(xml_file).getroot()
        cls = root.attrib.get('name', '').strip()
        if not cls:
            continue
        cur = observed.setdefault(cls, {'tests': 0, 'failures': 0, 'errors': 0, 'skipped': 0})
        cur['tests'] += int(root.attrib.get('tests', '0'))
        cur['failures'] += int(root.attrib.get('failures', '0'))
        cur['errors'] += int(root.attrib.get('errors', '0'))
        cur['skipped'] += int(root.attrib.get('skipped', '0'))
    return observed


def parse_jacoco_xml(jacoco_xml_path: Path) -> dict[str, dict[str, Any]] | None:
    if not jacoco_xml_path.is_file():
        return None
    root = ET.parse(jacoco_xml_path).getroot()
    counters: dict[str, dict[str, Any]] = {}
    for counter in root.findall('counter'):
        ctype = (counter.attrib.get('type') or '').strip().lower()
        if ctype not in ('line', 'branch', 'instruction', 'method', 'class'):
            continue
        missed = int(counter.attrib.get('missed', '0'))
        covered = int(counter.attrib.get('covered', '0'))
        total = missed + covered
        pct = round((covered / total) * 100.0, 2) if total > 0 else 0.0
        counters[ctype] = {'covered': covered, 'missed': missed, 'total': total, 'pct': pct}
    return counters or None


def render_summary_markdown(summary: dict, errors: list[str]) -> str:
    status = 'PASS' if not errors else f'FAIL ({len(errors)} violations)'
    lines = [
        f"### IT Verification Summary — `{summary['module']}` ({summary['edition']})",
        '',
        '| 指标 | 实证值 |',
        '|---|---|',
        f"| 状态 | **{status}** |",
        f"| 策略 | `{', '.join(summary['policies'])}` |",
        f"| 预期/实跑 IT 类 | `{summary['expected_classes']}` / `{summary['observed_classes']}` |",
        f"| 实跑用例数 | `{summary['total_executed_cases']}` |",
        f"| 硬通过类 / 含 XFAIL 类 (调用点) | `{summary['hard_pass_classes']}` / `{summary['xfail_classes']}` (`{summary['xfail_callsites']}`) |",
    ]
    cov = summary.get('coverage') or {}
    for key, label in (('line', '行覆盖率 (Line)'), ('branch', '分支覆盖率 (Branch)'), ('instruction', '指令覆盖率 (Instruction)')):
        if key in cov:
            c = cov[key]
            lines.append(f"| {label} | `{c['pct']:.2f}%` (`{c['covered']}/{c['total']}`) |")
    if summary.get('xfail_details'):
        lines.extend(['', '**残留 XFAIL 明细**：', ''])
        for cls, refs in sorted(summary['xfail_details'].items()):
            lines.append(f"- `{cls}`: {', '.join(f'`{r}`' for r in refs)}")
    if errors:
        lines.extend(['', '**门禁失败项**：', ''])
        lines.extend(f'- {err}' for err in errors)
    lines.append('')
    return '\n'.join(lines)


def _glob_step(norm_pat: str, idx: int) -> tuple[str, int]:
    ch = norm_pat[idx]
    if ch == '*':
        if idx + 1 < len(norm_pat) and norm_pat[idx + 1] == '*':
            if idx + 2 < len(norm_pat) and norm_pat[idx + 2] == '/':
                return '(?:.*/)?', idx + 3
            return '.*', idx + 2
        return '[^/]*', idx + 1
    if ch == '?':
        return '[^/]', idx + 1
    return re.escape(ch), idx + 1


def _normalize_rel_path(value: str) -> str:
    norm = value.replace('\\', '/')
    while norm.startswith('./') or norm.startswith('/'):
        norm = norm[2:] if norm.startswith('./') else norm[1:]
    return norm


def glob_matches(rel_path: str, pattern: str) -> bool:
    norm_path = _normalize_rel_path(rel_path)
    norm_pat = _normalize_rel_path(pattern)
    regex_parts: list[str] = ['^']
    idx = 0
    while idx < len(norm_pat):
        piece, idx = _glob_step(norm_pat, idx)
        regex_parts.append(piece)
    regex_parts.append('$')
    return re.match(''.join(regex_parts), norm_path) is not None


def load_changed_files(changed_files_path: Path | None) -> list[str]:
    if changed_files_path is None:
        return []
    resolved = changed_files_path.resolve()
    if resolved.suffix.lower() != '.txt':
        raise ValueError(f'Changed files path must be a .txt file: {changed_files_path}')
    allowed_roots = [Path.cwd().resolve(), Path(tempfile.gettempdir()).resolve()]
    runner_temp = os.environ.get('RUNNER_TEMP')
    if runner_temp:
        allowed_roots.append(Path(runner_temp).resolve())
    if not any(resolved.is_relative_to(base) for base in allowed_roots):
        raise ValueError(f'Changed files path outside allowed roots: {changed_files_path}')
    if not resolved.is_file():
        return []
    raw_bytes = resolved.read_bytes()
    decoded = raw_bytes.decode('utf-8', errors='ignore')
    parts = decoded.split('\x00') if '\x00' in decoded else decoded.splitlines()
    items: list[str] = []
    for raw in parts:
        line = _normalize_rel_path(raw.strip())
        if line and not line.startswith('#'):
            items.append(line)
    return items


def entry_source_rel_path(entry: dict) -> str:
    return f"{entry['module']}/src/it/java/{entry['class'].replace('.', '/')}.java"


def _entry_in_scope(
    entry: dict,
    module: str,
    edition: str,
    layers: set[str] | None,
    allow_skipped_mongo: bool,
    excluded: set[str],
) -> bool:
    if entry['module'] != module or edition not in entry.get('editions', []):
        return False
    if layers and entry['layer'] not in layers:
        return False
    if allow_skipped_mongo and entry.get('requires_mongo', False):
        return False
    return entry['policy'] not in excluded


def _entry_matches_changes(entry: dict, changed: list[str], changed_set: set[str]) -> bool:
    if not changed:
        return False
    if entry_source_rel_path(entry) in changed_set:
        return True
    if entry['policy'] != 'pr-on-change':
        return False
    return any(glob_matches(f, pat) for pat in (entry.get('triggers') or []) for f in changed)


def apply_shard(entries: list[dict], shard_index: int | None, shard_total: int | None) -> list[dict]:
    if shard_index is None and shard_total is None:
        return entries
    if shard_index is None or shard_total is None:
        raise ValueError('--shard-index and --shard-total must be provided together')
    if shard_total < 1 or shard_index < 1 or shard_index > shard_total:
        raise ValueError(f'Invalid shard specification: {shard_index}/{shard_total}')
    if any(int(e.get('weight', 1) or 1) > 1 for e in entries):
        weighted = sorted(entries, key=lambda e: (-int(e.get('weight', 1) or 1), e['module'], e['class']))
        buckets: list[list[dict]] = [[] for _ in range(shard_total)]
        loads = [0] * shard_total
        for entry in weighted:
            target = min(range(shard_total), key=lambda i: (loads[i], len(buckets[i]), i))
            buckets[target].append(entry)
            loads[target] += int(entry.get('weight', 1) or 1)
        return sorted(buckets[shard_index - 1], key=lambda e: (e['module'], e['class']))
    ordered = sorted(entries, key=lambda e: (e['module'], e['class']))
    return [e for idx, e in enumerate(ordered) if (idx % shard_total) == (shard_index - 1)]


def filter_expected_entries(
    classification_path: Path,
    module: str,
    policies: set[str],
    edition: str,
    layers: set[str] | None = None,
    allow_skipped_mongo: bool = False,
    changed_files: list[str] | None = None,
    include_changed_on_change: bool = False,
    exclude_policies: set[str] | None = None,
) -> list[dict]:
    data = load_classification(classification_path)
    changed = [_normalize_rel_path(f.strip()) for f in (changed_files or []) if f.strip()]
    changed_set = set(changed)
    excluded = exclude_policies or set()
    expected: list[dict] = []
    for entry in data['tests']:
        if not _entry_in_scope(entry, module, edition, layers, allow_skipped_mongo, excluded):
            continue
        if entry['policy'] in policies or (include_changed_on_change and _entry_matches_changes(entry, changed, changed_set)):
            expected.append(entry)
    return expected


def _resolve_expected_entries(
    classification_path: Path,
    module: str,
    policies: set[str],
    edition: str,
    opts: VerifyOptions,
) -> tuple[list[dict], list[str]]:
    if opts.expected_classes is None:
        return (
            filter_expected_entries(
                classification_path=classification_path,
                module=module,
                policies=policies,
                edition=edition,
                layers=opts.layers,
                allow_skipped_mongo=opts.allow_skipped_mongo,
                changed_files=opts.changed_files,
                include_changed_on_change=opts.include_changed_on_change,
                exclude_policies=opts.exclude_policies,
            ),
            [],
        )
    all_entries = filter_expected_entries(
        classification_path=classification_path,
        module=module,
        policies=VALID_POLICIES,
        edition=edition,
        layers=opts.layers,
        allow_skipped_mongo=opts.allow_skipped_mongo,
    )
    by_class = {e['class']: e for e in all_entries}
    expected: list[dict] = []
    errors: list[str] = []
    for cls in sorted(opts.expected_classes):
        if cls in by_class:
            expected.append(by_class[cls])
        else:
            errors.append(f'Expected IT class not registered in {classification_path.name} for {module}/{edition}: {cls}')
    return expected, errors


def _check_single_report(cls: str, rec: dict[str, int] | None) -> tuple[int, bool, list[str]]:
    if rec is None:
        return 0, True, [f'Missing required IT report (not executed): {cls}']
    executed = rec['tests'] - rec['skipped']
    errs: list[str] = []
    if rec['failures'] > 0 or rec['errors'] > 0:
        errs.append(f'Failed required IT: {cls} (tests={rec["tests"]}, failures={rec["failures"]}, errors={rec["errors"]})')
    if rec['skipped'] > 0:
        errs.append(f'Skipped test forbidden in required IT: {cls} (tests={rec["tests"]}, skipped={rec["skipped"]})')
    if executed <= 0:
        errs.append(f'Zero executed test cases in required IT: {cls}')
    return executed, bool(errs), errs


def _check_xfail_for_class(
    cls: str,
    src_file: Path | None,
    forbid_xfail: bool,
    forbidden_tokens: set[str],
) -> tuple[bool, list[str], list[str]]:
    """Return (scanned, valid_refs, errors)."""
    if src_file is None:
        if forbid_xfail or forbidden_tokens:
            return False, [], [f'Cannot scan XFAIL source for {cls} (pass --root pointing to repository root)']
        return False, [], []
    refs, invalid_calls = scan_xfail_calls(src_file)
    errs = [f'Invalid XFAIL call in {cls}: {msg}' for msg in invalid_calls]
    if refs and forbid_xfail:
        errs.append(f'XFAIL forbidden in required IT: {cls} ({", ".join(refs)})')
    if refs and forbidden_tokens:
        matched = [r for r in refs if defect_ref_tokens(r) & forbidden_tokens]
        if matched:
            errs.append(f'Forbidden defect XFAIL still present in {cls}: {", ".join(matched)}')
    return True, refs, errs


def _accumulate_entry(
    entry: dict,
    observed: dict[str, dict[str, int]],
    source_root: Path | None,
    opts: VerifyOptions,
    forbidden_tokens: set[str],
    counters: dict[str, Any],
    errors: list[str],
) -> None:
    cls = entry['class']
    rec = observed.get(cls)
    executed, class_failed, report_errs = _check_single_report(cls, rec)
    counters['total_executed'] += executed
    errors.extend(report_errs)
    if rec is None:
        return
    src_file = find_it_source_file(source_root, entry['module'], cls)
    scanned, refs, xfail_errs = _check_xfail_for_class(cls, src_file, opts.forbid_xfail, forbidden_tokens)
    errors.extend(xfail_errs)
    if not scanned:
        return
    counters['source_scanned'] += 1
    if refs:
        counters['xfail_classes'] += 1
        counters['xfail_callsites'] += len(refs)
        counters['xfail_details'][cls] = refs
    elif not class_failed and not xfail_errs:
        counters['hard_pass'] += 1


def verify_reports(
    classification_path: Path,
    reports_dir: Path,
    module: str,
    policies: set[str],
    edition: str,
    options: VerifyOptions | None = None,
    **kwargs: Any,
) -> tuple[dict, list[str]]:
    if options is not None and kwargs:
        raise TypeError(f'Cannot pass both options and keyword overrides: {sorted(kwargs)}')
    opts = options if options is not None else VerifyOptions(**kwargs)
    observed = parse_failsafe_reports(reports_dir)
    source_root = resolve_source_root(classification_path, opts.root)
    forbidden_tokens = {r.strip() for r in (opts.forbid_defect_refs or set()) if r.strip()}
    expected, errors = _resolve_expected_entries(classification_path, module, policies, edition, opts)

    if not expected and not opts.allow_empty:
        errors.append(f'Expected IT cohort is empty for module={module}, policies={sorted(policies)}, edition={edition}')

    counters: dict[str, Any] = {
        'total_executed': 0,
        'source_scanned': 0,
        'hard_pass': 0,
        'xfail_classes': 0,
        'xfail_callsites': 0,
        'xfail_details': {},
    }
    for entry in expected:
        _accumulate_entry(entry, observed, source_root, opts, forbidden_tokens, counters, errors)

    coverage = parse_jacoco_xml(opts.jacoco_xml_path) if opts.jacoco_xml_path is not None else None
    if opts.jacoco_xml_path is not None and coverage is None:
        errors.append(f'Missing or invalid JaCoCo XML report (no coverage counters): {opts.jacoco_xml_path}')
    summary: dict[str, Any] = {
        'module': module,
        'edition': edition,
        'policies': sorted(policies),
        'expected_classes': len(expected),
        'observed_classes': len(observed),
        'total_executed_cases': counters['total_executed'],
        'source_scanned_classes': counters['source_scanned'],
        'hard_pass_classes': counters['hard_pass'],
        'xfail_classes': counters['xfail_classes'],
        'xfail_callsites': counters['xfail_callsites'],
        'xfail_details': counters['xfail_details'],
        'violations': len(errors),
    }
    if coverage is not None:
        summary['coverage'] = coverage
    return summary, errors


def _csv_set(raw: str) -> set[str]:
    return {p.strip() for p in raw.split(',') if p.strip()}


def _add_common_selection_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument('--classification', type=Path, default=DEFAULT_CLASSIFICATION)
    parser.add_argument('--module', required=True)
    parser.add_argument('--policies', default='pr-required', help='Comma-separated policies')
    parser.add_argument('--layers', default='', help='Optional comma-separated layers filter')
    parser.add_argument('--edition', default='oss', choices=sorted(VALID_EDITIONS))
    parser.add_argument('--allow-skipped-mongo', action='store_true', help='Exclude requires_mongo=true classes')
    parser.add_argument('--changed-files-file', type=Path, default=None, help='File listing changed repo-relative paths')
    parser.add_argument('--include-changed-on-change', action='store_true', help='Include matching pr-on-change and changed *IT.java')
    parser.add_argument('--exclude-policies', default='', help='Comma-separated policies to exclude')
    parser.add_argument('--allow-empty', action='store_true', help='Allow empty expected cohort')


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='TapData IT classification & anti-fake-green verifier')
    sub = parser.add_subparsers(dest='command', required=True)

    p_check = sub.add_parser('check-classification', help='Verify all *IT.java files are registered')
    p_check.add_argument('--root', type=Path, default=Path('.'))
    p_check.add_argument('--classification', type=Path, default=DEFAULT_CLASSIFICATION)

    p_verify = sub.add_parser('verify-reports', help='Verify failsafe XML reports against required cohort')
    _add_common_selection_args(p_verify)
    p_verify.add_argument('--reports', type=Path, required=True)
    p_verify.add_argument('--root', type=Path, default=None, help='Repository root for XFAIL source scan')
    p_verify.add_argument('--forbid-xfail', action='store_true', help='Fail if any expected IT class contains expectKnownDefect*')
    p_verify.add_argument('--forbid-defect-refs', default='', help='Comma-separated forbidden defect refs/IDs')
    p_verify.add_argument('--jacoco-xml', type=Path, default=None, help='Optional path to jacoco.xml')
    p_verify.add_argument('--summary-markdown', type=Path, default=None, help='Optional path to append Markdown summary')
    p_verify.add_argument('--expected-classes', default='', help='Optional comma-separated explicit class list')

    p_list = sub.add_parser('list-classes', help='Print comma-separated IT classes for -Dit.test')
    _add_common_selection_args(p_list)
    p_list.add_argument('--shard-index', type=int, default=None, help='1-based shard index for parallel runners')
    p_list.add_argument('--shard-total', type=int, default=None, help='Total shard count for parallel runners')
    return parser


def _cmd_check_classification(args: argparse.Namespace) -> int:
    root = args.root.resolve()
    cls_path = args.classification if args.classification.is_absolute() else root / args.classification
    errors = check_classification(root, cls_path)
    if errors:
        for err in errors:
            print(f'ERROR: {err}', file=sys.stderr)
        return 1
    data = load_classification(cls_path)
    print(json.dumps({'status': 'ok', 'format': data['format'], 'classified_classes': len(data['tests'])}, ensure_ascii=False))
    return 0


def _cmd_list_classes(args: argparse.Namespace) -> int:
    entries = filter_expected_entries(
        classification_path=args.classification,
        module=args.module,
        policies=_csv_set(args.policies),
        edition=args.edition,
        layers=_csv_set(args.layers) or None,
        allow_skipped_mongo=args.allow_skipped_mongo,
        changed_files=load_changed_files(args.changed_files_file),
        include_changed_on_change=args.include_changed_on_change,
        exclude_policies=_csv_set(args.exclude_policies) or None,
    )
    entries = apply_shard(entries, args.shard_index, args.shard_total)
    if not entries:
        if args.allow_empty:
            return 0
        print(f'ERROR: No IT classes matched module={args.module}, edition={args.edition}', file=sys.stderr)
        return 1
    print(','.join(e['class'] for e in entries))
    return 0


def _cmd_verify_reports(args: argparse.Namespace) -> int:
    opts = VerifyOptions(
        layers=_csv_set(args.layers) or None,
        allow_skipped_mongo=args.allow_skipped_mongo,
        root=args.root,
        forbid_xfail=args.forbid_xfail,
        forbid_defect_refs=_csv_set(args.forbid_defect_refs) or None,
        jacoco_xml_path=args.jacoco_xml,
        changed_files=load_changed_files(args.changed_files_file),
        include_changed_on_change=args.include_changed_on_change,
        exclude_policies=_csv_set(args.exclude_policies) or None,
        expected_classes=_csv_set(args.expected_classes) or None,
        allow_empty=args.allow_empty,
    )
    summary, errors = verify_reports(
        classification_path=args.classification,
        reports_dir=args.reports,
        module=args.module,
        policies=_csv_set(args.policies),
        edition=args.edition,
        options=opts,
    )
    if args.summary_markdown is not None:
        args.summary_markdown.parent.mkdir(parents=True, exist_ok=True)
        with args.summary_markdown.open('a', encoding='utf-8') as fp:
            fp.write('\n' + render_summary_markdown(summary, errors))
    print(json.dumps(summary, ensure_ascii=False))
    if errors:
        for err in errors:
            print(f'ERROR: {err}', file=sys.stderr)
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    dispatch = {
        'check-classification': _cmd_check_classification,
        'list-classes': _cmd_list_classes,
        'verify-reports': _cmd_verify_reports,
    }
    return dispatch[args.command](args)


if __name__ == '__main__':
    sys.exit(main())
