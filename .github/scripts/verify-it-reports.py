#!/usr/bin/env python3
"""
TapData L1/L2 集成测试声明式分类与 Failsafe 报告防假绿门禁脚本（兼容开源与闭源双格式）。

支持两种 .github/it-classification.json 格式：
  - 开源仓格式：{"schema": 1, "tests": [{"module", "class", "layer", "policy", "editions", ...}]}
  - 闭源仓格式：{"schemaVersion": 1, "modules": {"<mod>": {"sourceRoots": [...], "classes": {"<fqcn>": {"tier", "domain", "policy", "requiresExternalDb"}}}}}

提供两个子命令：
  1. check-classification：校验仓内所有 **/src/it/java/**/*IT.java 是否 100% 登记且无孤儿条目；
  2. verify-reports：逐条比对指定模块与策略的必跑清单与 failsafe-reports/TEST-*.xml，
     任何必跑项缺失（漏跑）、skipped > 0、failures > 0、errors > 0 或 executed == 0 均直接失败。
"""
import argparse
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
ABSTRACT_CLASS_RE = re.compile(r'\babstract\s+class\b')
XFAIL_WRAPPERS = (
    'expectKnownDefectAssertion',
    'expectKnownDefectException',
    'expectKnownDefect',
)
XFAIL_CALL_RE = re.compile(
    r'(?:\b[A-Za-z_]\w*\s*\.\s*)?\b('
    + '|'.join(XFAIL_WRAPPERS)
    + r')\s*\(\s*"([^"]+)"',
    re.S,
)


def extract_xfail_refs(source_file: Path) -> list[str]:
    content = source_file.read_text(encoding='utf-8', errors='ignore')
    if 'expectKnownDefect' not in content:
        return []
    refs: list[str] = []
    for match in XFAIL_CALL_RE.finditer(content):
        defect_ref = match.group(2).strip()
        if '#' not in defect_ref and 'DEF-' not in defect_ref:
            continue
        refs.append(defect_ref)
    return refs


def defect_ref_tokens(ref: str) -> set[str]:
    cleaned = ref.strip()
    tokens = {cleaned}
    if 'tapdata-baseit#' in cleaned:
        tokens.add('#' + cleaned.split('tapdata-baseit#', 1)[1])
    if '/' in cleaned:
        tokens.add(cleaned.rsplit('/', 1)[-1])
    return tokens


def resolve_source_root(classification_path: Path, root: Path | None) -> Path | None:
    if root is not None:
        return root.resolve()
    resolved = classification_path.resolve()
    if resolved.parent.name == '.github':
        return resolved.parent.parent
    return None


def find_it_source_file(root: Path | None, module: str, fqcn: str) -> Path | None:
    if root is None:
        return None
    candidate = root / module / 'src/it/java' / f"{fqcn.replace('.', '/')}.java"
    return candidate if candidate.is_file() else None


def discover_it_classes(root: Path) -> dict[tuple[str, str], Path]:
    found: dict[tuple[str, str], Path] = {}
    for path in sorted(root.glob('**/src/it/java/**/*IT.java')):
        content = path.read_text(encoding='utf-8', errors='ignore')
        if ABSTRACT_CLASS_RE.search(content):
            continue
        rel = path.relative_to(root).as_posix()
        parts = rel.split('/src/it/java/', 1)
        if len(parts) != 2:
            continue
        module, java_rel = parts[0], parts[1]
        fqcn = java_rel[:-5].replace('/', '.')
        found[(module, fqcn)] = path
    return found


def load_classification(path: Path) -> dict:
    resolved = path.resolve()
    if resolved.suffix.lower() != '.json':
        raise ValueError(f'Classification path must be a .json file: {path}')
    raw = json.loads(resolved.read_text(encoding='utf-8'))
    if raw.get('schema') == 1 and isinstance(raw.get('tests'), list):
        return {'format': 'oss-v1', 'tests': raw['tests']}
    if raw.get('schemaVersion') == 1 and isinstance(raw.get('modules'), dict):
        normalized: list[dict] = []
        for mod_name, mod_cfg in raw['modules'].items():
            classes = (mod_cfg or {}).get('classes', {})
            if not isinstance(classes, dict):
                raise ValueError(f'Invalid classes map for module "{mod_name}" in {path}')
            for fqcn, meta in classes.items():
                meta = meta or {}
                tier = str(meta.get('tier', '')).strip()
                layer = f'{mod_name}-{tier.lower()}' if tier else ''
                normalized.append({
                    'module': mod_name.strip(),
                    'class': fqcn.strip(),
                    'tier': tier,
                    'layer': layer,
                    'policy': str(meta.get('policy', '')).strip(),
                    'triggers': [str(t).strip() for t in (meta.get('triggers') or []) if str(t).strip()],
                    'editions': ['enterprise'],
                    'requires_mongo': bool(meta.get('requiresExternalDb', False)),
                })
        return {'format': 'enterprise-v1', 'tests': normalized}
    raise ValueError(f'Invalid classification schema in {path}')


def check_classification(root: Path, classification_path: Path) -> list[str]:
    errors: list[str] = []
    discovered = discover_it_classes(root)
    data = load_classification(classification_path)
    fmt = data['format']
    declared: set[tuple[str, str]] = set()

    for idx, entry in enumerate(data['tests']):
        module = entry.get('module', '').strip()
        cls = entry.get('class', '').strip()
        layer = entry.get('layer', '').strip()
        policy = entry.get('policy', '').strip()
        editions = entry.get('editions', [])
        if not module or not cls:
            errors.append(f'Entry #{idx}: missing module or class')
            continue
        key = (module, cls)
        if key in declared:
            errors.append(f'Duplicate classification entry: {module}:{cls}')
        declared.add(key)
        if fmt == 'enterprise-v1':
            tier = entry.get('tier', '')
            if tier not in VALID_ENTERPRISE_TIERS:
                errors.append(f'Invalid tier "{tier}" for {module}:{cls}')
        elif layer not in VALID_LAYERS:
            errors.append(f'Invalid layer "{layer}" for {module}:{cls}')
        if policy not in VALID_POLICIES:
            errors.append(f'Invalid policy "{policy}" for {module}:{cls}')
        if not editions or any(e not in VALID_EDITIONS for e in editions):
            errors.append(f'Invalid editions {editions} for {module}:{cls}')

    missing = sorted(set(discovered.keys()) - declared)
    stale = sorted(declared - set(discovered.keys()))
    for module, cls in missing:
        errors.append(f'Unclassified IT class (must register in {classification_path.name}): {module}:{cls}')
    for module, cls in stale:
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
        tests = int(root.attrib.get('tests', '0'))
        failures = int(root.attrib.get('failures', '0'))
        errors = int(root.attrib.get('errors', '0'))
        skipped = int(root.attrib.get('skipped', '0'))
        prev = observed.get(cls)
        if prev is None:
            observed[cls] = {
                'tests': tests,
                'failures': failures,
                'errors': errors,
                'skipped': skipped,
            }
        else:
            prev['tests'] += tests
            prev['failures'] += failures
            prev['errors'] += errors
            prev['skipped'] += skipped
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
    cov = summary.get('coverage')
    if cov:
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
        for err in errors:
            lines.append(f'- {err}')
    lines.append('')
    return '\n'.join(lines)


def glob_matches(rel_path: str, pattern: str) -> bool:
    norm_path = rel_path.replace('\\', '/').lstrip('./')
    norm_pat = pattern.replace('\\', '/').lstrip('./')
    regex_parts: list[str] = ['^']
    i = 0
    while i < len(norm_pat):
        ch = norm_pat[i]
        if ch == '*':
            if i + 1 < len(norm_pat) and norm_pat[i + 1] == '*':
                if i + 2 < len(norm_pat) and norm_pat[i + 2] == '/':
                    regex_parts.append('(?:.*/)?')
                    i += 3
                else:
                    regex_parts.append('.*')
                    i += 2
            else:
                regex_parts.append('[^/]*')
                i += 1
        elif ch == '?':
            regex_parts.append('[^/]')
            i += 1
        else:
            regex_parts.append(re.escape(ch))
            i += 1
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
    items: list[str] = []
    for raw in resolved.read_text(encoding='utf-8', errors='ignore').splitlines():
        line = raw.strip().replace('\\', '/').lstrip('./')
        if line and not line.startswith('#'):
            items.append(line)
    return items


def entry_source_rel_path(entry: dict) -> str:
    return f"{entry['module']}/src/it/java/{entry['class'].replace('.', '/')}.java"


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
    changed = [f.replace('\\', '/').lstrip('./') for f in (changed_files or []) if f.strip()]
    changed_set = set(changed)
    excluded = exclude_policies or set()
    expected: list[dict] = []
    for entry in data['tests']:
        if entry['module'] != module:
            continue
        if edition not in entry.get('editions', []):
            continue
        if layers and entry['layer'] not in layers:
            continue
        if allow_skipped_mongo and entry.get('requires_mongo', False):
            continue
        pol = entry['policy']
        if pol in excluded:
            continue
        matched = pol in policies
        if not matched and include_changed_on_change and changed:
            if entry_source_rel_path(entry) in changed_set:
                matched = True
            elif pol == 'pr-on-change':
                for pat in entry.get('triggers') or []:
                    if any(glob_matches(f, pat) for f in changed):
                        matched = True
                        break
        if matched:
            expected.append(entry)
    return expected


def verify_reports(
    classification_path: Path,
    reports_dir: Path,
    module: str,
    policies: set[str],
    edition: str,
    layers: set[str] | None = None,
    allow_skipped_mongo: bool = False,
    root: Path | None = None,
    forbid_xfail: bool = False,
    forbid_defect_refs: set[str] | None = None,
    jacoco_xml_path: Path | None = None,
    changed_files: list[str] | None = None,
    include_changed_on_change: bool = False,
    exclude_policies: set[str] | None = None,
    expected_classes: set[str] | None = None,
    allow_empty: bool = False,
) -> tuple[dict, list[str]]:
    observed = parse_failsafe_reports(reports_dir)
    source_root = resolve_source_root(classification_path, root)
    forbidden_tokens = {r.strip() for r in (forbid_defect_refs or set()) if r.strip()}
    errors: list[str] = []

    if expected_classes is not None:
        all_entries = filter_expected_entries(
            classification_path=classification_path,
            module=module,
            policies=VALID_POLICIES,
            edition=edition,
            layers=layers,
            allow_skipped_mongo=allow_skipped_mongo,
        )
        by_class = {e['class']: e for e in all_entries}
        expected = []
        for cls in sorted(expected_classes):
            if cls in by_class:
                expected.append(by_class[cls])
            else:
                errors.append(f'Expected IT class not registered in {classification_path.name} for {module}/{edition}: {cls}')
    else:
        expected = filter_expected_entries(
            classification_path=classification_path,
            module=module,
            policies=policies,
            edition=edition,
            layers=layers,
            allow_skipped_mongo=allow_skipped_mongo,
            changed_files=changed_files,
            include_changed_on_change=include_changed_on_change,
            exclude_policies=exclude_policies,
        )

    if not expected and not allow_empty:
        errors.append(
            f'Expected IT cohort is empty for module={module}, policies={sorted(policies)}, edition={edition}'
        )

    total_executed = 0
    source_scanned_classes = 0
    hard_pass_classes = 0
    xfail_classes = 0
    xfail_callsites = 0
    xfail_details: dict[str, list[str]] = {}
    for entry in expected:
        cls = entry['class']
        rec = observed.get(cls)
        if rec is None:
            errors.append(f'Missing required IT report (not executed): {cls}')
            continue
        executed = rec['tests'] - rec['skipped']
        total_executed += executed
        class_failed = False
        if rec['failures'] > 0 or rec['errors'] > 0:
            errors.append(
                f'Failed required IT: {cls} (tests={rec["tests"]}, failures={rec["failures"]}, errors={rec["errors"]})'
            )
            class_failed = True
        if rec['skipped'] > 0:
            errors.append(
                f'Skipped test forbidden in required IT: {cls} (tests={rec["tests"]}, skipped={rec["skipped"]})'
            )
            class_failed = True
        if executed <= 0:
            errors.append(f'Zero executed test cases in required IT: {cls}')
            class_failed = True

        src_file = find_it_source_file(source_root, entry['module'], cls)
        if src_file is None:
            if forbid_xfail or forbidden_tokens:
                errors.append(
                    f'Cannot scan XFAIL source for {cls} (pass --root pointing to repository root)'
                )
            continue

        source_scanned_classes += 1
        refs = extract_xfail_refs(src_file)
        if refs:
            xfail_classes += 1
            xfail_callsites += len(refs)
            xfail_details[cls] = refs
            if forbid_xfail:
                errors.append(f'XFAIL forbidden in required IT: {cls} ({", ".join(refs)})')
            if forbidden_tokens:
                matched = [r for r in refs if defect_ref_tokens(r) & forbidden_tokens]
                if matched:
                    errors.append(f'Forbidden defect XFAIL still present in {cls}: {", ".join(matched)}')
        elif not class_failed:
            hard_pass_classes += 1

    coverage = parse_jacoco_xml(jacoco_xml_path) if jacoco_xml_path is not None else None
    summary = {
        'module': module,
        'edition': edition,
        'policies': sorted(policies),
        'expected_classes': len(expected),
        'observed_classes': len(observed),
        'total_executed_cases': total_executed,
        'source_scanned_classes': source_scanned_classes,
        'hard_pass_classes': hard_pass_classes,
        'xfail_classes': xfail_classes,
        'xfail_callsites': xfail_callsites,
        'xfail_details': xfail_details,
        'violations': len(errors),
    }
    if coverage is not None:
        summary['coverage'] = coverage
    return summary, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='TapData IT classification & anti-fake-green verifier')
    sub = parser.add_subparsers(dest='command', required=True)

    p_check = sub.add_parser('check-classification', help='Verify all *IT.java files are registered')
    p_check.add_argument('--root', type=Path, default=Path('.'))
    p_check.add_argument('--classification', type=Path, default=DEFAULT_CLASSIFICATION)

    p_verify = sub.add_parser('verify-reports', help='Verify failsafe XML reports against required cohort')
    p_verify.add_argument('--classification', type=Path, default=DEFAULT_CLASSIFICATION)
    p_verify.add_argument('--reports', type=Path, required=True)
    p_verify.add_argument('--module', required=True)
    p_verify.add_argument('--policies', default='pr-required', help='Comma-separated policies')
    p_verify.add_argument('--layers', default='', help='Optional comma-separated layers filter')
    p_verify.add_argument('--edition', default='oss', choices=sorted(VALID_EDITIONS))
    p_verify.add_argument('--allow-skipped-mongo', action='store_true',
                          help='Exclude requires_mongo=true classes (for non-Mongo lite lane only)')
    p_verify.add_argument('--root', type=Path, default=None,
                          help='Repository root for XFAIL source scan (auto-inferred when classification is under .github/)')
    p_verify.add_argument('--forbid-xfail', action='store_true',
                          help='Fail if any expected IT class still contains expectKnownDefect* calls')
    p_verify.add_argument('--forbid-defect-refs', default='',
                          help='Comma-separated defect refs/IDs forbidden from remaining in expected IT sources')
    p_verify.add_argument('--jacoco-xml', type=Path, default=None,
                          help='Optional path to jacoco.xml to include line/branch/instruction coverage metrics')
    p_verify.add_argument('--summary-markdown', type=Path, default=None,
                          help='Optional path (e.g. $GITHUB_STEP_SUMMARY) to append a concise Markdown summary')
    p_verify.add_argument('--changed-files-file', type=Path, default=None,
                          help='Optional file listing changed repo-relative paths (one per line)')
    p_verify.add_argument('--include-changed-on-change', action='store_true',
                          help='Include pr-on-change entries matching triggers and any changed *IT.java itself')
    p_verify.add_argument('--exclude-policies', default='',
                          help='Comma-separated policies to exclude (e.g. pr-required for a dedicated L2 job)')
    p_verify.add_argument('--expected-classes', default='',
                          help='Optional comma-separated explicit class list (must match -Dit.test verbatim)')
    p_verify.add_argument('--allow-empty', action='store_true',
                          help='Do not fail when expected cohort is empty (for trigger-only jobs)')

    p_list = sub.add_parser('list-classes', help='Print comma-separated IT classes matching module/policies/edition for -Dit.test')
    p_list.add_argument('--classification', type=Path, default=DEFAULT_CLASSIFICATION)
    p_list.add_argument('--module', required=True)
    p_list.add_argument('--policies', default='pr-required', help='Comma-separated policies (empty allowed with --include-changed-on-change)')
    p_list.add_argument('--layers', default='', help='Optional comma-separated layers filter')
    p_list.add_argument('--edition', default='oss', choices=sorted(VALID_EDITIONS))
    p_list.add_argument('--allow-skipped-mongo', action='store_true',
                        help='Exclude requires_mongo=true classes')
    p_list.add_argument('--changed-files-file', type=Path, default=None,
                        help='Optional file listing changed repo-relative paths (one per line)')
    p_list.add_argument('--include-changed-on-change', action='store_true',
                        help='Include pr-on-change entries matching triggers and any changed *IT.java itself')
    p_list.add_argument('--exclude-policies', default='',
                        help='Comma-separated policies to exclude')
    p_list.add_argument('--allow-empty', action='store_true',
                        help='Print empty string and exit 0 when no IT classes match')

    args = parser.parse_args(argv)
    if args.command == 'check-classification':
        root = args.root.resolve()
        cls_path = args.classification if args.classification.is_absolute() else root / args.classification
        errors = check_classification(root, cls_path)
        if errors:
            for e in errors:
                print(f'ERROR: {e}', file=sys.stderr)
            return 1
        data = load_classification(cls_path)
        print(json.dumps({'status': 'ok', 'format': data['format'], 'classified_classes': len(data['tests'])}, ensure_ascii=False))
        return 0

    if args.command == 'list-classes':
        policies = {p.strip() for p in args.policies.split(',') if p.strip()}
        layers = {l.strip() for l in args.layers.split(',') if l.strip()} or None
        exclude_policies = {p.strip() for p in args.exclude_policies.split(',') if p.strip()} or None
        changed_files = load_changed_files(args.changed_files_file)
        entries = filter_expected_entries(
            classification_path=args.classification,
            module=args.module,
            policies=policies,
            edition=args.edition,
            layers=layers,
            allow_skipped_mongo=args.allow_skipped_mongo,
            changed_files=changed_files,
            include_changed_on_change=args.include_changed_on_change,
            exclude_policies=exclude_policies,
        )
        if not entries:
            if args.allow_empty:
                return 0
            print(
                f'ERROR: No IT classes matched module={args.module}, policies={sorted(policies)}, edition={args.edition}',
                file=sys.stderr,
            )
            return 1
        print(','.join(e['class'] for e in entries))
        return 0

    policies = {p.strip() for p in args.policies.split(',') if p.strip()}
    layers = {l.strip() for l in args.layers.split(',') if l.strip()} or None
    exclude_policies = {p.strip() for p in args.exclude_policies.split(',') if p.strip()} or None
    forbid_refs = {r.strip() for r in args.forbid_defect_refs.split(',') if r.strip()} or None
    expected_classes = ({c.strip() for c in args.expected_classes.split(',') if c.strip()}
                        if args.expected_classes.strip() else None)
    changed_files = load_changed_files(args.changed_files_file)
    summary, errors = verify_reports(
        classification_path=args.classification,
        reports_dir=args.reports,
        module=args.module,
        policies=policies,
        edition=args.edition,
        layers=layers,
        allow_skipped_mongo=args.allow_skipped_mongo,
        root=args.root,
        forbid_xfail=args.forbid_xfail,
        forbid_defect_refs=forbid_refs,
        jacoco_xml_path=args.jacoco_xml,
        changed_files=changed_files,
        include_changed_on_change=args.include_changed_on_change,
        exclude_policies=exclude_policies,
        expected_classes=expected_classes,
        allow_empty=args.allow_empty,
    )
    if args.summary_markdown is not None:
        args.summary_markdown.parent.mkdir(parents=True, exist_ok=True)
        with args.summary_markdown.open('a', encoding='utf-8') as fp:
            fp.write('\n' + render_summary_markdown(summary, errors))
    print(json.dumps(summary, ensure_ascii=False))
    if errors:
        for e in errors:
            print(f'ERROR: {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
