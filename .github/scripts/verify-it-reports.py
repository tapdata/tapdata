#!/usr/bin/env python3
"""
TapData L1/L2 集成测试声明式分类与 Failsafe 报告防假绿门禁脚本（借鉴 tapstate）。

提供两个子命令：
  1. check-classification：校验仓内所有 **/src/it/java/**/*IT.java 是否 100% 在
     .github/it-classification.json 中登记且无孤儿条目；
  2. verify-reports：逐条比对指定模块与策略的必跑清单与 failsafe-reports/TEST-*.xml，
     任何必跑项缺失（漏跑）、skipped > 0、failures > 0、errors > 0 或 executed == 0 均直接失败。
"""
import argparse
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

DEFAULT_CLASSIFICATION = Path('.github/it-classification.json')
VALID_LAYERS = {'tm-l1-lite', 'tm-l1', 'tm-l2', 'engine-l1', 'engine-l2'}
VALID_POLICIES = {'pr-required', 'pr-on-change', 'release-only'}
VALID_EDITIONS = {'oss', 'enterprise'}
ABSTRACT_CLASS_RE = re.compile(r'\babstract\s+class\b')


def resolve_confined_path(base_dir: Path, raw_path: Path, expected_suffix: str | None = None) -> Path:
    """Resolve raw_path strictly inside base_dir to prevent CLI path traversal."""
    base_real = os.path.realpath(str(base_dir))
    candidate = raw_path if raw_path.is_absolute() else Path(base_real) / raw_path
    target_real = os.path.realpath(str(candidate))
    if os.path.commonpath([base_real, target_real]) != base_real:
        raise ValueError(f'Path escapes allowed root ({base_real}): {raw_path}')
    resolved = Path(target_real)
    if expected_suffix and resolved.suffix.lower() != expected_suffix.lower():
        raise ValueError(f'Path must end with {expected_suffix}: {raw_path}')
    return resolved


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


def load_classification(path: Path, base_dir: Path) -> dict:
    base_real = Path(os.path.realpath(str(base_dir)))
    safe_path = resolve_confined_path(base_real, path, '.json')
    if not safe_path.is_relative_to(base_real):
        raise ValueError(f'Path escapes allowed root ({base_real}): {path}')
    data = json.loads(safe_path.read_text(encoding='utf-8'))
    if data.get('schema') != 1 or not isinstance(data.get('tests'), list):
        raise ValueError(f'Invalid classification schema in {safe_path}')
    return data


def check_classification(root: Path, classification_path: Path) -> list[str]:
    errors: list[str] = []
    safe_root = Path(os.path.realpath(str(root)))
    safe_cls = resolve_confined_path(safe_root, classification_path, '.json')
    discovered = discover_it_classes(safe_root)
    data = load_classification(safe_cls, safe_root)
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
        if layer not in VALID_LAYERS:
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


def verify_reports(
    classification_path: Path,
    reports_dir: Path,
    module: str,
    policies: set[str],
    edition: str,
    layers: set[str] | None = None,
    allow_skipped_mongo: bool = False,
    base_dir: Path | None = None,
) -> tuple[dict, list[str]]:
    base_root = Path(os.path.realpath(str(base_dir))) if base_dir is not None else Path(os.path.realpath(os.getcwd()))
    data = load_classification(classification_path, base_root)
    observed = parse_failsafe_reports(reports_dir)
    errors: list[str] = []

    expected = []
    for entry in data['tests']:
        if entry['module'] != module:
            continue
        if entry['policy'] not in policies:
            continue
        if edition not in entry.get('editions', []):
            continue
        if layers and entry['layer'] not in layers:
            continue
        if allow_skipped_mongo and entry.get('requires_mongo', False):
            continue
        expected.append(entry)

    if not expected:
        errors.append(
            f'Expected IT cohort is empty for module={module}, policies={sorted(policies)}, edition={edition}'
        )

    total_executed = 0
    for entry in expected:
        cls = entry['class']
        rec = observed.get(cls)
        if rec is None:
            errors.append(f'Missing required IT report (not executed): {cls}')
            continue
        executed = rec['tests'] - rec['skipped']
        total_executed += executed
        if rec['failures'] > 0 or rec['errors'] > 0:
            errors.append(
                f'Failed required IT: {cls} (tests={rec["tests"]}, failures={rec["failures"]}, errors={rec["errors"]})'
            )
        if rec['skipped'] > 0:
            errors.append(
                f'Skipped test forbidden in required IT: {cls} (tests={rec["tests"]}, skipped={rec["skipped"]})'
            )
        if executed <= 0:
            errors.append(f'Zero executed test cases in required IT: {cls}')

    summary = {
        'module': module,
        'edition': edition,
        'policies': sorted(policies),
        'expected_classes': len(expected),
        'observed_classes': len(observed),
        'total_executed_cases': total_executed,
        'violations': len(errors),
    }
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

    args = parser.parse_args(argv)
    workspace_root = Path(os.path.realpath(os.getcwd()))
    if args.command == 'check-classification':
        root = resolve_confined_path(workspace_root, args.root)
        cls_path = resolve_confined_path(root, args.classification, '.json')
        errors = check_classification(root, cls_path)
        if errors:
            for e in errors:
                print(f'ERROR: {e}', file=sys.stderr)
            return 1
        total = len(load_classification(cls_path, root)['tests'])
        print(json.dumps({'status': 'ok', 'classified_classes': total}, ensure_ascii=False))
        return 0

    cls_path = resolve_confined_path(workspace_root, args.classification, '.json')
    reports_dir = resolve_confined_path(workspace_root, args.reports)
    policies = {p.strip() for p in args.policies.split(',') if p.strip()}
    layers = {l.strip() for l in args.layers.split(',') if l.strip()} or None
    summary, errors = verify_reports(
        classification_path=cls_path,
        reports_dir=reports_dir,
        module=args.module,
        policies=policies,
        edition=args.edition,
        layers=layers,
        allow_skipped_mongo=args.allow_skipped_mongo,
        base_dir=workspace_root,
    )
    print(json.dumps(summary, ensure_ascii=False))
    if errors:
        for e in errors:
            print(f'ERROR: {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
