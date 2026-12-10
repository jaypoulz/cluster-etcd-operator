#!/usr/bin/env python3
"""Prepare the recorded CEO experiment without editing vendor or Go sources."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--goroot', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    roots = {'goroot': args.goroot.resolve(), 'repo': here.parents[1]}
    output = args.output.resolve()
    if any(output.is_relative_to(root) for root in roots.values()):
        parser.error('Use an output directory outside the checkout and Go SDK')
    inputs = json.loads((here / 'inputs.json').read_text())
    for entry in inputs['sources'] + inputs['template_sources']:
        path = roots[entry['root']] / entry['path']
        if hashlib.sha256(path.read_bytes()).hexdigest() != entry['sha256']:
            parser.error('Recorded input changed: ' + entry['path'])
    output.mkdir(parents=True, exist_ok=True)
    replacements = {}
    for entry in inputs['sources']:
        source = roots[entry['root']] / entry['path']
        target = output / entry['root'] / entry['path']
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())
        subprocess.run(['git', 'apply', '--no-index', '--whitespace=nowarn',
                        str(here / entry['patch'])], cwd=output / entry['root'], check=True)
        replacements[str(source)] = str(target)
    replacements[str(roots['goroot'] / 'src/reflect/ceo_interface_method_test.go')] = str(here / 'interface_metadata_test.go.in')
    for variant, mapping in [('control', {}), ('preserving', replacements)]:
        (output / (variant + '.json')).write_text(json.dumps({'Replace': mapping}, indent=2) + '\n')
    print('Prepared control.json and preserving.json in', output)


if __name__ == '__main__':
    main()
