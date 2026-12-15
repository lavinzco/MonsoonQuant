"""Generate a self-contained local dashboard for paired stress experiments."""
import argparse
import json
from pathlib import Path


class Trace:
    """Keep representative actual scans, merging adjacent buckets as tapes grow."""
    def __init__(self, limit=160):
        if limit < 2 or limit % 2:
            raise ValueError('trace block limit must be even and at least two')
        self.limit = limit
        self.width = 1
        self.count = 0
        self.blocks = []

    @staticmethod
    def compact(rows):
        valid = [r for r in rows if r[1] is not None]
        missing = [r for r in rows if r[1] is None]
        keep = {rows[0], rows[-1]}
        if valid:
            keep.add(min(valid, key=lambda r: r[1]))
            keep.add(max(valid, key=lambda r: r[1]))
            keep.add(max(valid, key=lambda r: r[2]))
        if missing:
            keep.update([missing[0], missing[-1]])
        for i in (3, 4):
            keep.add(max(rows, key=lambda r: r[i]))
        return sorted(keep, key=lambda r: r[0])

    def add(self, row, high):
        equity = row['equity']
        point = (row['epoch'], equity, None if equity is None else high-equity,
                 row['reserved']/100, row['unhedged'])
        if self.count % self.width == 0:
            if len(self.blocks) >= self.limit:
                self.blocks = [self.compact(a+b) for a,b in zip(self.blocks[::2], self.blocks[1::2])]
                self.width *= 2
            self.blocks.append([])
        block = self.blocks[-1]
        block.append(point)
        if len(block) >= 24:
            self.blocks[-1] = self.compact(block)
        self.count += 1

    def export(self):
        return [row for block in self.blocks for row in self.compact(block)]


def generate(folder, traces=None, output=None):
    target = output or folder/'dashboard.html'
    summary = json.loads((folder/'summary.json').read_text(encoding='utf8'))
    scores = summary['scenarios']
    if not scores or any('pair' not in r for r in scores):
        raise ValueError('expected stress.py paired scenarios')
    for pair in {r['pair'] for r in scores}:
        group = [r for r in scores if r['pair']==pair]
        if len(group)!=2 or {r['mode'] for r in group} != {'rotate','fixed'}:
            raise ValueError('missing control for '+pair)
    if traces is None:
        path = folder/'traces.json'
        traces = json.loads(path.read_text(encoding='utf8')) if path.exists() else {}
    summary['traces'] = traces
    payload = json.dumps(summary, ensure_ascii=False, allow_nan=False,
                         separators=(',', ':')).replace('<', r'\u003c')
    template = Path(__file__).with_name('dashboard.html').read_text(encoding='utf-8-sig')
    with target.open('x', encoding='utf8') as f:
        f.write(template.replace('__DATA__', payload))
    return target


def publish(folder, cases):
    traces = {c.name: c.trace.export() for c in cases}
    with (folder/'traces.json').open('x', encoding='utf8') as f:
        json.dump(traces, f, allow_nan=False, separators=(',', ':'))
    return generate(folder, traces)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folder', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    print(generate(args.folder, output=args.output))
