import json
import tempfile
import unittest
from pathlib import Path

from dashboard import Trace, generate


class DashboardTests(unittest.TestCase):
    def test_trace_extremes(self):
        trace = Trace(4)
        for t in range(10001):
            equity = {23: None, 30: 10015, 44: 9991}.get(t, 10000)
            trace.add(dict(epoch=t, equity=equity, reserved=300 if t==61 else 0,
                           unhedged=95 if t==62 else 0), 10015 if t>=30 else 10000)
        points = trace.export()
        self.assertLessEqual(len(points), 36)
        self.assertEqual(points, sorted(set(points)))
        by_time = {p[0]: p[1:] for p in points}
        self.assertEqual(points[0][0], 0)
        self.assertEqual(points[-1][0], 10000)
        self.assertEqual(by_time[23][:2], (None,None))
        self.assertEqual(by_time[30][0], 10015)
        self.assertEqual(by_time[44][1], 24)
        self.assertEqual(by_time[61][2], 3)
        self.assertEqual(by_time[62][3], 95)

    def test_offline_and_legacy(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            source = folder/'summary.json'
            summary = dict(scenarios=[dict(pair='P000',mode=m) for m in ('rotate','fixed')],
                           markets=[dict(symbol='</script>')], feeds=[])
            source.write_text(json.dumps(summary))
            html = generate(folder).read_text(encoding='utf8')
            self.assertNotIn('__DATA__', html)
            self.assertNotIn('<script src', html)
            payload = json.loads(html.split('id="data">')[1].split('</script>')[0])
            self.assertEqual(payload['traces'], {})
            self.assertEqual(payload['markets'], summary['markets'])
            with self.assertRaises(FileExistsError):
                generate(folder)
            summary['scenarios'].pop()
            source.write_text(json.dumps(summary))
            with self.assertRaisesRegex(ValueError, 'missing control'):
                generate(folder, output=folder/'other.html')
