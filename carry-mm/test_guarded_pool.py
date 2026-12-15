import asyncio
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from guarded_pool import guarded


class GuardTests(unittest.TestCase):
    def test_disk_reserve(self):
        async def fake(path, symbols, seconds, listener):
            listener([0,0,None,None,'scan'])
        for free in ([9], [20,9], [20,10]):
            listener = Mock()
            with self.subTest(free=free), patch('guarded_pool.shutil.disk_usage',
                    side_effect=[Mock(free=n) for n in free]), patch('guarded_pool.time') as clock:
                clock.monotonic.side_effect = [0,6]
                task = guarded(fake,10)(Path('example'),[],1,listener)
                if free[-1] < 10:
                    with self.assertRaisesRegex(OSError, 'low disk'):
                        asyncio.run(task)
                    listener.assert_not_called()
                else:
                    asyncio.run(task)
                    listener.assert_called_once()
