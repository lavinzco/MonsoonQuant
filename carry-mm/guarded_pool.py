"""Offline-account live feed runner with a free-space floor on the output volume."""
import argparse
import asyncio
from pathlib import Path
import shutil
import time

import pool


def guarded(capture, floor_bytes):
    async def run(path, symbols, seconds, listener):
        last = None

        def check():
            nonlocal last
            now = time.monotonic()
            if last is None or now-last >= 5:
                last = now
                free = shutil.disk_usage(path.parent).free
                if free < floor_bytes:
                    raise OSError(f'low disk: {free} bytes free, reserve {floor_bytes}')

        def consume(event):
            check()
            listener(event)

        check()
        await capture(path, symbols, seconds, consume)
    return run


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('out', type=Path)
    parser.add_argument('--seconds', type=int, required=True)
    parser.add_argument('--reserve-mib', type=int, default=2304)
    a = parser.parse_args()
    if min(a.seconds, a.reserve_mib) <= 0:
        parser.error('positive duration and reserve required')
    a.live = True
    a.symbols = pool.SYMBOLS
    a.hours, a.slots, a.usd, a.cap, a.risk = 24, 3, 100, 1000, 200
    a.light_fee, a.slip = 0, 1
    pool.capture = guarded(pool.capture, a.reserve_mib*1024**2)
    asyncio.run(pool.run(a))
