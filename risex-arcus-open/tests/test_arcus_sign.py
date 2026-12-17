"""Byte-for-byte verification of Python ArcusSigner against arcus-rwa-mm/src/auth/arcus_sign.rs."""
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from arcus_client import ArcusSigner
from common import scale_exact


class TestArcusSigner(unittest.TestCase):
    def _dummy_signer(self) -> ArcusSigner:
        return ArcusSigner("01" * 32, "0x0000000000000000000000000000000000000000", 0)

    def test_scheme1_place_order_matches_rust_vector(self) -> None:
        signer = self._dummy_signer()
        payload = signer.build_place_payload(
            market_id=19,
            price=Decimal("42.43"),
            quantity=Decimal("0.2356"),
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.0000001"),
            side="BUY",
            tif="ALO",
            reduce_only=False,
            good_til_time_us=1_796_442_312_334_467,
            client_id="probe-1af7e1c02de0",
            timestamp_ns=1_796_442_252_334_467_019,
        )
        canon, sig = signer.sign_scheme1(payload)
        self.assertEqual(
            canon,
            '{"ad":"0x0000000000000000000000000000000000000000","ai":0,"c":"probe-1af7e1c02de0",'
            '"ct":1796442252334467019,"g":1796442312334467000,"m":19,"op":1,"p":4243,"q":2356000,'
            '"r":0,"s":0,"t":3,"v":1}',
        )
        self.assertEqual(len(sig), 128)

    def test_scheme1_cancel_order_matches_rust_vector(self) -> None:
        signer = self._dummy_signer()
        payload = signer.build_cancel_payload(
            market_id=19,
            order_id=None,
            client_id="probe-1af7e1c02de0",
            timestamp_ns=1_796_442_252_335_467_019,
        )
        canon, sig = signer.sign_scheme1(payload)
        self.assertEqual(
            canon,
            '{"ad":"0x0000000000000000000000000000000000000000","ai":0,"c":"probe-1af7e1c02de0",'
            '"ct":1796442252335467019,"m":19,"op":2,"v":1}',
        )
        self.assertEqual(len(sig), 128)

    def test_rejects_non_multiple_price(self) -> None:
        with self.assertRaises(ValueError):
            scale_exact(Decimal("42.435"), Decimal("0.01"))

    def test_scheme2_sorts_keys_without_spaces(self) -> None:
        signer = self._dummy_signer()
        preimage, sig = signer.sign_scheme2(
            1_700_000_000_000_000_000,
            "scheduleCancel",
            {"z": 1, "a": {"d": True, "b": "X"}},
        )
        self.assertEqual(
            preimage,
            '1700000000000000000scheduleCancel{"a":{"b":"X","d":true},"z":1}',
        )
        self.assertEqual(len(sig), 128)


if __name__ == "__main__":
    unittest.main()
