"""Conservative buffer-headroom calculation edge cases; no services required."""

import importlib.util
import pathlib
import unittest

REPO=pathlib.Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location("buffer_budget",REPO/"agent/buffer_budget.py")
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class BudgetTest(unittest.TestCase):
    def test_constant_rate_headroom(self):
        self.assertEqual(module.estimate(1000,200,10)["estimated_seconds"],80)

    def test_free_disk_can_be_more_restrictive(self):
        self.assertEqual(module.estimate(1000,200,10,100)["estimated_seconds"],10)

    def test_over_limit_has_no_headroom(self):
        self.assertEqual(module.estimate(1000,1200,10)["estimated_seconds"],0)

    def test_zero_rate_does_not_claim_infinite_retention(self):
        self.assertIsNone(module.estimate(1000,0,0)["estimated_seconds"])

    def test_rejects_nonfinite_negative_and_zero_limit(self):
        for args in ((0,0,1),(-1,0,1),(100,-1,1),(100,0,-1),
                     (100,0,float("nan")),(100,0,float("inf")),(100,0,1,-1)):
            with self.subTest(args=args),self.assertRaises(ValueError):
                module.estimate(*args)


if __name__=="__main__":
    unittest.main()
