"""A stale queue snapshot must not turn into a completed-drain verdict."""
import datetime as dt
import unittest

from drain_native_scale import fresh_queue, parse_offsets


class DrainObservationTest(unittest.TestCase):
    def component(self, **updates):
        details = {'sampledAt': dt.datetime.now(dt.timezone.utc).isoformat(), 'lag': 0}
        details.update(updates)
        return {'status': 'UP', 'details': details}

    def test_failed_monitor_with_old_zero_lag_is_rejected(self):
        component = self.component(error='TimeoutException')
        component['status'] = 'DOWN'
        with self.assertRaises(ValueError):
            fresh_queue(component)

    def test_repeated_or_stale_zero_lag_is_rejected(self):
        component = self.component()
        _, stamp = fresh_queue(component)
        with self.assertRaises(ValueError):
            fresh_queue(component, stamp)
        old = (stamp-dt.timedelta(minutes=1)).isoformat()
        with self.assertRaises(ValueError):
            fresh_queue(self.component(sampledAt=old))

    def test_offset_checkpoint_consistency(self):
        self.assertEqual(parse_offsets('oht-store-v1 oht.logs.v1 2 7 10 3 - - -')[2]['lag'], 3)
        with self.assertRaises(ValueError):
            parse_offsets('oht-store-v1 oht.logs.v1 2 7 10 4 - - -')


if __name__ == '__main__':
    unittest.main()
