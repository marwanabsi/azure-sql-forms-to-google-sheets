import unittest
from unittest.mock import patch

import watcher


class DecisionTests(unittest.TestCase):
    def test_no_baseline_runs_flow_once_to_create_it(self):
        self.assertTrue(watcher.should_run_flow(39, None, 0))

    def test_nothing_new(self):
        self.assertFalse(watcher.should_run_flow(39, 39, 0))
        self.assertFalse(watcher.should_run_flow(38, 39, 0))

    def test_newer_submission_triggers(self):
        self.assertTrue(watcher.should_run_flow(40, 39, 0))

    def test_already_handled_id_does_not_retrigger(self):
        self.assertFalse(watcher.should_run_flow(40, 39, 40))
        self.assertTrue(watcher.should_run_flow(41, 39, 40))


class CycleTests(unittest.TestCase):
    def setUp(self):
        self.state = watcher.WatchState(last_heartbeat=10**9)
        self.sleeps = []
        for name, value in (("latest_submission_id", 40), ("read_watermark", 39)):
            p = patch.object(watcher, name, return_value=value)
            setattr(self, name, p.start())
            self.addCleanup(p.stop)
        p = patch.object(watcher, "run_flow")
        self.run_flow = p.start()
        self.addCleanup(p.stop)

    def cycle(self, now=1000.0):
        watcher.check_once(self.state, now, sleep=self.sleeps.append)

    def test_new_submission_waits_for_answers_then_runs_flow(self):
        self.cycle()
        self.assertEqual(self.sleeps, [watcher.SETTLE_SECONDS])
        self.run_flow.assert_called_once()
        self.assertEqual(self.state.attempted_id, 40)

    def test_second_cycle_does_not_run_flow_again(self):
        self.cycle()
        self.cycle()
        self.run_flow.assert_called_once()

    def test_no_new_submission_does_nothing(self):
        self.latest_submission_id.return_value = 39
        self.cycle()
        self.run_flow.assert_not_called()
        self.assertEqual(self.sleeps, [])

    def test_failed_flow_backs_off_and_does_not_hammer(self):
        self.run_flow.side_effect = RuntimeError("boom")
        self.cycle()
        self.assertEqual(self.run_flow.call_count, 1)
        self.assertEqual(self.state.attempted_id, 0)
        self.assertEqual(self.state.backoff, watcher.BACKOFF_START * 2)
        self.cycle()
        self.cycle()
        self.assertEqual(self.run_flow.call_count, 1)

    def test_backoff_resets_after_success(self):
        self.state.backoff = 480.0
        self.cycle()
        self.assertEqual(self.state.backoff, watcher.BACKOFF_START)

    def test_backoff_is_capped(self):
        self.run_flow.side_effect = RuntimeError("boom")
        self.state.backoff = watcher.BACKOFF_MAX
        self.cycle()
        self.assertEqual(self.state.backoff, watcher.BACKOFF_MAX)

    def test_watcher_uses_configured_recipients_only(self):
        from email_notifications import EMAIL_TO
        self.assertEqual(watcher.RECIPIENTS, list(EMAIL_TO))


if __name__ == "__main__":
    unittest.main()
