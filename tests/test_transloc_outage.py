"""
Test when a TransLoc outage pushes "down" and "back" to the phone.
"""

import unittest

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import app


class TranslocOutageWatchTest(unittest.TestCase):
    def test_one_or_two_failures_stay_quiet(self):
        w = app.TranslocOutageWatch(threshold=3)
        self.assertFalse(w.failed(100.0))
        self.assertFalse(w.failed(105.0))
        self.assertIsNone(w.succeeded())

    def test_down_once_then_back_with_start_time(self):
        w = app.TranslocOutageWatch(threshold=3)
        self.assertFalse(w.failed(100.0))
        self.assertFalse(w.failed(105.0))
        self.assertTrue(w.failed(110.0))
        self.assertFalse(w.failed(115.0))  # pushed once per outage
        self.assertEqual(w.succeeded(), (100.0, 4))
        self.assertIsNone(w.succeeded())

    def test_rearms_after_recovery(self):
        w = app.TranslocOutageWatch(threshold=2)
        w.failed(1.0)
        self.assertTrue(w.failed(2.0))
        w.succeeded()
        self.assertFalse(w.failed(10.0))
        self.assertTrue(w.failed(11.0))


class W2WBackPushTest(unittest.TestCase):
    def setUp(self):
        self.sent = []
        self._orig_send, self._orig_task = app.send_ntfy, app.asyncio.create_task
        app.send_ntfy = lambda message, **kw: self.sent.append((kw.get("title"), message))
        app.asyncio.create_task = lambda result: result
        app._w2w_outage = app.TranslocOutageWatch(threshold=1)

    def tearDown(self):
        app.send_ntfy, app.asyncio.create_task = self._orig_send, self._orig_task

    def test_no_push_while_down_one_push_when_back(self):
        app.note_w2w_poll(RuntimeError("403"), now=1000.0)
        app.note_w2w_poll(RuntimeError("403"), now=1300.0)
        self.assertEqual(self.sent, [])
        app.note_w2w_poll(None, now=1600.0)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0][0], "W2W is back")
        self.assertIn("2 failed polls", self.sent[0][1])
        app.note_w2w_poll(None, now=1900.0)
        self.assertEqual(len(self.sent), 1)

    def test_healthy_polls_never_push(self):
        app.note_w2w_poll(None, now=1.0)
        app.note_w2w_poll(None, now=2.0)
        self.assertEqual(self.sent, [])


if __name__ == "__main__":
    unittest.main()
