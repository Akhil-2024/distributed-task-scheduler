import unittest
from app.tasks import execute, backoff, fingerprint


class TaskTests(unittest.TestCase):
    def test_sum(self):
        self.assertEqual(execute("sum",{"numbers":[100,200,300]}),{"sum":600})
    def test_invalid(self):
        for value in ([],["1"],[True],[float("inf")]):
            with self.assertRaises(ValueError):
                execute("sum",{"numbers":value})
    def test_backoff(self):
        self.assertEqual([backoff(n) for n in (1,2,3,20)],[2,4,8,1024])
    def test_idempotency_fingerprint(self):
        self.assertEqual(fingerprint({"a":1,"b":2}),fingerprint({"b":2,"a":1}))
        self.assertNotEqual(fingerprint({"a":1}),fingerprint({"a":2}))
    def test_simulation(self):
        self.assertEqual(execute("send_email",{}),{"simulated_email":True})
        with self.assertRaises(ValueError):
            execute("fail",{})
