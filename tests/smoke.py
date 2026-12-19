"""Run against a live, idle deployment with at least one free slot."""

import json
import sys
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:8000"
EXAMPLE = (Path(__file__).resolve().parents[1] / "examples/job.json").read_bytes()


class SmokeTest(unittest.TestCase):
    def request(self, path, method="GET", body=None, expected=200):
        req = Request(BASE + path, method=method, data=body, headers={"Content-Type": "application/json"})

        try:
            response = urlopen(req, timeout=5)
        except HTTPError as exc:
            response = exc

        with response:
            self.assertEqual(response.status, expected, f"{method} {path}")

            if expected >= 400:
                return

            data = json.load(response)

            if method == "POST":
                self.assertEqual(response.headers["Location"], "/jobs/" + data["id"])
                self.assertEqual(data["status"], "ACCEPTED")

            if method == "GET":
                self.assertEqual(response.headers["Cache-Control"], "no-store")

            return data

    def wait(self, path, target):
        deadline = time.monotonic() + 30

        while time.monotonic() < deadline:
            job = self.request(path)

            if job["status"] == target:
                return job

            self.assertNotIn(job["status"], ("FAILED", "CANCELLED", "DONE"), job)
            time.sleep(0.2)

        self.fail(f"Timeout waiting for {target} at {path}, last status {job['status']}")

    def submit(self, body):
        job = self.request("/jobs", "POST", body, 202)

        return "/jobs/" + job["id"]

    def setUp(self):
        self.before = self.request("/quota")
        self.assertGreater(self.before["available"], 0, self.before)

    def tearDown(self):
        self.assertEqual(self.request("/quota"), self.before)

    def test_invalid_input_and_worker_failure(self):
        self.request("/jobs/" + str(uuid4()), expected=404)
        self.request("/jobs", "POST", b'{"csv":"a,a"}', 422)
        self.request("/jobs", "POST", b'{"csv":"a\\u0000b"}', 422)

        path = self.submit(b'{"csv":"a,b"}')
        self.assertEqual(self.wait(path, "FAILED")["error"], "CSV has no data rows")

    def test_publication_and_revocation(self):
        path = self.submit(EXAMPLE)

        try:
            result = self.wait(path, "DONE")["result"]

            self.assertEqual(result, {
                "rows": 4, "duplicateRows": 1, "missingByColumn": {"name": 0, "email": 1, "city": 1},
            })
            self.assertEqual(self.request("/quota")["spent"], self.before["spent"] + 1)
        finally:
            revoked = self.request(path, "DELETE", expected=202)
            self.request(path, "DELETE", expected=202)
            cancelled = self.wait(path, "CANCELLED")

        self.assertNotIn("result", revoked)
        self.assertNotIn("result", cancelled)

    def test_cancellation_during_processing(self):
        path = self.submit(EXAMPLE)

        try:
            self.wait(path, "RESERVED")
        finally:
            self.request(path, "DELETE", expected=202)
            self.wait(path, "CANCELLED")


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]], verbosity=2)
