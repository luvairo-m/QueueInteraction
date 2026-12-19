"""Run against a live, idle deployment with at least one free slot."""

import json
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:8000"


def request(path, method="GET", body=None, expected=200):
    req = Request(BASE + path, method=method, data=body, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=5) as response:
            assert response.status == expected, response.status
            data = json.load(response)
            if method == "POST":
                assert response.headers["Location"] == "/jobs/" + data["id"]
                assert data["status"] == "ACCEPTED"
            return data
    except HTTPError as exc:
        if exc.code != expected:
            raise


def wait(path, target):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        job = request(path)
        if job["status"] == target:
            print(path, target)
            return job
        assert job["status"] not in ("FAILED", "CANCELLED", "DONE"), job
        time.sleep(0.2)
    raise TimeoutError(job)


def main():
    before = request("/quota")
    assert before["available"] > 0, before
    request("/jobs/" + str(uuid4()), expected=404)
    request("/jobs", "POST", b'{"csv":"a,a"}', 422)
    failed = request("/jobs", "POST", b'{"csv":"a,b"}', 202)
    assert wait("/jobs/" + failed["id"], "FAILED")["error"] == "CSV has no data rows"
    assert request("/quota") == before

    example = (Path(__file__).resolve().parents[1] / "examples/job.json").read_bytes()
    path = "/jobs/" + request("/jobs", "POST", example, 202)["id"]
    result = wait(path, "DONE")["result"]
    assert result == {"rows": 4, "duplicateRows": 1, "missingByColumn": {"name": 0, "email": 1, "city": 1}}
    assert request("/quota")["spent"] == before["spent"] + 1
    assert "result" not in request(path, "DELETE", expected=202)
    request(path, "DELETE", expected=202)
    assert "result" not in wait(path, "CANCELLED")
    assert request("/quota") == before

    path = "/jobs/" + request("/jobs", "POST", example, 202)["id"]
    wait(path, "RESERVED")
    request(path, "DELETE", expected=202)
    wait(path, "CANCELLED")
    assert request("/quota") == before
    print("OK", before)


if __name__ == "__main__":
    main()
