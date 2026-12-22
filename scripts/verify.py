#!/usr/bin/env python3
"""End-to-end checks against the Compose application and HDFS."""
import argparse
import gzip
import json
import math
import subprocess
import time
from collections import Counter
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
SNAP_URL = "https://snap.stanford.edu/data/email-Eu-core.txt.gz"
UPLOAD = b"\xef\xbb\xbf# user dataset\n-9223372036854775808,1\n1\t2\n1 2\n1 3\n3 3\n"


def get_json(url, *, data=None, submit=False):
    request = Request(url, data=data, method="POST" if submit else "GET",
                      headers={"X-GraphLab": "1"} if submit else {})
    try:
        with urlopen(request, timeout=25) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def wait_until_ready(base):
    for _ in range(90):
        try:
            status, payload = get_json(base + "/api/health")
            if status == 200:
                assert payload == {"ready": True, "dataNodes": 2, "workers": 2}, payload
                return payload
        except URLError:
            pass
        time.sleep(2)
    raise RuntimeError("HDFS and Spark did not become ready")


def submit(base, source, iterations, data=None):
    query = urlencode({"source": source, "iterations": iterations})
    status, job = get_json(base + "/api/jobs?" + query, data=data, submit=True)
    assert status == 202, job
    for _ in range(250):
        status, job = get_json(base + "/api/jobs/" + job["id"])
        assert status == 200, job
        if job["status"] in {"completed", "failed"}:
            return job
        time.sleep(2)
    raise RuntimeError(f'Timed out waiting for {job["id"]}')


def reference(data, iterations):
    """Compute the GraphX recurrence in a plain in-memory implementation."""
    edges = []
    for line in data.decode("utf-8-sig").splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            edges.append(tuple(map(int, line.replace(",", " ").split())))
    nodes = {node for edge in edges for node in edge}
    out = Counter(source for source, _ in edges)
    scores = dict.fromkeys(nodes, 1.0)
    for _ in range(iterations):
        incoming = dict.fromkeys(nodes, 0.0)
        for source, target in edges:
            incoming[target] += scores[source] / out[source]
        scores = {node: 0.15 + 0.85 * incoming[node] for node in nodes}
    multiplier = len(nodes) / sum(scores.values())
    return len(nodes), len(edges), {str(node): score * multiplier for node, score in scores.items()}


def check(job, raw, iterations):
    assert job["status"] == "completed", job
    result = job["result"]
    vertices, edges, reference_scores = reference(raw, iterations)
    assert (result["vertices"], result["edges"]) == (vertices, edges), result
    assert result["iterations"] == iterations and result["resetProbability"] == 0.15, result
    ranks = result["ranks"]
    assert len(ranks) == min(100, vertices)
    assert len({row["vertex"] for row in ranks}) == len(ranks)
    assert ranks == sorted(ranks, key=lambda row: (-row["score"], int(row["vertex"])))
    cutoff = sorted(reference_scores.values(), reverse=True)[len(ranks) - 1]
    for row in ranks:
        score = reference_scores[row["vertex"]]
        assert math.isclose(row["score"], score, rel_tol=1e-10), row
        assert score > cutoff or math.isclose(score, cutoff, rel_tol=1e-10), row
    return {
        "vertices": vertices,
        "edges": edges,
        "seconds": job["seconds"],
        "max_absolute_error": max(abs(row["score"] - reference_scores[row["vertex"]]) for row in ranks),
        "top": ranks[:10],
        "job_id": job["id"],
    }


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], cwd=ROOT, text=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--out", type=Path, default=ROOT / ".verification")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    cluster = wait_until_ready(args.base)
    print(f"Cluster ready: {cluster}", flush=True)
    upload = submit(args.base, "upload", 6, UPLOAD)
    upload_result = check(upload, UPLOAD, 6)
    print(f"Uploaded graph verified: {upload_result}", flush=True)
    malformed = submit(args.base, "upload", 2, b"1 2\n1 bad\n")
    assert malformed["status"] == "failed" and "第 2 行" in malformed["error"], malformed
    print(f'Malformed input reported: {malformed["error"]}', flush=True)
    demo = submit(args.base, "demo", 20)
    demo_result = check(demo, (ROOT / "data/demo.txt").read_bytes(), 20)
    print(f"Demo graph verified: {demo_result}", flush=True)

    snap = submit(args.base, "snap", 20)
    with urlopen(SNAP_URL, timeout=35) as response:
        raw = gzip.decompress(response.read())
    snap_result = check(snap, raw, 20)
    assert (snap_result["vertices"], snap_result["edges"]) == (1005, 25571)
    print(f"SNAP graph verified: {snap_result}", flush=True)

    fsck = compose("exec", "-T", "namenode", "hdfs", "fsck",
                   f'/graphlab/{snap["id"]}', "-files", "-blocks", "-locations")
    (args.out / "hdfs-fsck.txt").write_text(fsck, encoding="utf-8")
    assert fsck.count("Live_repl=2") >= 2 and "HEALTHY" in fsck, fsck
    print("HDFS input and result blocks have two live replicas", flush=True)
    report = {
        "cluster": cluster, "upload": upload_result, "demo": demo_result,
        "snap": snap_result, "malformed_error": malformed["error"],
        "hdfs_live_replicas": 2,
    }
    (args.out / "experiment.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (args.out / "compose-ps.txt").write_text(compose("ps"), encoding="utf-8")


if __name__ == "__main__":
    main()
