"""Local PageRank workbench. Spark performs all graph computation."""
import gzip
import io
import json
import logging
import os
import re
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.request import Request, urlopen

APP = Path(__file__).resolve().parent
STATE = Path(os.environ.get("GRAPH_STATE_DIR", APP / "state"))
HDFS = "http://namenode:9870"
SPARK_UI = "http://spark-master:8080"
SNAP_URL = "https://snap.stanford.edu/data/email-Eu-core.txt.gz"
MAX_BYTES = 16 * 1024 * 1024
MAX_JOBS = 4
DATASETS = {"demo": "四节点演示图", "snap": "SNAP email-Eu-core", "upload": "上传边表"}
JOB_ID = re.compile(r"[a-f0-9]{32}")
EDGE = re.compile(r"([+-]?[0-9]{1,20})(?:\s*,\s*|\s+)([+-]?[0-9]{1,20})")
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}
QUEUE = ThreadPoolExecutor(max_workers=1)
SLOTS = threading.BoundedSemaphore(MAX_JOBS)
LOG = logging.getLogger("graphlab")


class UserError(ValueError):
    """An actionable input error that can be shown in the interface."""


def read_url(url, *, method="GET", data=None, limit=MAX_BYTES, timeout=8):
    with urlopen(Request(url, data=data, method=method), timeout=timeout) as response:
        body = response.read(limit + 1)
    if len(body) > limit:
        raise UserError("数据超过 16 MiB。")
    return body


def hdfs(path, operation, *, method="GET", data=None, **params):
    query = urlencode({"op": operation, "user.name": "spark", **params})
    return read_url(f"{HDFS}/webhdfs/v1{quote(path)}?{query}", method=method, data=data)


def transfer_url(path, operation, *, method="GET", **params):
    response = hdfs(path, operation, method=method, noredirect="true", **params)
    return json.loads(response)["Location"]


def service_status():
    nodes = workers = 0
    try:
        query = urlencode({"qry": "Hadoop:service=NameNode,name=NameNodeInfo"})
        jmx = json.loads(read_url(f"{HDFS}/jmx?{query}", timeout=2))
        nodes = len(json.loads(jmx["beans"][0]["LiveNodes"]))
    except (OSError, ValueError, KeyError, IndexError):
        pass
    try:
        spark = json.loads(read_url(f"{SPARK_UI}/json/", timeout=2))
        workers = sum(worker["state"] == "ALIVE" for worker in spark["workers"])
    except (OSError, ValueError, KeyError):
        pass
    return {"ready": nodes >= 2 and workers >= 2, "dataNodes": nodes, "workers": workers}


def normalize_edges(raw):
    if len(raw) > MAX_BYTES:
        raise UserError("解压后的边表超过 16 MiB。")
    try:
        source = io.StringIO(raw.decode("utf-8-sig"))
    except UnicodeDecodeError as error:
        raise UserError("请将边表保存为 UTF-8 文本。") from error
    canonical = io.StringIO()
    for number, line in enumerate(source, 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = EDGE.fullmatch(line)
        if not match:
            raise UserError(f"第 {number} 行需要两个整数节点编号，用空格、制表符或逗号分隔。")
        start, end = map(int, match.groups())
        if not all(-(2**63) <= value < 2**63 for value in (start, end)):
            raise UserError(f"第 {number} 行的节点编号超出 64 位整数范围。")
        canonical.write(f"{start} {end}\n")
    if not canonical.tell():
        raise UserError("边表至少需要一条有效边。")
    return canonical.getvalue().encode("ascii")


def result_from_hdfs(path):
    content = read_url(transfer_url(f"{path}/part-00000", "OPEN"), limit=65536).decode()
    result = {"ranks": []}
    for line in content.splitlines():
        kind, first, second = line.split("\t")
        if kind == "graph":
            result.update(vertices=int(first), edges=int(second))
        elif kind == "config":
            result.update(iterations=int(first), resetProbability=float(second))
        elif kind == "rank":
            result["ranks"].append({"vertex": first, "score": float(second)})
    if not result["ranks"] or not {"vertices", "edges", "iterations"} <= result.keys():
        raise RuntimeError("Missing PageRank output")
    return result


def save(job):
    target = STATE / f'{job["id"]}.json'
    temporary = target.with_suffix(".tmp")
    temporary.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
    temporary.replace(target)


def load(job_id):
    return json.loads((STATE / f"{job_id}.json").read_text(encoding="utf-8"))


def run(job, upload):
    job["status"] = "running"
    started = time.monotonic()
    try:
        save(job)
        source = job["source"]
        if source == "snap":
            compressed = read_url(SNAP_URL, timeout=25)
            with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
                upload = stream.read(MAX_BYTES + 1)
        elif source == "demo":
            upload = (APP / "data" / "demo.txt").read_bytes()
        data = normalize_edges(upload)

        directory = f'/graphlab/{job["id"]}'
        hdfs(directory, "MKDIRS", method="PUT")
        location = transfer_url(f"{directory}/edges.txt", "CREATE", method="PUT", replication=2)
        read_url(location, method="PUT", data=data, timeout=30)
        output = f"{directory}/result"
        with (STATE / f'{job["id"]}.log').open("w", encoding="utf-8") as logs:
            subprocess.run([
                "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
                "--deploy-mode", "client", "--class", "lab.graphx.PageRankJob",
                "--driver-memory", "768m", "--executor-memory", "512m",
                "--executor-cores", "1", "--total-executor-cores", "2",
                "--conf", "spark.driver.host=web", "--conf", "spark.driver.bindAddress=0.0.0.0",
                "--conf", "spark.scheduler.minRegisteredResourcesRatio=1.0",
                "--conf", "spark.scheduler.maxRegisteredResourcesWaitingTime=30s",
                "--conf", "spark.ui.enabled=false", "/app/graphx-pagerank.jar",
                f"hdfs://namenode:8020{directory}/edges.txt",
                f"hdfs://namenode:8020{output}", str(job["iterations"]),
            ], stdout=logs, stderr=subprocess.STDOUT, check=True, timeout=420)
        job.update(status="completed", result=result_from_hdfs(output))
    except UserError as error:
        job.update(status="failed", error=str(error))
    except subprocess.TimeoutExpired:
        job.update(status="failed", error="Spark 任务超过 7 分钟，请检查 Worker 后重试。")
    except Exception:
        LOG.exception("Job %s failed", job["id"])
        message = "计算失败，请检查 HDFS、Spark 集群和 Web 服务日志后重试。"
        if job["source"] == "snap" and "directory" not in locals():
            message = "无法下载 SNAP 数据。请检查网络，或下载并解压边表后上传。"
        job.update(status="failed", error=message)
    finally:
        job["seconds"] = round(time.monotonic() - started, 2)
        try:
            save(job)
        finally:
            SLOTS.release()


class Handler(BaseHTTPRequestHandler):
    def respond(self, code, body, content_type):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def as_json(self, code, payload):
        self.respond(code, json.dumps(payload, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ASSETS:
            filename, content_type = ASSETS[path]
            self.respond(200, (APP / "static" / filename).read_bytes(), content_type)
        elif path == "/api/health":
            status = service_status()
            self.as_json(200 if status["ready"] else 503, status)
        elif path.startswith("/api/jobs/") and JOB_ID.fullmatch(job_id := path.rsplit("/", 1)[-1]):
            try:
                job = load(job_id)
            except FileNotFoundError:
                self.as_json(404, {"error": "未找到该任务。"})
            else:
                self.as_json(200, job)
        else:
            self.as_json(404, {"error": "未找到该页面。"})

    def do_POST(self):
        target = urlsplit(self.path)
        if target.path != "/api/jobs":
            return self.as_json(404, {"error": "未找到该页面。"})
        if self.headers.get("X-GraphLab") != "1":
            return self.as_json(403, {"error": "请从工作台提交任务。"})
        if self.headers.get("Transfer-Encoding"):
            return self.as_json(400, {"error": "请携带上传长度。"})
        query = parse_qs(target.query)
        source = query.get("source", [""])[0]
        try:
            iterations = int(query.get("iterations", [""])[0])
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self.as_json(400, {"error": "迭代次数和上传长度必须是整数。"})
        if source not in DATASETS or not 1 <= iterations <= 50:
            return self.as_json(400, {"error": "请选择数据集和 1–50 次迭代。"})
        if length < 0 or length > MAX_BYTES:
            return self.as_json(413, {"error": "上传上限为 16 MiB。"})
        if source == "upload" and length == 0:
            return self.as_json(400, {"error": "请选择边表文件。"})
        if source != "upload" and length:
            return self.as_json(400, {"error": "内置数据集无需上传文件。"})
        if not service_status()["ready"]:
            return self.as_json(503, {"error": "集群正在启动，请稍后再试。"})
        if not SLOTS.acquire(blocking=False):
            return self.as_json(429, {"error": "任务队列已满，请等待现有任务完成。"})
        try:
            self.connection.settimeout(15)
            upload = self.rfile.read(length)
            if len(upload) != length:
                raise UserError("上传提前结束，请重新提交。")
            job = {
                "id": uuid.uuid4().hex, "status": "queued",
                "source": source, "dataset": DATASETS[source], "iterations": iterations,
            }
            save(job)
            QUEUE.submit(run, job.copy(), upload)
        except (UserError, TimeoutError):
            SLOTS.release()
            return self.as_json(400, {"error": "上传未完成，请重新提交。"})
        except Exception:
            SLOTS.release()
            LOG.exception("Unable to enqueue job")
            return self.as_json(500, {"error": "无法保存任务，请检查 Web 服务。"})
        self.as_json(202, job)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    STATE.mkdir(parents=True, exist_ok=True)
    for record in STATE.glob("*.json"):
        job = load(record.stem)
        if job["status"] in {"queued", "running"}:
            job.update(status="failed", error="服务在任务期间重启，请重新提交。")
            save(job)
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
