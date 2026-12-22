"use strict";

const byId = id => document.getElementById(id);
const source = byId("source");
const fileInput = byId("edge-file");
const button = byId("run");
const statusLine = byId("job-status");
const statusPanel = statusLine.parentElement;
const numbers = new Intl.NumberFormat("zh-CN");
const scoreFormat = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 5 });
const hints = {
  demo: "4 个节点、5 条有向边，用于快速验证",
  snap: "研究机构内部的公开邮件通信网络",
  upload: "选择 UTF-8 格式的两列边表",
};

let ready = false;
let busy = false;
let currentResult = null;
let failures = 0;

function updateForm() {
  const upload = source.value === "upload";
  byId("file-panel").hidden = !upload;
  fileInput.required = upload;
  byId("source-hint").textContent = hints[source.value];
  button.disabled = busy || !ready;
}

function status(state, message) {
  statusPanel.className = "job-status " + state;
  statusLine.textContent = message;
}

async function health() {
  const indicator = byId("cluster");
  try {
    const response = await fetch("/api/health");
    const state = await response.json();
    ready = state.ready;
    byId("cluster-text").textContent = `HDFS ${state.dataNodes}/2 · Spark ${state.workers}/2`;
  } catch {
    ready = false;
    byId("cluster-text").textContent = "连接中断";
  }
  indicator.classList.toggle("ready", ready);
  updateForm();
}

function element(tag, className, content) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (content !== undefined) node.textContent = content;
  return node;
}

function render(job) {
  const result = job.result;
  currentResult = job;
  byId("empty").hidden = true;
  byId("result").hidden = false;
  byId("csv").hidden = false;
  byId("result-dataset").hidden = false;
  byId("result-dataset").textContent = `${job.dataset} · ${result.iterations} 次迭代`;
  byId("vertices").textContent = numbers.format(result.vertices);
  byId("edges").textContent = numbers.format(result.edges);
  byId("seconds").textContent = `${job.seconds.toFixed(2)} s`;

  const chart = byId("chart");
  chart.replaceChildren();
  const maxScore = result.ranks[0].score;
  for (const rank of result.ranks.slice(0, 10)) {
    const row = element("li", "rank");
    const vertex = element("span", "rank-id", rank.vertex);
    vertex.title = rank.vertex;
    const track = element("span", "track");
    track.setAttribute("aria-hidden", "true");
    const bar = element("b");
    bar.style.setProperty("--fraction", `${100 * rank.score / maxScore}%`);
    track.append(bar);
    row.append(vertex, track, element("span", "score", scoreFormat.format(rank.score)));
    chart.append(row);
  }

  const table = byId("rows");
  table.replaceChildren();
  result.ranks.slice(10).forEach((rank, index) => {
    const row = element("tr");
    row.append(element("td", "", index + 11), element("td", "", rank.vertex),
      element("td", "", scoreFormat.format(rank.score)));
    table.append(row);
  });
  byId("details").hidden = result.ranks.length <= 10;
  byId("details").open = false;
  byId("details-label").textContent = `查看第 11–${result.ranks.length} 名`;
}

async function watch(id) {
  try {
    const response = await fetch("/api/jobs/" + id);
    const job = await response.json();
    if (!response.ok) {
      localStorage.removeItem("graphx-job");
      throw new Error(job.error);
    }
    failures = 0;
    switch (job.status) {
      case "queued":
        status("queued", "等待 Spark 接收任务");
        break;
      case "running":
        status("running", "正在处理数据和计算排名");
        break;
      case "completed":
        render(job);
        status("completed", "计算完成");
        break;
      case "failed":
        status("failed", job.error);
        break;
    }
    busy = ["queued", "running"].includes(job.status);
    updateForm();
    if (busy) setTimeout(() => watch(id), 1250);
  } catch (error) {
    failures += 1;
    if (failures <= 3 && localStorage.getItem("graphx-job") === id) {
      status("queued", "正在重新连接任务");
      setTimeout(() => watch(id), 2000);
    } else {
      busy = false;
      status("failed", error.message || "无法读取任务。");
      updateForm();
    }
  }
}

byId("job-form").addEventListener("submit", async event => {
  event.preventDefault();
  busy = true;
  updateForm();
  status("queued", "正在提交任务");
  try {
    const params = new URLSearchParams({ source: source.value, iterations: byId("iterations").value });
    const response = await fetch("/api/jobs?" + params, {
      method: "POST", headers: { "X-GraphLab": "1" },
      body: source.value === "upload" ? fileInput.files[0] : null,
    });
    const job = await response.json();
    if (!response.ok) throw new Error(job.error);
    localStorage.setItem("graphx-job", job.id);
    await watch(job.id);
  } catch (error) {
    busy = false;
    updateForm();
    status("failed", error.message || "无法提交任务。");
  }
});

byId("csv").addEventListener("click", () => {
  const lines = currentResult.result.ranks.map((rank, index) => `${index + 1},${rank.vertex},${rank.score}`);
  const url = URL.createObjectURL(new Blob(["rank,vertex,pagerank\n" + lines.join("\n") + "\n"], { type: "text/csv" }));
  const link = element("a");
  link.href = url;
  link.download = "pagerank-" + currentResult.id.slice(0, 8) + ".csv";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});

source.addEventListener("change", updateForm);
health();
setInterval(health, 8000);
const saved = localStorage.getItem("graphx-job");
if (saved && /^[a-f0-9]{32}$/.test(saved)) {
  busy = true;
  watch(saved);
}
