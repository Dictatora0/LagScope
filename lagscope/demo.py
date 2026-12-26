"""Two explicitly separate entry points: portable replay and PostgreSQL + HTTP."""
import argparse
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from lagscope.api import app
from lagscope.archive import replay
from lagscope.store import Store
from lagscope.telemetry import Snapshot

EXAMPLES = Path(__file__).parent / "examples"


def stamp(t: int) -> str:
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


def render(job: dict) -> None:
    report = job["report"]
    print("订单事件消费延迟持续上升", report["state"], "UTC", *map(stamp, report["window"]))
    if report["onset"]:
        print("积压发生不晚于" if report["facts"].get("onset_upper_bound") else "首次观测到积压上升", stamp(report["onset"]))
    facts = report["facts"]
    if facts:
        for label, base, current in (("生产 /s", "base_in", "offered"), ("提交 /s", "base_out", "committed"),
                                     ("单条处理 ms", "base_ms", "handler_ms")):
            latest = facts[current]
            print(label, f"{facts[base]:.2f}", "→", f"{latest:.2f}" if latest is not None else "缺失")
        print("成员", facts["members"], "各分区积压", facts["partition_lag"], "总计", facts["lag"])
    for e in sorted(job["evidence"], key=lambda item: item["collected"]):
        print(e["collected"], e["attempt"], e["tool"], e["status"], e["id"][:8])
    for c in report["candidates"]:
        label = {"exit": "消费者退出", "slow": "单条处理变慢", "surge": "输入突增"}[c["cause"]]
        print(label, "支持", [i[:8] for i in c["support"]], "反证", [i[:8] for i in c["against"]])
    if report.get("investigation"):
        render_wait(job)
    for key, title in (("impact", "影响"), ("missing", "缺失或未核实"), ("next_checks", "下一步")):
        if report[key]:
            print(title, *report[key])


def render_wait(job: dict) -> None:
    report = job["report"]
    d = report["investigation"]
    stats = job["attempts"][-1]["stats"]
    facts = report["facts"]
    print("调查", job["id"], "代次", job["generation"], "快照", job["snapshot_id"])
    print("来源", job.get("observation_source"), "入库水位", job.get("recorded_at"),
          "基线摘要", job.get("baseline_id"), "判据版本", report.get("version"))
    print("基线", facts.get("baseline"), "观察", facts.get("observation"),
          "处理 /s", facts.get("processed"), "提交等待 ms", facts.get("commit_wait_ms"))
    print("候选", *d["alternatives"], "组件", d["component"], "核准", d["mechanisms"],
          "驳回", d["rejected"], "停止", d["stop"])
    if d.get("timeline"):
        print("分区恢复", d["origin"], d["signals"], "峰值", d["peak"], "库存", d["inventory"])
        for item in d["redeliveries"]:
            print("重投", item)
    for check in d["checks"]:
        e = check["example"]
        print("消息", e["message"], "匹配数", check["matched"])
        print("生产 → 消费 → HTTP 客户端 → 服务端 →", e["stage"], *e["propagation"])
        print("分段耗时 ms（嵌套）", e["stages_ms"], "现场", e["observation"])
    if d["checks"]:
        print("抽样受影响", d["affected"], "/", d["sampled"], "串行能力估算 /s",
              d.get("capacity_per_s"), "扣除等待阶段后", d.get("without_wait_per_s"),
              "足以解释积压", d["explains_backlog"])
        for ident in d["accepted"]:
            print("GET /investigations/" + str(job["id"]) + "/evidence/" + ident)
    elif d["stop"] != "first_level_only":
        print("同期告警不能证明请求受阻。核对相同消息的其他依赖、处理代码和采样缺口。")
        for ev in job["evidence"]:
            if ev["tool"] == "messages" and ev["rows"] and ev["status"]=="ok":
                r = ev["rows"][0]
                print("目标消息", {k:r[k] for k in ("order","topic","partition","offset","attempt","trace")})
                print("消费 ms", r["consumer"]["stop"] - r["consumer"]["start"])
            if ev["tool"] in ("messages","spans"):
                print("GET /investigations/" + str(job["id"]) + "/evidence/" + ev["id"])
    for ev in job["evidence"]:
        if ev["tool"] == "spans" and ev["rows"] and ev["status"] == "ok":
            sample = ev["rows"][0]
            print("跨度观测", sample["trace"], {s["kind"]:s["stop"]-s["start"] for s in sample["spans"]})
    print("策略", stats.get("policy"), "读取", stats.get("tool_calls"),
          "传输", stats.get("model"), "轮次", stats.get("rounds"), "耗时 ms", stats.get("elapsed_ms"))
    if job.get("total_cost"):
        print("本轮所有尝试合计", job["total_cost"])


def demo(database: bool, missing: bool = False) -> dict:
    snap = Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text())
    body = json.loads((EXAMPLES / "alerts.json").read_text())
    if missing:
        for p in snap.points:
            p.members = None
    if database:
        store = Store()
        store.migrate()
        store.record(snap)
        with TestClient(app) as client:
            receipts = client.post("/alerts", json=body).raise_for_status().json()
            assert len({r["job_id"] for r in receipts}) == 1
            ident = receipts[0]["incident_id"]
            info = client.get(f"/incidents/{ident}").raise_for_status().json()
            print("事故", ident, "投递", info["deliveries"], "事件", info["events"],
                  "调查", info["investigations"])
            path = "/investigations/" + receipts[0]["job_id"]
            job = client.get(path).raise_for_status().json()
            if job["state"] == "queued":
                subprocess.run([sys.executable, "-m", "lagscope.worker", "--once"], check=True)
                job = client.get(path).raise_for_status().json()
            print("状态", job["state"], "尝试", job["attempts"])
            assert job["state"] == "succeeded", job["error"]
            for ref in job["report"]["refs"]:
                client.get(f"{path}/evidence/{ref}").raise_for_status()
    else:
        print("单批合成回放 · 临时文件归档 · 无数据库 · 确定性传输")
        job = replay(snap, body)
        print("输入", job["deliveries"], "独立事件", len(job["events"]), "事故", job["incident_id"])
        print("尝试", job["stats"])
    render(job)
    return job


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", action="store_true")
    parser.add_argument("--missing", action="store_true")
    parser.add_argument("--save", type=Path)
    args = parser.parse_args()
    output = demo(args.database, args.missing)
    if args.save:
        args.save.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n")
