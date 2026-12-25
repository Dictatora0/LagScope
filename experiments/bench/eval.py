"""Only this process has labels. A fixed rule and paired Holmes runs share snapshots."""
import argparse
import json
import time
from pathlib import Path

from experiments.bench.freeze import ROOT
from experiments.bench.score import score
from lagscope.diagnosis import COMPONENT
from lagscope.events import digest
from lagscope.telemetry import Snapshot
from lagscope.worker import run_child


def rules(snap: Snapshot) -> dict:
    rows = snap.visible()
    if not rows or rows[-1].t != snap.decision:
        return {"state": "insufficient", "causes": []}
    final = rows[-1]
    if final.members is None or not final.commit or not final.end:
        return {"state": "insufficient", "causes": []}
    lag = sum(final.end) - sum(final.commit)
    if lag <= 2:
        return {"state": "normal", "causes": []}
    if final.members == 0:
        cause = "exit"
    elif final.handler and final.handler >= 25:
        cause = "slow"
    else:
        cause = "surge"
    return {"state": "confirmed", "causes": [cause], "components": [COMPONENT[cause]], "onset": final.t}


def evaluate(snap: Snapshot, label: dict, variant: str, live: bool) -> dict:
    start = time.perf_counter()
    stats, error, prediction, issues, proposal = {}, None, {}, [], None
    if variant == "A":
        prediction = rules(snap)
    else:
        try:
            result = run_child(snap, "evaluation/1", variant=variant, live=live,
                               first_empty=label.get("first_empty", False))
            stats, error = result.get("stats", {}), result.get("error")
            if not error:
                issues = result["report"]["missing"]
                if live and result["proposal"]:
                    proposal = {k: v for k, v in result["proposal"].items() if k != "refs"}
                if variant == "B":
                    # Raw model output for comparison only. Never publish this to users.
                    prediction = result["proposal"] or {}
                    if not prediction:
                        error = "invalid_output"
                else:
                    report = result["report"]
                    prediction = dict(state=report["state"], onset=report["onset"],
                                      components=[c["component"] for c in report["candidates"] if c["support"]],
                                      causes=[c["cause"] for c in report["candidates"] if c["support"]])
        except Exception as exc:
            error = type(exc).__name__
    predicted = prediction.get("causes", []) if prediction.get("state") == "confirmed" else []
    truth = label["causes"]
    return dict(snapshot=label["key"], family=label["family"], variant=variant,
                source=snap.source, model=stats.get("model"), temperature=0 if variant != "A" else None,
                truth=truth, state=label["state"], onset=label["onset"], error=error,
                expected_component=COMPONENT[truth[0]] if truth else None,
                predicted=predicted, component=(prediction.get("components") or [None])[0] if predicted else None,
                prediction=prediction.get("state"), time=prediction.get("onset"),
                elapsed_ms=round((time.perf_counter()-start)*1000, 3), queue_ms=None,
                investigation_ms=stats.get("elapsed_ms"), end_to_end_ms=None, retries=0,
                tools=stats.get("tool_calls"), rounds=stats.get("rounds"), issues=issues,
                feedback=stats.get("feedback") if live else None,
                finish_reasons=stats.get("finish_reasons") if live else None,
                supplement_tools=stats.get("supplement_tools"), added_refs=stats.get("added_refs"),
                proposal=proposal, route=stats.get("route"), outcome=stats.get("outcome"),
                rechecks=stats.get("rechecks", 0), supplement_error=stats.get("supplement_error"),
                reasoning_effort=stats.get("reasoning_effort") if live else None,
                input_tokens=stats.get("input_tokens"), output_tokens=stats.get("output_tokens"))


def compare(split: str, live: bool, limit: int, root: Path, output: Path, *,
            hybrid: bool = False) -> None:
    data = [json.loads(x) for x in (root / f"{split}.jsonl").read_text().splitlines()]
    labels = [json.loads(x) for x in (root / f"{split}-truth.jsonl").read_text().splitlines()]
    if len(labels) != len(data) or not data:
        raise ValueError("split mismatch")
    if live and (root.resolve() != ROOT.resolve() or any(row["source"] != "synthetic" for row in data)):
        raise ValueError("only the bundled synthetic suite may use remote inference")
    if any(digest(row) != truth["key"] for row, truth in zip(data, labels)):
        raise ValueError("snapshot mismatch")
    output.mkdir(parents=True, exist_ok=True)
    stem = split + ("-live" if live else "-offline")
    if hybrid:
        stem += "-hybrid"
    variants = ["D"] if hybrid else ["A", "B", "C-no-recheck", "C"]
    results = {k: [] for k in variants}
    with (output / f"{stem}.jsonl").open("w") as out:
        for obs, label in list(zip(data, labels))[:limit or None]:
            snap = Snapshot.model_validate(obs)
            for key in variants:
                row = evaluate(snap, label, key, live)
                results[key].append(row)
                print(json.dumps(row), file=out, flush=True)
    summary = {k: score(v) for k, v in results.items()}
    meta = dict(transport="live" if live else "deterministic-v1", split=split,
                kind=snap.source, live_results=summary if live else None, results=summary)
    (output / f"{stem}.json").write_text(json.dumps(meta, indent=2) + "\n")
    lines = [f"# {split} · {snap.source} · {meta['transport']}", "",
             "|组|单因联合|多因召回|正常误报|缺失拒答|覆盖|运行错误|工具调用|中位耗时 ms|",
             "|---|---|---|---|---|---|---|---|---|"]
    for k, value in summary.items():
        cols = ["/".join(map(str, value[m])) for m in
                ("joint_top1", "multi_recall", "false_positive", "refusal", "coverage")]
        lines.append("|" + "|".join([k, *cols, str(value["errors"]), str(value["calls"]),
                                     str(value["median_wall_ms"])]) + "|")
    note = ("D 先核验三个核心信号，升级时仅向 Agent 开放日志和同步依赖。"
            "失败的补充调查记在 supplement_error，已验证的规则结论可以保留。"
            if hybrid else "B 使用原始提议，仅用于评测。C-no-recheck 关闭补查。"
            "墙钟时间含子进程启动，A 在评测进程内执行。")
    lines.extend(["", note
                  + ("小样本只用于验证链路。" if live else "合成替身复用计算规则，不能证明模型能力。")])
    (output / f"{stem}.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    if any(x["errors"] for x in summary.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=["dev", "test"], default="test")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--out", type=Path, default=Path(".rca/runs/core"))
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--hybrid", action="store_true")
    args = parser.parse_args()
    if args.live and not 1 <= args.limit <= 30:
        parser.error("select a live budget with --limit 1..30")
    compare(args.split, args.live, args.limit, args.root, args.out, hybrid=args.hybrid)
