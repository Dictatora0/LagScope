"""Read-only comparison of a sealed trajectory. No tool or model calls."""
import argparse

from experiments.bench.rca import rows
from experiments.bench.rca.evaluate import REFERENCE


def trace(prefix):
    results = rows(REFERENCE/"model/test"/"rows.jsonl")
    selected = [r for r in results if r["key"].startswith(prefix)]
    if not selected or len({r["key"] for r in selected}) != 1:
        raise ValueError("Choose one unique sample prefix")
    for r in selected:
        stats = r["stats"]
        print(r["key"][:8], r["arm"], stats.get("model"), "请求",stats.get("rounds"),
              "Token",stats.get("input_tokens"),stats.get("output_tokens"))
        if r.get("error"):
            print(r["error"])
            continue
        for step in stats["steps"]:
            print(" ",step["tool"],step["params"],step["status"],step["evidence"][:8],
                  "剩余",step["remaining"],step["purpose"])
        d = r["report"]["investigation"]
        print("提议",r.get("verdict"),"核准",d["mechanisms"],"拒绝",d["rejected"],"停止",d["stop"])


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("prefix")
    trace(parser.parse_args().prefix)
