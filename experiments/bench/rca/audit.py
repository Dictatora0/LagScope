"""Read-only evidence audit. No network, database, or model provider required."""
import hashlib
import json
import tarfile
from pathlib import Path

from lagscope.deep import Investigation, Verdict, validate
from lagscope.diagnosis import Proposal
from lagscope.telemetry import Evidence
from experiments.bench.rca import REFERENCE as REF, rows
from experiments.bench.rca.baseline import compare
from experiments.bench.rca.evaluate import datasets, read
from experiments.bench.rca.score import score
from experiments.bench.score import score as old_score


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def legacy():
    results=REF/"regression"
    groups={}
    for file,variants in (("routing/frozen.jsonl",("A2","A3")),("server/frozen/test-live.jsonl",("C",)),
                           ("routing/lab/test/test-live-hybrid.jsonl",("D",))):
        for arm in variants:
            data=[r for r in rows(results/file) if r["variant"]==arm]
            groups[arm]=dict(joint=old_score(data)["joint_top1"],calls=sum(r["rounds"] or 0 for r in data),
                             invoked=sum(bool(r["rounds"]) for r in data))
    control=compare()
    assert json.loads(json.dumps(control))==rows(results/"control.jsonl")
    return dict(original=groups,
                current=sum(r["historical_differences"]=={} for r in control),
                unique_signatures=len({tuple(x) for r in control for x in r["signatures"]}),
                recorded_supplements=sum(bool(r["computed"]["supplement_tools"]) for r in control if r["suite"]=="recorded"))


def verify_rows(raw,items):
    inputs={k:s for k,s,_ in items}
    fixed={}
    for r in raw:
        key,arm=r["key"],r["arm"]
        if "error" in r:
            assert not r.get("report")
            continue
        evs=r["evidence"]
        stats=r["stats"]
        assert len(evs)==stats["tool_calls"]<=7 and stats["rounds"]<=dict(D=6,E=1).get(arm,0)
        if arm=="B":
            fixed[key]=evs
        if arm=="E":
            assert evs==[dict(e,attempt="session/E") for e in fixed[key]]
        s=Investigation(inputs[key],"session/"+arm)
        try:
            s.trace=[Evidence.model_validate(e) for e in evs]
            assert all(e.attempt==s.attempt for e in s.trace)
            assert len({e.id for e in s.trace})==len(s.trace)
            verdict=Verdict.model_validate(r["verdict"]) if r["verdict"] else None
            report=validate(s,Proposal.model_validate(r["proposal"]),verdict,r["report"]["investigation"]["stop"])
            assert report.model_dump(mode="json")==r["report"], (key,arm)
        finally:
            s.close()
    return score(raw,{k:l for k,_,l in items})


def services():
    results = {}
    for path in sorted((REF / "load").glob("*.jsonl")):
        trials = rows(path)
        assert len(trials) == 2
        results[path.stem] = []
        for data in trials:
            s=data["summary"]
            accepted=[r for r in data["requests"] if r["status"]==202]
            assert s["input"]==len(data["requests"]) and s["accepted"]==len(accepted)==s["db"]["deliveries"]
            assert all(r["status"] in (202,429) for r in data["requests"])
            jobs={j["id"]:j for j in data["jobs"]}
            assert set(jobs)=={r["job"] for r in accepted}
            assert len(jobs)==len(data["jobs"])==s["db"]["jobs"]
            assert len(data["attempts"])==s["db"]["executions"]
            assert len({a["name"] for a in accepted}) == s["db"]["events"] == s["db"]["incidents"] == len(jobs)
            assert all(j["state"] in ("succeeded","cancelled") and j["total_ms"] is not None for j in jobs.values())
            assert not {r["name"] for r in data["requests"] if r["status"]==429} & {j["name"] for j in jobs.values()}
            assert s["foreign_refs"]==0 and s["peak"]["active"]<=256 and s["peak"]["leases"]<=4
            assert s["db"]["reports"]==sum(j["state"]=="succeeded" for j in jobs.values())
            assert all(j["state"]=="cancelled" or (j["version"]==j["published_version"] and j["refs"])
                       for j in jobs.values())
            assert path.stem == f"{s['kind']}-{s['workers']}"
            results[path.stem].append(s)
    assert len(results) == 10
    a,b=map(lambda k:read(REF/"reliability"/f"locks-{k}.json"),("before","after"))
    assert "40P01" in (a["manual"],a["batch"]) and b["manual"]==b["batch"]=="committed"
    takeover=read(REF/"reliability/takeover.json")
    assert takeover["rejected"]==["heartbeat","progress","publish"] and takeover["db"]["reports"]==1
    return results


def verify_service_recovery():
    """Verify the standalone service independently of archived load trials."""
    run = read(REF / "integration/worker-fault.json")
    errors = {"kill": "lease_expired", "cancel": "cancelled",
              "timeout": "timeout", "rate_limit": "rate_limit"}
    summary = run["summary"]
    assert summary["workers"] == 2 and summary["foreign_refs"] == 0
    assert len(run["attempts"]) == summary["db"]["executions"] == 7
    assert len(run["jobs"]) == len(run["requests"]) == 4
    assert summary["db"]["reports"] == 3 and summary["db"]["backlog"] == 0
    assert {r["name"] for r in run["jobs"]} == set(errors)
    for job in run["jobs"]:
        name = job["name"]
        requests = [r for r in run["requests"] if r["job"] == job["id"]]
        assert len(requests) == 1 and requests[0]["name"] == name and requests[0]["status"] == 202
        attempts = {a["version"]: a for a in run["attempts"] if a["job_id"] == job["id"]}
        assert attempts[1]["error"] == errors[name]
        if name == "cancel":
            assert job["state"] == "cancelled" and job["published_version"] is None
            assert set(attempts) == {1}
        else:
            assert job["state"] == "succeeded" and job["refs"]
            assert job["version"] == job["published_version"] == 2 and not attempts[2]["error"]
            if name == "kill":
                assert attempts[1]["holder"] != attempts[2]["holder"]


def frozen_manifest():
    """Check the original upload in memory. Its paths predate the package rename."""
    archive = REF / "model/sealed.tgz"
    if sha(archive) != "56df32565612cd759ff6938128689a356520104d44176c26d28b840221a23faf":
        raise ValueError("unexpected experiment bundle")
    with tarfile.open(archive, "r:gz") as bundle:
        manifest = json.load(bundle.extractfile("inputs.json"))
        for name, expected in manifest["code"].items():
            payload = bundle.extractfile(name).read()
            if hashlib.sha256(payload).hexdigest() != expected:
                raise ValueError("frozen code mismatch: " + name)
            # Match the exact original bytes after the explicit namespace
            # migration. No whitespace stripping, prompt edits or metric tolerance.
            original = Path(name)
            if original.name in {"samples.py", "score.py"}:
                source = Path(__file__).with_name(original.name)
            elif name.startswith("holmes/incident/"):
                source = Path("lagscope") / original.name
                if original.name == "__init__.py":
                    # This file only carries the package description.
                    payload = b'"""LagScope investigates Kafka consumer lag using scoped and verifiable evidence."""\n'
            elif name.startswith("holmes/"):
                source = Path("vendor", name)
            else:
                continue
            if source.read_bytes() != payload.replace(b"holmes.incident", b"lagscope"):
                raise ValueError("live source differs from sealed experiment: " + name)
    return manifest


def recompute():
    if not __debug__:
        raise RuntimeError("audit requires assertions")
    verify_service_recovery()
    manifest=frozen_manifest()
    sets=datasets()
    assert len(sets["recorded"])==12
    for split in ("dev","test"):
        assert manifest[split]==[k for k,_,_ in sets[split]]
    assert not {l["group"] for _,_,l in sets["dev"]} & {l["group"] for _,_,l in sets["test"]}
    offline={}
    for name,items in sets.items():
        assert read(REF/"offline"/(name+"-labels.json"))=={k:l for k,_,l in items}
        offline[name]=verify_rows(rows(REF/"offline"/(name+".jsonl")),items)
    live={}
    requests={}
    for name in ("calibration/transport","calibration/schema","calibration/references","dev","test"):
        path=REF/"model"/name
        data=rows(path/"rows.jsonl")
        finished=read(path/"finished.json")
        assert sha(path/"rows.jsonl")==finished["sha256"] and len(data)==finished["rows"]
        n=sum(r["stats"]["rounds"] or 0 for r in data)
        assert n==finished["http_requests"]==finished["model_requests"]
        calls=(path/"http.log").read_text().splitlines()
        assert len(calls)==n and all("POST" in line and "/v1/chat/completions" in line for line in calls)
        requests[name]=n
        if name in ("dev","test"):
            meta=read(path/"meta.json")
            assert meta["parameters"]==manifest["parameters"] and meta["digest"]==read(REF/"model/dev/meta.json")["digest"]
            assert meta["split"] == name
            live[name]=verify_rows(data,sets[name])
    return dict(historical=legacy(),requests=requests,live=live,offline=offline,loads=services())


if __name__=="__main__":
    result=recompute()
    assert read(REF/"audit.json")==result
    checksums=read(REF/"checksums.json")
    for file,expected in checksums.items():
        if sha(Path(file))!=expected:
            raise ValueError("digest mismatch: "+file)
    print(len(checksums),"digests checked.", result["historical"],result["requests"])
    print("Recorded injections:", result["offline"]["recorded"]["all"]["C"]["n"])
    print("Service trials:", sum(map(len, result["loads"].values())))
    for arm,row in result["live"]["test"]["all"].items():
        print(arm,row)
    print(result["live"]["test"]["pairs"])
