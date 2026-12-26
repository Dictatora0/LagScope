"""Verify private recovery trials before archiving. Only telemetry is used in demo."""
import argparse
import gzip
import hashlib
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

from fastapi.testclient import TestClient

from experiments.bench.db import isolated
from experiments.bench.rca import OUT, REFERENCE, output, save
from experiments.bench.recovery_load import compare, percentiles
from lagscope.api import build
from lagscope.recording import Recording, request_digest
from lagscope.recovery import checked, evidence_for
from lagscope.worker import work

ARCHIVE = REFERENCE/"recovery"
FILES = ("alert","boundary","truth","early","early-report","final","final-report")
PHASES = {"before":{"consumer_crash","ownership_change","redelivery"},
          "between":{"consumer_crash","ownership_change","redelivery","processed_uncommitted","business_dedup"},
          "after":{"consumer_crash","ownership_change"}, "batch":{"processed_uncommitted"}}


def read(path):
    return json.loads(path.read_bytes())


def extract(path):
    if (path/"failure.json").exists():
        return {"failure":read(path/"failure.json")["error"].splitlines()[-1]}
    return {k:read(path/(k+".json")) for k in FILES}


def replay_report(case, name):
    snap = Recording.model_validate(case[name])
    report = case[name+"-report"]
    evidence = evidence_for(snap,"audit")
    evidence.id, = report["refs"]
    assert checked(snap,"audit",[evidence]).model_dump(mode="json") == report
    return report["investigation"]


def verify_trial(case):
    truth, b = case["truth"], case["boundary"]
    phase, target, p, offset = truth["phase"], b["target"], b["partition"], b["offset"]
    assert phase in PHASES and b["business"] == (phase!="before")
    assert b["committed"][p] == offset + int(phase=="after")
    assert truth["baseline"]["owners"][p] == "A"
    assert truth["baseline"]["commit"][p] == offset
    orders = {r["order"]:(r["partition"],r["offset"]) for r in truth["orders"]}
    assert len(orders)==len(truth["orders"]) and orders[target] == (p,offset)
    stock = {r["sku"]:r["qty"] for r in truth["stock"]}
    assert stock == {1:100000-len(orders),2:100000}
    assert len(orders) == len(truth["reservations"])
    assert {r["order_id"] for r in truth["reservations"]} == set(orders)
    for r in truth["reservations"]:
        assert r["sku"] == 1 and r["fingerprint"] == request_digest(r["order_id"],1)
        assert r["result"] == dict(order=r["order_id"],sku=1,quantity=1)
    receipts = truth["receipts"]
    applied = Counter(r["order"] for r in receipts if r["outcome"]=="applied")
    assert applied == Counter(orders.keys())
    assert len(receipts) == len(orders)+int(phase=="between")
    for r in receipts:
        assert (r["partition"],r["offset"]) == orders[r["order"]]
        assert r["result"] == dict(order=r["order"],sku=1,quantity=1)
        assert r["topic"] == case["final"]["scope"]["topic"] and r["outcome"] in ("applied","duplicate")
        assert r["fingerprint"] == request_digest(r["order"],1)
    actors = [(r["actor"],r["outcome"]) for r in receipts if r["order"] == target]
    assert actors == {"before":[("B","applied")],"between":[("A","applied"),("B","duplicate")],
                      "after":[("A","applied")],"batch":[("A","applied")]}[phase]
    recovered = truth["recovered"]
    counts = [sum(k==j for k,_ in orders.values()) for j in (0,1)]
    assert recovered["commit"] == recovered["end"] == counts
    assert set(orders.values()) == {(j,n) for j,size in enumerate(counts) for n in range(size)}
    early, final = case["early"],case["final"]
    assert final["points"][-1]["commit"] == final["points"][-1]["end"] == counts
    assert early["points"] == final["points"][:len(early["points"])]
    assert early["scope"] == final["scope"] and early["decision"] < final["decision"]
    assert b["barrier"] <= early["points"][-1]["sampled_ms"] <= truth["start"] <= truth["drained"]
    assert not early["exits"] and early["points"][-1]["commit"][p] == b["committed"][p]
    assert datetime.fromisoformat(case["alert"]["alerts"][0]["startsAt"]).timestamp() <= early["decision"]
    for k in ("early","final"):
        assert all(r["at_ms"] <= r["seen_ms"] <= case[k]["decision"]*1000
                   for name in ("exits","receipts","deliveries") for r in case[k][name])
    assert [{k:v for k,v in r.items() if k!="seen_ms"} for r in final["receipts"]] == [
        {k:v for k,v in r.items() if k!="id"} for r in receipts]
    deliveries = truth["deliveries"]
    assert len([r for r in deliveries["A"] if r.get("order")==target])==1
    second = [r["at"] for r in deliveries["B"] if r.get("order")==target]
    assert len(second) == int(phase in ("before","between"))
    takeover = [r["at"] for r in deliveries["B"] if r["at"]>=truth["start"] and p in r.get("assigned",[])]
    assert bool(takeover) == (phase!="batch")
    if takeover:
        assert takeover[0] <= (second or [truth["drained"]])[0] <= truth["drained"]
        assert any(x["actor"]=="A" and x["code"]==-9 and truth["start"] <= x["at_ms"] <= takeover[0]
                   for x in final["exits"])
    initial = replay_report(case,"early")
    last = replay_report(case,"final")
    assert not set(initial["signals"]) & {"consumer_crash","redelivery","ownership_change","business_dedup"}
    assert last["inventory"]["reconciled"] and last["drained"]
    assert all(row["lag"]==row["gap"]+row["unconfirmed"] for row in last["timeline"] if row["D"] is not None)
    predicted = {r["partition"] for r in initial["timeline"] if r["t"]==early["decision"] and r["lag"]}
    if phase == "batch":
        tip = next(x for x in initial["timeline"] if x["partition"]==p and x["t"]==early["decision"])
        assert tip["D"] == tip["E"] > tip["C"] and tip["gap"]==1+truth["rate"]//2
        assert not any(c["support"] for c in case["early-report"]["candidates"] if c["cause"]=="slow")
    expected = PHASES[phase]
    actual = set(last["signals"]) & set.union(*PHASES.values())
    if phase=="batch" and "processing_stall" in last["signals"]:
        actual.add("processing_stall")
    cycles = truth["overhead"]["cycles"]
    return dict(phase=phase,rate=truth["rate"], orders=len(orders), debits=100000-stock[1],
                duplicates=len(receipts)-len(orders), conflicts=sum(r["outcome"]=="conflict" for r in receipts),
                missing=len(set(orders)-set(applied)), peak=last["peak"], located=predicted=={p},
                recognized=actual==expected and ("processed_uncommitted" in initial["signals"]) ==
                           ("processed_uncommitted" in expected), false_confirmation=bool(actual-expected),
                takeover_ms=takeover[0]-truth["start"] if takeover else None,
                repoll_ms=second[0]-truth["start"] if second else None, drain_ms=truth["drained"]-truth["start"],
                samples=truth["overhead"]["samples"], written_bytes=truth["overhead"]["written_bytes"],
                read_ms=percentiles(x["read_ms"] for x in cycles),
                period_s=percentiles(b["t"]-a["t"] for a,b in zip(cycles,cycles[1:])),
                snapshot_bytes=percentiles(x["bytes"] for x in cycles))


def negative_controls(case):
    """Perturb a recording in memory only. These are not independent injections."""
    base = Recording.model_validate(case["early"])
    part, offset = case["boundary"]["partition"],case["boundary"]["offset"]
    def probe(snap):
        ev = evidence_for(snap,"control")
        return checked(snap,"control",[ev]).investigation

    results = {}
    for name in ("missing_feed","sparse_log","counter_reset","receipt_hole","conflict","wrong_topic"):
        snap = base.model_copy(deep=True)
        tail = snap.points[-1]
        r = next(x for x in snap.receipts if x.partition==part and x.offset==offset)
        if name=="missing_feed":
            snap.receipts.clear()
            for point in snap.points:
                point.complete = False
        elif name=="sparse_log":
            snap.dense = False
        elif name=="counter_reset":
            snap.points[-2].commit_errors, tail.commit_errors = 9,0
        elif name=="receipt_hole":
            r.offset += 1
        elif name=="conflict":
            r.outcome = "conflict"
        else:
            r.topic = "other-topic"
        info = probe(snap)
        tip = next(x for x in info["timeline"] if x["partition"]==part and x["t"]==snap.decision)
        results[name] = tip["D"] is None and bool(tip["missing"])
    final = Recording.model_validate(case["final"])
    final.exits = []
    results["migration_without_exit"] = "consumer_crash" not in probe(final)["signals"]
    return results


def check_run(name):
    root = output(name)
    cases = read(root/"protocol.json")["cases"]
    for i,(phase,rate) in enumerate(cases):
        row = verify_trial(extract(root/f"trial-{i:02}"))
        assert row["phase"]==phase and row["rate"]==rate
        print(i,row)
    print("independently reconciled",len(cases),"trials in",root)


def summarize(data):
    protocol, cases = data["protocol"],data["cases"]
    assert protocol["split"] == "test" and len(cases)==len(protocol["cases"])==24
    assert {k:set(v) for k,v in protocol["targets"].items()} == PHASES
    assert Counter(map(tuple,protocol["cases"])) == Counter({(k,v):3 for k in PHASES for v in (6,18)})
    assert len({c["final"]["scope"]["group"] for c in cases if "failure" not in c}) == sum(
        "failure" not in c for c in cases)
    rows = []
    for case, (phase,rate) in zip(cases,protocol["cases"],strict=True):
        if "failure" in case:
            rows.append(dict(phase=phase,rate=rate,failure=case["failure"]))
        else:
            row = verify_trial(case)
            assert (phase,rate)==(row["phase"],row["rate"])
            rows.append(row)
    stats = {key:sum(r.get(key,0) for r in rows) for key in (
        "orders","debits","duplicates","missing","conflicts","located","recognized","false_confirmation",
        "samples","written_bytes")}
    stats["failures"] = sum("failure" in r for r in rows)
    for key in ("takeover_ms","repoll_ms","drain_ms","peak"):
        stats[key] = percentiles(r[key] for r in rows if r.get(key) is not None)
    cycles = [cycle for c in cases if "truth" in c for cycle in c["truth"]["overhead"]["cycles"]]
    for key in ("read_ms","bytes"):
        stats[key] = percentiles(c[key] for c in cycles)
    tests = data["stress"]
    queue = compare(tests["mixed"])
    for row in tests["mixed"]:
        assert len(row["queue"])==len(row["wait_samples"])==12 and row["plan"][0]["Plan"]
        assert row["polls"] == (20 if row["arm"]=="before" else 12)
    for arm in ("tree","delayed-A3"):
        run = tests[arm]
        n = len(run["requests"])
        assert n==len(run["rows"])==24 and all(r["status"]==202 for r in run["requests"])
        assert run["published_per_s"] == round(n/run["total_s"],2)
        assert run["accepted_per_s"] == round(n/run["intake_s"],2)
        assert run["queue_ms"] == percentiles(r["queue_ms"] for r in run["rows"])
        assert all(r["version"]==r["published_version"] and not r["foreign"] and r["state"]=="succeeded"
                   and (arm!="tree" or r["policy"]=="r4") for r in run["rows"])
        queue[arm] = {k:v for k,v in run.items() if k not in ("rows","requests")}
    control = next(c for c in cases if c.get("truth",{}).get("phase")=="between")
    checks = negative_controls(control)
    assert all(checks.values())
    return dict(stats=stats,queue=queue,rows=rows,negative_controls=checks)


def seal(run, bench):
    root, load = output(run), output(bench)
    data = dict(protocol=read(root/"protocol.json"), cases=[extract(f) for f in sorted(root.glob("trial-*"))],
                stress={k:read(load/(k+".json")) for k in ("tree","delayed-A3")})
    data["stress"]["mixed"] = [read(p) for p in sorted(load.glob("queue-*.json"))]
    summary = summarize(data)
    assert read(load/"summary.json")==summary["queue"]
    for name, expected in data["protocol"]["code"].items():
        source = Path(name).resolve()
        assert source.is_relative_to(Path.cwd()) and source.suffix==".py"
        assert hashlib.sha256(source.read_bytes()).hexdigest()==expected
    ARCHIVE.mkdir(exist_ok=False)
    body = gzip.compress(json.dumps(data,ensure_ascii=False,separators=(",",":")).encode(),mtime=0)
    (ARCHIVE/"trials.json.gz").write_bytes(body)
    save(ARCHIVE/"summary.json",summary)
    save(ARCHIVE/"manifest.json",dict(matrix=run,service=bench,protocol=data["protocol"],sha256={
        n:hashlib.sha256((ARCHIVE/n).read_bytes()).hexdigest() for n in ("trials.json.gz","summary.json")}))
    print(summary["stats"])


def archive():
    manifest = read(ARCHIVE/"manifest.json")
    assert set(manifest["sha256"])=={"trials.json.gz","summary.json"}
    for name,expected in manifest["sha256"].items():
        assert hashlib.sha256((ARCHIVE/name).read_bytes()).hexdigest()==expected
    data = json.loads(gzip.decompress((ARCHIVE/"trials.json.gz").read_bytes()))
    assert data["protocol"]==manifest["protocol"]
    return data


def sample():
    return archive()["cases"][1]


def demo():
    case = sample()
    recording = {k:case[k] for k in ("alert","early","final")}
    with isolated() as db, TestClient(build(db)) as http:
        def record(key):
            snap = Recording.model_validate(recording[key])
            snap.origin = "replay"
            return db.record(snap)

        original = record("early")
        event = http.post("/alerts",json=recording["alert"]).raise_for_status().json()[0]
        ident = event["incident_id"]
        history = []
        for mode in ("first","replay","latest"):
            if mode == "first":
                key = event["job_id"]
            else:
                key = http.post(f"/incidents/{ident}/investigations",params={"mode":mode}).raise_for_status().json()["job_id"]
            assert work(db,"replay-worker",variant="R4")
            job = http.get(f"/investigations/{key}").raise_for_status().json()
            assert job["state"]=="succeeded"
            assert job["snapshot_id"] == (newest if mode=="latest" else original)
            info = job["report"]["investigation"]
            assert info["origin"]=="replay"
            print("脱敏录制回放", mode, job["snapshot_id"][:12], info["signals"],info["inventory"])
            if mode != "latest":
                assert "consumer_crash" not in info["signals"] and "processed_uncommitted" in info["signals"]
            else:
                assert info["drained"] and info["inventory"]["reconciled"] and info["redeliveries"]
            history.append(key)
            if mode=="first":
                newest = record("final")
        # Export local links so the evidence remains readable after the private DB exits.
        links = {"/ui":"index.html", f"/incidents/{ident}":"incident.json"}
        save(OUT/"incident.json",http.get(f"/incidents/{ident}").raise_for_status().json())
        for i,key in enumerate(history):
            path = f"/investigations/{key}"
            job = http.get(path).raise_for_status().json()
            links[path] = f"job-{i}.json"
            links["/ui"+path] = f"job-{i}.html" if i<2 else "index.html"
            save(OUT/links[path],job)
            for ref in job["report"]["refs"]:
                url = path+"/evidence/"+ref
                links[url] = ref+".json"
                save(OUT/links[url],http.get(url).raise_for_status().json())
        for key in history:
            path = "/ui/investigations/"+key
            page = http.get(path).raise_for_status().text
            for url, filename in links.items():
                page = page.replace(f'href="{url}"',f'href="{filename}"')
            assert 'href="/' not in page and "脱敏录制回放" in page
            (OUT/links[path]).write_text(page)
        print("离线事故页", (OUT/"index.html").resolve())


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=["demo","seal","audit","check"])
    parser.add_argument("--matrix")
    parser.add_argument("--service")
    args = parser.parse_args()
    if not __debug__:
        raise SystemExit("audit assertions required")
    if args.action=="seal":
        seal(args.matrix,args.service)
    elif args.action=="check":
        check_run(args.matrix)
    elif args.action=="demo":
        demo()
    else:
        result = summarize(archive())
        assert result == read(ARCHIVE/"summary.json")
        print("R4 replay and reconciled recovery trials",result["stats"])
