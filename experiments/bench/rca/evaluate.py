"""Recompute paired results locally. Never connects to a model server."""
import json
import os
from statistics import median

from lagscope.events import digest
from lagscope.telemetry import Snapshot
from experiments.bench.rca import OUT, REFERENCE, output, rows, save
from experiments.bench.rca.experiment import run
from experiments.bench.rca.samples import suite
from experiments.bench.rca.score import score


def read(p):
    return json.loads(p.read_text())


def interval(s, start):
    a,b = s.points[start],s.points[start+3]
    dt = b.t-a.t
    selection = [m for m in s.messages if m.committed and a.sampled_ms < m.visible_ms <= b.sampled_ms]
    def med(kind):
        return median(p.stop-p.start for m in selection for p in m.segments if p.kind==kind)
    incoming = sum(b.end)-sum(a.end)
    commits = sum(b.commit)-sum(a.commit)
    return dict(input_s=round(incoming/dt,3), processed_s=round((b.completed-a.completed)/dt,3),
                lag_s=round((incoming-commits)/dt,3), lag=sum(b.end)-sum(b.commit),
                samples=len(selection), sql_ms=med("sql"), acquire_ms=med("acquire"),
                http_ms=med("client"), handler_ms=med("consumer"))


def captures(folder=REFERENCE):
    # Independent labels from the experiment controller plus raw, pre-release witnesses.
    # A failed injection or broken archive aborts validation; never silently omit a row.
    for d in sorted((folder/"captures").glob("run-*")):
        check = read(d/"recovery.json")
        job = read(d/"job.json")
        mode = check["controller"]
        snap = Snapshot.model_validate(read(d/"snapshot.json"))
        after = Snapshot.model_validate(read(d/"release.json"))
        assert after.scope == snap.scope and after.points[:7] == snap.points and len(after.points)==10
        key = digest(snap.model_dump(mode="json"))
        assert job["state"]=="succeeded" and job["snapshot_id"]==key
        assert check["drained"][1] == check["drained"][2]
        assert check["sent"]==check["distinct"]==check["reserved"]==check["completed"]==check["committed"]
        assert check["sent"]==sum(check["drained"][1]) and not check["failed"] and not check["commit_errors"]
        phases = [interval(after,i) for i in (0,3,6)]
        before, fault, released = phases
        assert abs(fault["input_s"]-released["input_s"])<1
        assert fault["lag_s"]>0>released["lag_s"] and fault["processed_s"]<released["processed_s"]
        start,end=snap.points[3].sampled_ms,snap.points[6].sampled_ms
        witnesses = [(m,w) for m in snap.messages for w in m.witnesses if start<=w.t<=end]
        assert witnesses
        def linked(m,w):
            return any(seg.span==w.span and seg.start<=w.t<=seg.stop and seg.trace==w.trace==m.trace
                       and seg.result=="ok" and ((seg.kind=="sql" and w.pid==seg.pid and w.blocker
                          and w.wait=="Lock" and w.event in ("tuple","transactionid"))
                       if mode=="lock" else (seg.kind=="acquire" and w.busy==w.size and w.queued))
                       for seg in m.segments)
        unrelated = mode=="independent"
        positive = sum(bool(linked(m,w)) for m,w in witnesses)
        if unrelated:
            assert all(m.trace!=w.trace and w.wait=="Lock" and w.blocker for m,w in witnesses)
            cause = []
        else:
            stage = {"lock":"sql_ms","pool":"acquire_ms"}[mode]
            assert positive and fault[stage]>released[stage]+20
            cause = ["row_lock" if mode=="lock" else "pool_exhaustion"]
        yield key,snap,dict(group=d.name,primary="slow",physical=mode,mechanisms=cause,
                  missing=unrelated,unrelated=unrelated,witnesses=len(witnesses),linked=positive,
                  phases=phases,job=job["id"],sent=check["sent"])


def datasets(folder=REFERENCE):
    recorded = list(captures(folder))
    if not recorded:
        raise ValueError("no captures")
    return {"recorded":recorded, "dev":list(suite("dev")), "test":list(suite("test"))}


def main():
    path = OUT / "offline"
    path.mkdir(exist_ok=False,parents=True)
    result = {}
    capture = os.environ.get("RCA_CAPTURE")
    for name, items in datasets(output(capture) if capture else REFERENCE).items():
        file = path/(name+".jsonl")
        run([(k,s) for k,s,_ in items],file)
        labels = {k:l for k,_,l in items}
        save(path/(name+"-labels.json"),labels)
        result[name] = score(rows(file),labels)
    save(path/"summary.json",result)
    print("D/E = offline-contract only",path)


if __name__=="__main__":
    main()
