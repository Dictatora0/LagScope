"""Independent scoring. Never called by the planner or verifier."""
import random
from collections import Counter, defaultdict
from statistics import median


def assess(r,label):
    report=r.get("report",{})
    d=report.get("investigation") or {}
    stats=r["stats"]
    expected=set(label["mechanisms"])
    got=set(d.get("mechanisms",[]))
    err=r.get("error") or stats.get("error")
    primary={c["cause"] for c in report.get("candidates",[]) if c["support"]}
    valid=d.get("status")=="verified" and d.get("component")=="inventory" and not err
    success=bool(valid and got==expected and expected)
    actual=next(iter(primary),report.get("state"))
    return dict(group=label["group"],primary_hit=actual==label["primary"],primary=actual,
                single=len(expected)==1,hit=success,multi=len(expected)>1,tp=len(got&expected) if valid else 0,
                count=len(got),truth=len(expected),wrong=bool(got and not success),
                missing=label["missing"],refused=not got and not err,unrelated=label["unrelated"],
                rejected=d.get("rejected",[]),error=err,proposed=(d.get("proposal") or {}).get("mechanisms",[]),
                cost=stats)


def summarize(data):
    def ratio(items,key):
        return [sum(int(x[key]) for x in items),len(items)]
    mult=[x for x in data if x["multi"]]
    def total(k):
        values=[r["cost"].get(k) for r in data if k not in ("input_tokens","output_tokens") or r["cost"].get("rounds")]
        return round(sum(values),3) if values and None not in values else None
    return dict(n=len(data),groups=len({x["group"] for x in data}),
        joint=ratio([x for x in data if x["single"]],"hit"),
        primary=ratio(data,"primary_hit"),coverage=ratio(data,"hit"),
        wrong=ratio(data,"wrong"),unrelated_errors=ratio([x for x in data if x["unrelated"]],"wrong"),
        missing_refusals=ratio([x for x in data if x["missing"]],"refused"),
        multi_precision=[sum(x["tp"] for x in mult),sum(x["count"] for x in mult)],
        multi_recall=[sum(x["tp"] for x in mult),sum(x["truth"] for x in mult)],
        errors=dict(Counter(x["error"] for x in data if x["error"])),
        rejected=sum(bool(x["rejected"]) for x in data),
        escalated=sum(x["cost"].get("route")=="DEEP" for x in data),
        costs={k:total(k) for k in ("tool_calls","rounds","input_tokens","output_tokens","rechecks","tool_ms","inference_ms")})


def paired(table,left,right):
    groups=defaultdict(list)
    counts=dict(both=0,left_only=0,right_only=0,neither=0)
    for row in table.values():
        if not row[left]["single"]:
            continue
        a,b=row[left]["hit"],row[right]["hit"]
        counts[("neither","right_only","left_only","both")[2*int(a)+int(b)]]+=1
        groups[row[left]["group"]].append(int(a)-int(b))
    rng=random.Random(7303)
    diffs=[]
    if groups:
        for _ in range(2000):
            draw=[x for group in rng.choices(list(groups.values()),k=len(groups)) for x in group]
            diffs.append(sum(draw)/len(draw))
        diffs.sort()
    return dict(counts=counts,groups=len(groups),delta95=[diffs[49],diffs[1949]] if diffs else None)


def score(raw, labels):
    table=defaultdict(dict)
    for r in raw:
        key=r["key"]
        if r["arm"] in table[key]:
            raise ValueError("duplicate")
        table[key][r["arm"]]=assess(r,labels[key])
    if set(table)!=set(labels) or any(set(v)!=set("ABCDE") for v in table.values()):
        raise ValueError("unpaired")
    return dict(all={a:summarize([v[a] for v in table.values()]) for a in "ABCDE"},
                difficult={a:summarize([v[a] for v in table.values() if v["A"]["primary"]=="slow"]) for a in "ABCDE"},
                pairs={k:paired(table,*k) for k in ("DC","DE","BE")})
