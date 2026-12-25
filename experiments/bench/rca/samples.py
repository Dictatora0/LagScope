"""Deterministic synthetic worlds. Only a reconstructed Snapshot crosses into a strategy."""
import random
from hashlib import sha256

from lagscope.telemetry import Message, Point, Scope, Segment, Snapshot, Witness
from lagscope.events import digest

# Variants of one common prefix share a group and NEVER straddle splits.
SPLITS = {
    "dev": [(101, ("lock","pool","broken")), (102, ("healthy",)), (103, ("missing",))],
    "test": [(201,("lock","pool","unrelated","missing")), (202,("lock","pool")),
             (203,("broken",)), (204,("rebalance",)), (205,("healthy",)),
             (206,("batch",)), (207,("both",)), (208,("surge",)), (209,("timeout",)),
             (210,("lock",)), (211,("pool",))],
}


def generate(seed, mode):
    rng = random.Random(seed)
    def key(length=16):
        return f"{rng.getrandbits(length*4):0{length}x}"
    start = 1700000000 + seed*120
    scope = Scope(env="lab", group="g"+key(6), cluster="c"+key(6), topic="t"+key(6),service="consumer")
    normal = mode in ("healthy","rebalance")
    slow = not normal and mode not in ("batch","surge")
    units = 10+seed%5
    partitions = 1+seed%3
    points = []
    incoming = completed = commit = 0
    def partition(n):
        return [n//partitions + int(i < n%partitions) for i in range(partitions)]
    for i in range(7):
        if i:
            incoming += units*(2 if i>3 and mode=="surge" else 1)
            completed += 5 if i>3 and slow else units
            commit += 5 if i>3 and (slow or mode=="batch") else units
        points.append(Point(t=start+2*i, end=partition(incoming),commit=partition(commit),
                    completed=completed,failed=0,committed_count=commit,commit_errors=0,
                    members=0 if mode=="rebalance" and i==4 else 1, api=60+rng.randrange(6),
                    handler=(340 if slow and i>3 else 41)+rng.randrange(9),
                    log=rng.choice(["cache miss","dispatch accepted","periodic retry","connection returned"]),
                    sync_peer=rng.choice(["shipping","pricing","catalog"])))
    messages=[]
    for i in range(15 if slow else 0):
        trace, producer, order = key(32),key(),key()
        kind = ("lock" if i%2 else "pool") if mode=="both" else mode
        begin = (start+6)*1000 + i*400 + rng.randrange(6,33)
        latency = rng.randrange(320,361)
        segment_ids = [key() for _ in range(5)]
        pid = 1000+seed+i
        depth = seed%2
        acq = 273 if kind=="pool" else 3
        sql = 275 if kind not in ("pool","unrelated") else 5
        spans = []
        for k, a,b,parent in (("consumer",0,latency,producer),
                    ("client",3,latency-4,segment_ids[0]),("server",4,latency-6,segment_ids[1]),
                    ("acquire",6,6+acq,segment_ids[2]),("sql",8+acq,8+acq+sql,segment_ids[2])):
            ident = segment_ids[len(spans)]
            spans.append(Segment(kind=k,trace=trace,span=ident,parent=parent,start=begin+a,stop=begin+b,
                         result="ok",pid=pid if k=="sql" else None))
        unrelated = key(32)
        lock = Witness(t=begin+80,trace=trace,span=segment_ids[4],pid=pid,blocker=pid+1000,
                       wait="Lock",event="transactionid",resource="inventory")
        pool = Witness(t=begin+80,trace=trace,span=segment_ids[3],size=4,busy=4,queued=2)
        w = [pool] if kind=="pool" else [lock]
        if kind=="missing":
            w=[]
        if kind=="unrelated":
            lock.trace=unrelated
        if kind=="broken":
            spans[2].parent=producer
        if kind=="timeout":
            spans[-1].result="timeout"
            spans[-1].sqlstate="57014"
            w=[]
        if seed%2 and kind!="unrelated":
            ghost = (lock if kind=="pool" else pool).model_copy(update={"trace":unrelated})
            w.insert(0,ghost)
        if depth:
            spans.reverse()
        messages.append(Message(topic=scope.topic,partition=i%partitions,offset=(3*units+i)//partitions,
                        order=order,delivery=1,trace=trace,producer=producer,visible_ms=begin+latency+2,
                        committed=True,segments=spans,witnesses=w))
    snap = Snapshot(source="synthetic",scope=scope,step=2,baseline_end=start+6,
                    decision=start+12,points=points,messages=messages)
    physical = {"lock":["row_lock"],"pool":["pool_exhaustion"],"both":["row_lock","pool_exhaustion"],
                "missing":["row_lock"],"broken":["row_lock"],"timeout":["statement_timeout"]}.get(mode,[])
    identifiable = physical if mode in ("lock","pool","both") else []
    label = dict(group=seed, physical=physical, mechanisms=identifiable, unrelated=mode=="unrelated",
                 missing=mode in ("missing","broken","timeout","unrelated"),
                 primary="normal" if normal else "slow" if slow else "surge" if mode=="surge" else "insufficient")
    return snap,label


def suite(split):
    for group,modes in SPLITS[split]:
        for mode in modes:
            snap,label=generate(group,mode)
            yield digest(snap.model_dump(mode="json",exclude_none=True)),snap,label
