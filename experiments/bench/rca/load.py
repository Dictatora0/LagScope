"""Loopback server and independent queue consumers. Only the inference runner is replaced."""
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

import httpx
from tenacity import retry, stop_after_delay, wait_fixed

from lagscope.demo import EXAMPLES
from lagscope.engine import execute
from lagscope.store import Store, total_cost
from lagscope.telemetry import Snapshot
from lagscope.worker import work
from experiments.bench.db import counts, isolated
from experiments.bench.http_smoke import await_job
from experiments.bench.rca import OUT, save


def delayed(snapshot,attempt,heartbeat,**kwargs):
    version=int(attempt.split("/")[-1])
    key=snapshot.scope.group
    time.sleep(.045 if key not in ("cancel","kill") or version>1 else 2)
    if key in ("timeout","rate_limit") and version==1:
        return dict(error=key,stats=dict(rounds=1,tool_calls=0))
    return execute(snapshot,attempt,"A3")


def consume(flag):
    store=Store(lease=1.3)
    holder=f"w{os.getpid()}"
    Path(flag).touch(exist_ok=False)
    with store.pooled():
        while Path(flag).exists():
            if not work(store,holder,runner=delayed):
                time.sleep(.025)


def launch(stack,cmd,home):
    env=dict(PATH=os.environ["PATH"],HOME=home,RCA_SCHEMA=os.environ["RCA_SCHEMA"],
             LAGSCOPE_DB_DIR=Store._options()["host"],ENABLE_TELEMETRY="false",
             ENABLE_CONVERSATION_WORKER="false",LITELLM_LOCAL_MODEL_COST_MAP="True",
             LAGSCOPE_API_KEY=Path(home).name)
    p=subprocess.Popen([sys.executable,"-m",*cmd],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    def close():
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
    stack.callback(close)
    return p


@retry(wait=wait_fixed(.025),stop=stop_after_delay(35),reraise=True)
def until(check):
    assert check()


def pct(values):
    ordered=sorted(v for v in values if v is not None)
    return [round(ordered[ceil(len(ordered)*p)-1],2) if ordered else None for p in (.5,.95)]


def jobs(db):
    with db.connect() as conn:
        return conn.execute("""SELECT i.consumer_group AS name, j.id,j.state,j.version,j.error,
          EXTRACT(EPOCH FROM (a.started_at-j.created_at))*1000::float AS queue_ms,
          EXTRACT(EPOCH FROM (j.finished_at-j.created_at))*1000::float AS total_ms,
          r.version AS published_version, r.body->'refs' AS refs
          FROM jobs j JOIN incidents i ON i.id=j.incident_id
          LEFT JOIN attempts a ON j.id=a.job_id AND a.version=1
          LEFT JOIN reports r ON r.job_id=j.id ORDER BY j.created_at""").fetchall()


def run(kind,nworkers):
    names=({"hot":["hot"]*100,"distinct":[f"n{i}" for i in range(100)],
            "overload":[f"n{i}" for i in range(340)],"fault":["kill","cancel","timeout","rate_limit"]})[kind]
    with isolated() as db, TemporaryDirectory() as home, ExitStack() as stack:
        template=json.loads((EXAMPLES/"alerts.json").read_text())["alerts"][0]
        snapshot=Snapshot.model_validate_json((EXAMPLES/"observations.json").read_text())
        with db.pooled():
            for name in sorted(set(names)):
                snapshot.scope.group=name
                db.record(snapshot)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0))
            port=sock.getsockname()[1]
        server=launch(stack,["uvicorn","lagscope.server:app","--host","127.0.0.1","--port",str(port)],home)
        client=stack.enter_context(httpx.Client(base_url=f"http://127.0.0.1:{port}/api/incident",
                     trust_env=False,timeout=12,headers={"X-API-Key":Path(home).name}))
        assert await_job(client,"/incidents")==[] and server.poll() is None
        def start(i):
            flag=Path(home)/str(i)
            p=launch(stack,["experiments.bench.rca.load","worker",str(flag)],home)
            until(lambda: flag.exists() and p.poll() is None)
            return p
        workers=[start(i) for i in range(nworkers)]
        finished=Event()
        gauge=[]
        def monitor():
            with db.connect() as conn:
                conn.autocommit=True
                while not finished.is_set():
                    gauge.append(conn.execute("""SELECT count(*) FILTER(WHERE state IN ('queued','retry')) AS backlog,
                       count(*) FILTER(WHERE state='running' AND lease_until>statement_timestamp()) AS leases,
                       count(*) FILTER(WHERE state IN ('queued','retry','running')) AS active FROM jobs""").fetchone())
                    finished.wait(.02)
        thread=Thread(target=monitor)
        thread.start()
        stack.callback(thread.join,3)
        stack.callback(finished.set)

        def submit(name):
            alert=dict(template,labels=dict(template["labels"], group=name))
            begin=time.perf_counter()
            try:
                response=client.post("/alerts",json={"alerts":[alert]})
                status=response.status_code
                job=response.json()[0]["job_id"] if status==202 else None
            except Exception as e:
                status,job=type(e).__name__,None
            return dict(name=name,status=status,job=job,latency_ms=round(1000*(time.perf_counter()-begin),3))

        started=time.perf_counter()
        if kind=="fault":
            delivered=[]
            for name in names:
                rec=submit(name)
                delivered.append(rec)
                if name in ("cancel","kill"):
                    path="/investigations/"+rec["job"]
                    until(lambda:client.get(path).json()["state"]=="running")
                    if name=="kill":
                        owner=client.get(path).json()["holder"]
                        victim=next(p for p in workers if owner==f"w{p.pid}")
                        victim.kill()
                        victim.wait()
                        workers.append(start(nworkers+1))
                    else:
                        client.post(path+"/cancel").raise_for_status()
        else:
            with ThreadPoolExecutor(40) as pool:
                delivered=list(pool.map(submit,names))
        end=time.perf_counter()
        deadline=end+50
        while time.perf_counter()<deadline:
            if gauge and gauge[-1]["active"]==0 and not any(
                r["state"] in ("queued","retry","running") for r in jobs(db)):
                break
            time.sleep(.04)
        stop=time.perf_counter()
        finished.set()
        thread.join()
        final=jobs(db)
        totals=counts(db)
        accepted=[r for r in delivered if r["status"]==202]
        rejected=[r for r in delivered if r["status"]==429]
        with db.connect() as conn:
            attempts=conn.execute("SELECT job_id,version,holder,error,started_at,ended_at,stats FROM attempts").fetchall()
            foreign=conn.execute("""SELECT count(*) AS n FROM reports r
                CROSS JOIN LATERAL jsonb_array_elements_text(r.body->'refs') x
                LEFT JOIN evidence e ON e.id=x.value AND e.job_id=r.job_id AND e.version=r.version
                WHERE e.id IS NULL""").fetchone()["n"]
        for job in final:
            attempts_for_job = [a for a in attempts if a["job_id"]==job["id"]]
            job["total_cost"] = total_cost(attempts_for_job)
        errors=Counter(r["error"] for r in attempts if r["error"])
        summary=dict(kind=kind,workers=nworkers,concurrency=1 if kind=="fault" else 40,
              input=len(names),accepted=len(accepted),responses=Counter(str(x["status"]) for x in delivered),
              rejection_rate=len(rejected)/len(names),db=totals,terminal=Counter(r["state"] for r in final),
              attempts_errors=errors,foreign_refs=foreign,peak={k:max(s[k] for s in gauge) for k in gauge[0]},
              ingress_rps=round(len(accepted)/(end-started),2),published_rps=round(totals["reports"]/(stop-started),2),
              intake_s=end-started,drain_s=stop-end,elapsed_s=stop-started,
              intake_ms=pct([r["latency_ms"] for r in delivered]),
              queue_ms=pct([r["queue_ms"] for r in final]),total_ms=pct([r["total_ms"] for r in final]))
        path=OUT/"load"/f"{kind}-{nworkers}.json"
        save(path,dict(summary=summary,requests=delivered,jobs=final,attempts=attempts))
        print(summary,flush=True)
        assert foreign==0 and len(accepted)==totals["deliveries"]
        assert len(accepted)+len(rejected)==len(names)
        assert {r["job"] for r in accepted}=={str(r["id"]) for r in final}
        assert not {r["name"] for r in rejected} & {r["name"] for r in final}
        assert summary["peak"]["leases"]<=min(4,nworkers) and summary["peak"]["active"]<=256
        assert all(r["state"]=="cancelled" or (r["state"]=="succeeded" and
                   r["published_version"]==r["version"] and r["refs"]) for r in final)
        if kind=="fault":
            assert all(errors[x]==1 for x in ("lease_expired","cancelled","timeout","rate_limit"))
        elif kind=="overload":
            assert rejected


if __name__=="__main__":
    if sys.argv[1:2]==["worker"]:
        consume(sys.argv[2])
    elif sys.argv[1:]:
        run(sys.argv[1],int(sys.argv[2]))
    else:
        for count in (1,2,4):
            for kind in ("hot","distinct","overload"):
                run(kind,count)
        run("fault",2)
