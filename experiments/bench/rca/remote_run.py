"""Linux lab runner. No upload of user supplied snapshots is supported."""
import argparse
import hashlib
import json
import os
import signal
import sys
from pathlib import Path

from experiments.bench.lab_model import MODEL, RUN, check_gpu, interrupted, serve, stage
from experiments.bench.rca import save, rows
from experiments.bench.rca.experiment import run
from experiments.bench.rca.samples import suite


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("split",choices=["dev","test"])
    args=parser.parse_args()
    if sys.platform!="linux" or Path.cwd()!=Path(__file__).resolve().parents[3]:
        raise SystemExit("use an isolated lab directory")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    frozen=json.loads(Path("inputs.json").read_text())
    samples=[(k,s) for k,s,_ in suite(args.split)]
    assert [k for k,s in samples]==frozen[args.split] and all(s.source=="synthetic" for k,s in samples)
    for p,h in frozen["code"].items():
        if hashlib.sha256(Path(p).read_bytes()).hexdigest()!=h:
            raise ValueError("code digest mismatch: "+p)
    dest=Path(args.split)
    dest.mkdir()
    for sub in ("tmp","home","cache"):
        (RUN/sub).mkdir(exist_ok=True,parents=True)
    gpu=check_gpu()
    model_dir=RUN/"models"
    digest=stage(Path("/var/snap/ollama/common/models"),model_dir)
    check_gpu()
    with serve(dest,model_dir,digest) as (port,version,details):
        save(dest/"meta.json",dict(gpu=gpu,version=version,details=details,digest=digest,model=MODEL,
                                    split=args.split,parameters=frozen["parameters"]))
        os.environ.update(RCA_MODEL=MODEL,RCA_BASE_URL=f"http://127.0.0.1:{port}/v1",RCA_API_KEY="offline",
                          ENABLE_TELEMETRY="false", LITELLM_LOCAL_MODEL_COST_MAP="True",
                          HOME=str(RUN/"home"),TMPDIR=str(RUN/"tmp"))
        run(samples,dest/"rows.jsonl",live=True)
    result=rows(dest/"rows.jsonl")
    requests=[l.split(" | ")[-1] for l in (dest/"runner.log").read_text().splitlines()
              if "/v1/chat/completions" in l and "POST" in l]
    save(dest/"finished.json",dict(rows=len(result), http_requests=len(requests),
        model_requests=sum(r["stats"]["rounds"] or 0 for r in result),
        sha256=hashlib.sha256((dest/"rows.jsonl").read_bytes()).hexdigest()))


if __name__=="__main__":
    main()
