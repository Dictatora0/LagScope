"""Bundle code only. The receiver reconstructs each synthetic observation independently."""
import hashlib
import io
import json
import tarfile
from pathlib import Path

from experiments.bench.rca import OUT, save
from experiments.bench.rca.samples import SPLITS, suite

FILES = ["LICENSE", "NOTICE", "holmes/core/tools_utils/tool_executor.py",
         "experiments/__init__.py", "experiments/bench/__init__.py", "experiments/bench/lab_model.py",
         "experiments/bench/remote.py", "experiments/bench/rca/protocol.txt"]
FILES += ["lagscope/"+x for x in ("__init__.py","agent.py","runbook.v2.md","recheck.py",
    "deep.py","diagnosis.py","telemetry.py","events.py","planner.py")]
FILES += ["experiments/bench/rca/"+x+".py" for x in ("__init__","experiment","samples","remote_run","score")]


def build():
    files = {}
    for name in FILES:
        p=Path("vendor", name) if name.startswith("holmes/") else Path(name)
        if p.absolute()!=p.resolve() or not p.is_file():
            raise ValueError(name)
        files[name]=p.read_bytes()
    manifest=dict(code={p:hashlib.sha256(b).hexdigest() for p,b in files.items()},
                  parameters=dict(temperature=0,read_limit=7,parallel=2,model="qwen3.5:9b",
                                  max_tokens=400,rounds=6,timeout=85))
    for split in SPLITS:
        manifest[split]=[k for k,_,_ in suite(split)]
    assert not set(manifest["dev"]) & set(manifest["test"])
    files["inputs.json"]=json.dumps(manifest,indent=2).encode()
    folder=OUT
    folder.mkdir(parents=True,exist_ok=False)
    archive=folder/"bundle.tgz"
    with tarfile.open(archive,"w:gz") as tar:
        for name,data in files.items():
            item=tarfile.TarInfo(name)
            item.mode=0o600
            item.size=len(data)
            tar.addfile(item,io.BytesIO(data))
    save(OUT/"inputs.json",manifest)
    print(archive,hashlib.sha256(archive.read_bytes()).hexdigest())


if __name__=="__main__":
    build()
