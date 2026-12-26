"""Local Kafka 3.9 KRaft + Prometheus. Only terminate processes started here."""
import os
import signal
import socket
import subprocess
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests
from tenacity import retry, stop_after_delay, wait_fixed

BASE = Path(".rca").resolve()
KAFKA = BASE / "download/kafka_2.13-3.9.1/bin"
PROM = BASE / "download/prometheus-3.5.0.darwin-arm64/prometheus"
PORTS = (39192, 39193, 39194, 39195)


def interrupted(signum, frame):
    raise KeyboardInterrupt


@contextmanager
def service(cmd: list, env: dict, log: Path):
    with log.open("xb") as stream:
        proc = subprocess.Popen(cmd, stdout=stream, stderr=subprocess.STDOUT, env=env)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


@retry(stop=stop_after_delay(30), wait=wait_fixed(.5), reraise=True)
def ready(kafka, prometheus):
    if kafka.poll() is not None or prometheus.poll() is not None:
        raise RuntimeError("a service exited, inspect the private logs")
    with socket.create_connection(("127.0.0.1", PORTS[0]), timeout=1):
        pass
    requests.get("http://127.0.0.1:39194/-/ready", timeout=1).raise_for_status()


@contextmanager
def instruments(*, scratch: Path = BASE, recovery=False):
    signal.signal(signal.SIGTERM, interrupted)
    for port in PORTS:
        with socket.socket() as check:
            check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            check.bind(("127.0.0.1", port))
            check.listen()
    folder = Path(tempfile.mkdtemp(prefix="observations-", dir=scratch))
    print(folder, flush=True)
    env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME", "LANG") if k in os.environ}
    env.update(HOME=str(folder), RCA_NATIVE="1", RCA_RECORDINGS=str(folder),
               RCA_INJECT=os.environ.get("RCA_INJECT", "0"), NO_PROXY="127.0.0.1,localhost",
               KAFKA_HEAP_OPTS="-Xms256m -Xmx512m", LOG_DIR=str(folder/"logs"))
    with tempfile.TemporaryDirectory(dir=folder) as tmp, ExitStack() as stack:
        config = folder / "broker.properties"
        config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:39193
listeners=PLAINTEXT://127.0.0.1:39192,CONTROLLER://127.0.0.1:39193
advertised.listeners=PLAINTEXT://127.0.0.1:39192
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={tmp}/kafka
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
""")
        if recovery:
            with config.open("a") as stream:
                print("group.min.session.timeout.ms=2500", file=stream)
        prom = folder / "prom.yml"
        prom.write_text(Path("experiments/lab/prometheus.yml").read_text().replace(
            "recorder:9101", "127.0.0.1:39195"))
        storage = KAFKA / "kafka-storage.sh"
        key = subprocess.check_output([storage, "random-uuid"], env=env, text=True).strip()
        if recovery:
            (folder / "cluster-id").write_text(key)
        subprocess.run([storage, "format", "-t", key, "-c", config], env=env, check=True)
        kafka = stack.enter_context(service([KAFKA/"kafka-server-start.sh", config],
                                            env, folder/"kafka.log"))
        prometheus = stack.enter_context(service(
            [PROM, "--web.listen-address=127.0.0.1:39194", f"--storage.tsdb.path={tmp}/metrics",
             f"--config.file={prom}"], env, folder/"prom.log"))
        ready(kafka, prometheus)
        yield folder, env, stack


def record() -> Path:
    with instruments() as (folder, env, stack):
        recorder = stack.enter_context(service(
            [sys.executable, "-m", "experiments.lab.record"], env, folder/"recorder.log"))
        if recorder.wait(timeout=300) or not (folder/"recovered.json").exists():
            raise RuntimeError(f"see {folder}/recorder.log")
    return folder


if __name__ == "__main__":
    directory = record()
    subprocess.run([sys.executable, "-m", "experiments.bench.eval", "--root", directory,
                    "--out", directory/"results"], check=True)
