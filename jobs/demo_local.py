"""Linux x86_64: verified official Cassandra, pipeline twice and optional tests."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
VERSION = "5.0.6"
BASE = f"https://archive.apache.org/dist/cassandra/{VERSION}/"
ARCHIVE = f"apache-cassandra-{VERSION}-bin.tar.gz"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tests", action="store_true")
    args = parser.parse_args()
    tools = ROOT / "local_tools"
    tools.mkdir(exist_ok=True)
    tar = tools / ARCHIVE
    checksum = tools / (ARCHIVE + ".sha512")
    if not checksum.exists():
        urllib.request.urlretrieve(BASE + checksum.name, checksum)
    match = re.search(r"\b[0-9a-fA-F]{128}\b", checksum.read_text())
    if not match:
        raise ValueError("Unrecognized official SHA512 format")
    if not tar.exists():
        urllib.request.urlretrieve(BASE + ARCHIVE, tar)
    if hashlib.sha512(tar.read_bytes()).hexdigest().lower() != match.group().lower():
        raise ValueError("Cassandra archive checksum mismatch")
    cassandra = tools / ("apache-cassandra-" + VERSION)
    if not cassandra.exists():
        with tarfile.open(tar) as archive:
            archive.extractall(tools, filter="data")
    env = os.environ.copy()
    import jdk4py
    env.update(JAVA_HOME=str(jdk4py.JAVA_HOME), SPARK_LOCAL_IP="127.0.0.1", MAX_HEAP_SIZE="1G")
    logs = ROOT / "run/logs"
    logs.mkdir(parents=True, exist_ok=True)
    log = (logs / "cassandra.log").open("w")
    server = subprocess.Popen([str(cassandra / "bin/cassandra"), "-f"], cwd=ROOT, env=env,
                              stdout=log, stderr=subprocess.STDOUT)
    try:
        for attempt in range(180):
            if server.poll() is not None:
                raise RuntimeError("Cassandra exited; see run/logs/cassandra.log (is port 9042 occupied?)")
            try:
                from cassandra.cluster import Cluster
                probe = Cluster(["127.0.0.1"], port=9042, protocol_version=4, connect_timeout=2)
                try:
                    session = probe.connect()
                    session.execute("SELECT release_version FROM system.local")
                    break
                finally:
                    probe.shutdown()
            except Exception:
                time.sleep(1)
        else:
            raise RuntimeError("Cassandra CQL not ready")
        print("Cassandra CQL ready", flush=True)
        commands = [("pipeline_first", [sys.executable, "jobs/pipeline.py"]),
                    ("pipeline_rerun", [sys.executable, "jobs/pipeline.py"])]
        if args.tests:
            commands.append(("tests", [sys.executable, "tests/integration.py"]))
        for label, command in commands:
            with (logs / (label + ".log")).open("w") as stream:
                result = subprocess.run(command, cwd=ROOT, env=env, stdout=stream, stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f"{label} failed; see run/logs/{label}.log")
            print(label + " PASS", flush=True)
    finally:
        server.terminate()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()
        log.close()


if __name__ == "__main__":
    main()
