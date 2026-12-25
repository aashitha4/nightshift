"""Kaggle job, 2x T4: serve the 30B teacher with vLLM and let it work every training incident as the full agent.

Needs no secrets: the model is public, and the incidents and the nightshift wheel come in with the input dataset.
"""
import hashlib
import os
import subprocess
import sys
import tarfile
import time
import urllib.request
from pathlib import Path

VLLM = "0.34.0"
REPO, REVISION = "Qwen/Qwen3-30B-A3B-GPTQ-Int4", "9b534e4318b7ebc3c961a839f13eb18b1833f441"
WORK, TMP = Path("/kaggle/working"), Path("/tmp/nightshift")


def sh(*cmd: str) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


sh("nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv")
TMP.mkdir(parents=True, exist_ok=True)
payload = next(Path("/kaggle/input").rglob("payload.pack"))
if hashlib.sha256(payload.read_bytes()).hexdigest() != os.environ["PAYLOAD_SHA256"]:
    sys.exit("the input dataset is not the version this job was made for")
with tarfile.open(payload) as tar:
    tar.extractall(TMP, filter="data")
wheel = next(TMP.glob("nightshift-*.whl"))
sh(sys.executable, "-m", "pip", "install", "-q", f"vllm=={VLLM}")
sh(sys.executable, "-m", "pip", "install", "-q", f"nightshift[agent,bench] @ file://{wheel}")
sh(sys.executable, "-c", f"from huggingface_hub import snapshot_download as d; d({REPO!r}, revision={REVISION!r}, "
   f"local_dir='/tmp/teacher', allow_patterns=['*.json', '*.safetensors', '*.txt'])")

log = open(WORK / "vllm.log", "w")  # noqa: SIM115 - open as long as the server
server = subprocess.Popen(["vllm", "serve", "/tmp/teacher", "--served-model-name", "qwen3-30b-a3b",
                           "--tensor-parallel-size", "2", "--dtype", "half", "--max-model-len", "8192",
                           "--gpu-memory-utilization", "0.92", "--port", "8000"], stdout=log, stderr=subprocess.STDOUT)
try:
    for _ in range(300):
        if server.poll() is not None:
            break
        try:
            urllib.request.urlopen("http://127.0.0.1:8000/health", timeout=5)
            break
        except OSError:
            time.sleep(5)
    else:
        server.kill()
    if server.poll() is not None:
        print((WORK / "vllm.log").read_text()[-6000:])
        sys.exit("vLLM did not start")
    sh("nightshift", "train", "sample", "--bundles", str(TMP), "--labels", str(TMP / "labels.json"),
       "--out", str(WORK / "samples"), "--model-url", "http://127.0.0.1:8000", "--model", "qwen3-30b-a3b",
       "--samples", os.environ.get("SAMPLES", "8"), "--limit", os.environ.get("LIMIT", "0"),
       "--hours", os.environ.get("HOURS", "8"))
finally:
    server.terminate()
with tarfile.open(WORK / "samples.tar.gz", "w:gz") as tar:
    tar.add(WORK / "samples", "samples")
sh("rm", "-rf", str(WORK / "samples"))
