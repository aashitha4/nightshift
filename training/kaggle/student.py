"""Kaggle job, 2x T4: QLoRA fine-tuning of the 4B student on accepted teacher answers. Needs no secrets."""
import hashlib
import os
import subprocess
import sys
import tarfile
from pathlib import Path

PINS = ["trl==1.20.0", "transformers==5.27.1", "peft==0.22.0", "bitsandbytes==0.51.0", "accelerate==1.16.0",
        "datasets==5.2.0"]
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
sh(sys.executable, "-m", "pip", "install", "-q", *PINS)
sh(sys.executable, "-m", "pip", "install", "-q", str(next(TMP.glob("nightshift-*.whl"))))
sh("accelerate", "launch", "--multi_gpu", "--num_processes", "2", "--mixed_precision", "fp16",
   "-m", "nightshift.train.sft", "--data", str(TMP / "data"), "--out", "/tmp/adapter",
   "--max-steps", os.environ.get("MAX_STEPS", "-1"))
with tarfile.open(WORK / "adapter.tar.gz", "w:gz") as tar:
    for name in ("adapter_config.json", "adapter_model.safetensors", "training.json"):
        tar.add(f"/tmp/adapter/{name}", f"adapter/{name}")
