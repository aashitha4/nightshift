#!/usr/bin/env bash
# Convert a PEFT LoRA adapter to GGUF with the llama.cpp version that will serve it.
#   lora-to-gguf.sh <adapter folder> <out.gguf> [folder with the base model's config and tokenizer]
set -euo pipefail
adapter=$1 out=$2 base=${3:-}
tag=b13368
src=${LLAMA_SRC:-/tmp/llama.cpp-$tag}
[ -d "$src" ] || git clone -q --depth 1 --branch "$tag" https://github.com/ggml-org/llama.cpp "$src"
python -c "import torch" 2>/dev/null || pip install -q torch==2.11.0 --index-url https://download.pytorch.org/whl/cpu
python -c "import transformers, safetensors" 2>/dev/null || pip install -q transformers==5.27.1 safetensors
pip install -q sentencepiece protobuf "$src/gguf-py"
if [ -n "$base" ]; then args=(--base "$base"); else args=(--base-model-id Qwen/Qwen3-4B); fi
python "$src/convert_lora_to_gguf.py" "${args[@]}" --outtype f16 --outfile "$out" "$adapter"
ls -l "$out"
