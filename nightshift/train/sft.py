"""Fine-tune the student on accepted teacher answers: QLoRA on a GPU, plain LoRA on a CPU for the smoke test.

Run as a module so it can be started once per GPU:
    accelerate launch --multi_gpu --num_processes 2 -m nightshift.train.sft --data data --out adapter

Prompts are rendered with the model's own chat template and thinking off, the way llama.cpp renders them when the
agent runs. The loss covers only the answer. The T4 has no bfloat16, so half precision there is fp16.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

MODEL, REVISION = "Qwen/Qwen3-4B", "1cfa9a7208912126459214e8b04321603b3df60c"
TARGETS = ["q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj"]


def render(tokenizer: Any, row: dict[str, Any]) -> dict[str, str]:
    prompt = tokenizer.apply_chat_template(row["messages"], tokenize=False, add_generation_prompt=True,
                                           enable_thinking=False)
    return {"prompt": prompt, "completion": row["completion"] + "<|im_end|>"}


def load(path: Path, tokenizer: Any) -> Any:
    from datasets import Dataset
    rows = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x]
    return Dataset.from_list([render(tokenizer, r) for r in rows]) if rows else None


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="nightshift.train.sft", description=__doc__.splitlines()[0])
    p.add_argument("--data", required=True, help="folder with train.jsonl and validation.jsonl")
    p.add_argument("--out", required=True)
    p.add_argument("--model", default=MODEL)
    p.add_argument("--revision", default=REVISION)
    p.add_argument("--epochs", type=float, default=2)
    p.add_argument("--max-steps", type=int, default=-1,
                   help="a short trial: no checkpoints, validate before and after")
    p.add_argument("--rank", type=int, default=16)
    p.add_argument("--lr", type=float, default=1e-4)
    p.add_argument("--accumulate", type=int, default=4)
    p.add_argument("--max-length", type=int, default=4096)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args(argv)

    import torch
    from peft import LoraConfig
    from transformers import AutoTokenizer, BitsAndBytesConfig
    from trl import SFTConfig, SFTTrainer

    gpu = torch.cuda.is_available()
    bf16 = gpu and torch.cuda.is_bf16_supported(including_emulation=False)
    half = torch.bfloat16 if bf16 else torch.float16
    tokenizer = AutoTokenizer.from_pretrained(a.model, revision=a.revision)
    data = Path(a.data)
    train, held = load(data / "train.jsonl", tokenizer), load(data / "validation.jsonl", tokenizer)
    if train is None:
        raise SystemExit("no training examples")
    longest = max(len(tokenizer(r["prompt"] + r["completion"])["input_ids"]) for r in train)
    if longest > a.max_length:                       # truncation would cut the answer off
        raise SystemExit(f"longest example has {longest} tokens, more than --max-length {a.max_length}")
    when = {"eval_strategy": "epoch", "load_best_model_at_end": True, "metric_for_best_model": "eval_loss",
            "greater_is_better": False} if held is not None and a.max_steps < 0 else {}
    args = SFTConfig(
        output_dir=str(Path(a.out) / "checkpoints"), num_train_epochs=a.epochs, max_steps=a.max_steps,
        per_device_train_batch_size=1, per_device_eval_batch_size=1, gradient_accumulation_steps=a.accumulate,
        learning_rate=a.lr, lr_scheduler_type="cosine", warmup_steps=10 if a.max_steps < 0 else 0,
        max_grad_norm=1.0, max_length=a.max_length, completion_only_loss=True, packing=False,
        fp16=gpu and not bf16, bf16=bf16, use_cpu=not gpu, gradient_checkpointing=gpu,
        gradient_checkpointing_kwargs={"use_reentrant": False} if gpu else None,
        logging_steps=5, save_strategy="epoch" if a.max_steps < 0 else "no",
        save_total_limit=2, report_to="none", seed=a.seed,
        model_init_kwargs={"revision": a.revision, "dtype": half if gpu else torch.float32}, **when)
    quant = BitsAndBytesConfig(load_in_4bit=True, bnb_4bit_quant_type="nf4", bnb_4bit_use_double_quant=True,
                               bnb_4bit_compute_dtype=half) if gpu else None
    trainer = SFTTrainer(
        model=a.model, args=args, train_dataset=train, eval_dataset=held, processing_class=tokenizer,
        quantization_config=quant, peft_config=LoraConfig(r=a.rank, lora_alpha=2 * a.rank, lora_dropout=0.05,
                                                          target_modules=TARGETS, task_type="CAUSAL_LM"))
    t0 = time.time()
    before = trainer.evaluate()["eval_loss"] if held is not None else None
    trainer.train()
    after = trainer.evaluate()["eval_loss"] if held is not None else None
    trainer.save_model(a.out)
    if trainer.is_world_process_zero():
        peak = round(torch.cuda.max_memory_allocated() / 2**30, 2) if gpu else None
        report = {"model": a.model, "revision": a.revision, "examples": len(train), "longest_tokens": longest,
                  "validation_examples": len(held) if held is not None else 0, "args": vars(a),
                  "eval_loss_before": before, "eval_loss_after": after, "minutes": round((time.time() - t0) / 60, 1),
                  "gpus": trainer.args.world_size if gpu else 0, "peak_gib_per_gpu": peak,
                  "precision": "bf16" if bf16 else "fp16" if gpu else "fp32", "log": trainer.state.log_history}
        (Path(a.out) / "training.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
        print(f"trained on {len(train)} examples; validation loss {before} -> {after}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
