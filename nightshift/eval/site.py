"""Incident Theater: a static site built from stored runs and graded results (GitHub Pages).

index.html has the results table and every incident; one page per run replays it: the alert, what the agent
concluded and why, every citation (checked), every tool and model call, and a timeline of its spans.
"""

from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any

from .grade import SPLIT_ORDER, same_incidents

CSS = """
:root{--surface-1:#fff;--surface-2:#f6f6f6;--text-primary:#191919;--text-secondary:#666;--rule:#e2e2e2;
--series-1:#257de0;--series-2:#f47230;--series-3:#00b894;--good:#006c10;--critical:#c32b2c}
@media (prefers-color-scheme:dark){:root{--surface-1:#191919;--surface-2:#222;--text-primary:#efefef;
--text-secondary:#9c9c9c;--rule:#333;--series-1:#338ced;--series-2:#e76624;--series-3:#00a888;--good:#3cc954;
--critical:#eb6263}}
*{box-sizing:border-box}body{margin:0;background:var(--surface-1);color:var(--text-primary);
font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1100px;margin:0 auto;padding:32px 20px 64px}h1{font-size:28px;margin:0 0 4px}
h2{font-size:19px;margin:36px 0 10px}p.lede{color:var(--text-secondary);margin:0 0 20px;max-width:760px}
.tw{overflow-x:auto;margin:0 0 8px}td.num,th{white-space:nowrap}
a{color:var(--series-1)}table{border-collapse:collapse;width:100%;font-size:14px}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--rule);vertical-align:top}
th{color:var(--text-secondary);font-weight:600}td.num{text-align:right;font-variant-numeric:tabular-nums}
.ok{color:var(--good);font-weight:600}.bad{color:var(--critical);font-weight:600}.muted{color:var(--text-secondary)}
code{font-size:13px;background:var(--surface-2);padding:1px 4px;border-radius:4px}
.card{background:var(--surface-2);border-radius:8px;padding:14px 16px;margin:10px 0}
details{margin:8px 0}summary{cursor:pointer}pre{white-space:pre-wrap;font-size:12.5px;background:var(--surface-2);
padding:10px;border-radius:6px;max-height:420px;overflow:auto}
.legend{display:flex;gap:18px;font-size:13px;color:var(--text-secondary);margin:6px 0 10px}
.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px;vertical-align:-1px}
.tl{position:relative}.tl .row{display:grid;grid-template-columns:230px 1fr;align-items:center;height:22px}
.tl .name{font-size:12.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;padding-right:8px}
.tl .lane{position:relative;height:22px}.tl .bar{position:absolute;top:6px;height:10px;border-radius:4px;
min-width:3px}.tl .bar:hover{outline:2px solid var(--text-primary)}
.k-agent{background:var(--series-1)}.k-tool{background:var(--series-2)}.k-chat{background:var(--series-3)}
.tip{position:fixed;pointer-events:none;background:var(--text-primary);color:var(--surface-1);font-size:12px;
padding:6px 8px;border-radius:6px;display:none;max-width:420px;z-index:9}
"""

TIP_JS = """<script>
const tip=document.querySelector('.tip');
document.querySelectorAll('[data-tip]').forEach(el=>{
 el.addEventListener('mousemove',e=>{tip.textContent=el.dataset.tip;tip.style.display='block';
  tip.style.left=Math.min(e.clientX+12,innerWidth-440)+'px';tip.style.top=(e.clientY+14)+'px'});
 el.addEventListener('mouseleave',()=>tip.style.display='none')});
</script>"""


def esc(x: Any) -> str:
    return html.escape("" if x is None else str(x))


def page(title: str, body: str) -> str:
    body = body.replace("<table", "<div class=tw><table").replace("</table>", "</table></div>")
    return (f"<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'><meta name='viewport' "
            f"content='width=device-width,initial-scale=1'><title>{esc(title)}</title><style>{CSS}</style></head>"
            f"<body><main>{body}</main><div class='tip'></div>{TIP_JS}</body></html>")


def pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x:.0%}"


def mark(ok: bool) -> str:
    return "<span class='ok'>✓ right</span>" if ok else "<span class='bad'>✗ wrong</span>"


def run_file(system: str, episode: str) -> str:
    return f"runs/{system}-{episode}.html"


def index(results: dict[str, Any], meta: dict[str, Any]) -> str:
    rows = []
    for name, s in results["systems"].items():
        lo, hi = s["service_ci"]
        tokens = "0" if not s["llm_calls"] else f"{s['input_tokens'] + s['output_tokens']:,}"
        rows.append(f"<tr><td><b>{esc(name)}</b> {esc(s['description'])}"
                    f"{'<br><span class=muted>' + esc(s['model']) + '</span>' if s['model'] else ''}</td>"
                    f"<td class=num>{pct(s['service_acc'])} <span class=muted>({pct(lo)}–{pct(hi)})</span></td>"
                    f"<td class=num>{pct(s['service_mechanism_acc'])}</td><td class=num>{pct(s['top3_acc'])}</td>"
                    f"<td class=num>{pct(s['evidence_precision'])}</td><td class=num>{tokens}</td>"
                    f"<td class=num>{s['wall_p50_s']} s</td><td class=num>{s['fallbacks']}</td></tr>")
    names = list(results["systems"])
    ep_rows = []
    for e in results["episodes"]:
        cells = []
        for n in names:
            r = e["systems"].get(n)
            if r is None:
                cells.append("<td class=muted>–</td>")
                continue
            ans = "escalated" if r["escalate"] or not r["service"] else r["service"]
            mech = f"<br><span class=muted>{esc(r['mechanism'])}</span>" if r["mechanism"] else ""
            cells.append(f"<td><a href='{run_file(n, e['episode'])}'>{esc(ans)}</a>{mech}<br>{mark(r['ok'])}</td>")
        split = f"<br><span class=muted>{esc(e['split'])}</span>" if e.get("split") else ""
        ep_rows.append(f"<tr><td><code>{esc(e['episode'])}</code>{split}</td><td><b>{esc(e['truth']['service'])}</b><br>"
                       f"<span class=muted>{esc(e['truth']['mechanism'])}</span></td>{''.join(cells)}</tr>")
    comps = "".join(f"<tr><td>{esc(c['a'])} vs {esc(c['b'])}</td><td class=num>{c['incidents']}</td>"
                    f"<td class=num>{c['only_a']}</td><td class=num>{c['only_b']}</td>"
                    f"<td class=num>{c['mcnemar_p']}</td></tr>" for c in results["comparisons"])
    n = max((s["episodes"] for s in results["systems"].values()), default=0)
    groups = [g for g in SPLIT_ORDER if any(g in s.get("by_split", {}) for s in results["systems"].values())]
    split_html = ""
    if groups:
        head = "".join(f"<th>{esc(g)}</th>" for g in groups)
        srows = []
        for name, s in results["systems"].items():
            cells = []
            for g in groups:
                x = s.get("by_split", {}).get(g)
                cells.append("<td class=muted>–</td>" if x is None else
                             f"<td class=num>{pct(x['service_acc'])} <span class=muted>({x['incidents']})</span></td>")
            srows.append(f"<tr><td><b>{esc(name)}</b></td>{''.join(cells)}</tr>")
        split_html = (f"<h2>By split</h2><table><tr><th>System</th>{head}</tr>{''.join(srows)}</table>"
                      "<p class=muted>Root-cause service accuracy, incidents in brackets. The test split holds out "
                      "whole failure families (unseen_family) and, in the largest families, whole faults "
                      "(unseen_fault).</p>")
    same_html = ""
    if same := same_incidents(results):
        srows = "".join(f"<tr><td><b>{esc(name)}</b></td><td class=num>{pct(r['service'])}</td>"
                        f"<td class=num>{pct(r['both'])}</td></tr>" for name, r in same["systems"].items())
        same_html = (f"<h2>Same {same['incidents']} incidents for every system</h2>"
                     "<p class=muted>A trained model is scored only on incidents it never trained on, so its row "
                     "above covers fewer of them. This table "
                     "compares like with like.</p><table><tr><th>System</th><th>Root-cause service</th>"
                     f"<th>Service + mechanism</th></tr>{srows}</table>")
    body = f"""
<h1>NightShift · Incident Theater</h1>
<p class=lede>An on-call agent investigating real incidents recorded from the OpenTelemetry demo. Each incident was
caused on purpose on a throwaway cluster, recorded, and replayed through obs-mcp at the moment its alert fired. Every
system below used the same tools; the answers were graded against sealed labels the systems never saw.</p>
<p class=muted>{n} incidents from {esc(meta.get('dataset', 'NightShift-Bench'))}. Built {esc(meta.get('built_at', ''))}
{('from commit <code>' + esc(meta['commit'][:7]) + '</code>') if meta.get('commit') else ''}.</p>
<h2>Results</h2>
<table><tr><th>System</th><th>Root-cause service (95% CI)</th><th>Service + mechanism</th><th>Top 3</th>
<th>Evidence precision</th><th>Tokens / incident</th><th>Wall p50</th><th>Fallbacks</th></tr>{''.join(rows)}</table>
<p class=muted>Accuracy is over all runs; its 95% interval counts incidents, since trials of one incident are
not independent. Evidence precision: the share of cited evidence ids that this run was served and whose signature
verifies. Fallbacks: runs where the model was unavailable and the PageRank answer was used instead.</p>
{same_html}
{split_html}
<h2>Paired comparisons</h2>
<p class=muted>Paired by incident: an incident counts as solved when most of a system's trials named the right
service.</p>
<table><tr><th>Pair</th><th>Incidents</th><th>Only first right</th><th>Only second right</th><th>Exact McNemar p</th>
</tr>
{comps}</table>
<h2>Every incident</h2>
<table><tr><th>Incident</th><th>True cause</th>{''.join(f'<th>{esc(x)}</th>' for x in names)}</tr>{''.join(ep_rows)}
</table>"""
    return page("NightShift · Incident Theater", body)


def timeline(spans: list[dict[str, Any]]) -> str:
    if not spans:
        return "<p class=muted>No spans recorded.</p>"
    t0 = min(s["start_ns"] for s in spans)
    t1 = max(s["end_ns"] for s in spans)
    total = max(t1 - t0, 1)
    rows = []
    for s in spans:
        a = s["attributes"]
        op = a.get("gen_ai.operation.name", "")
        kind = {"execute_tool": "tool", "chat": "chat"}.get(op, "agent")
        left = (s["start_ns"] - t0) / total * 100
        width = max((s["end_ns"] - s["start_ns"]) / total * 100, 0.3)
        extra = ""
        if kind == "chat":
            extra = f", {a.get('gen_ai.usage.input_tokens', 0)} in / {a.get('gen_ai.usage.output_tokens', 0)} out"
        tip = f"{s['name']}: {s['duration_ms']} ms{extra}"
        indent = 0 if s["parent_id"] is None else (12 if kind == "agent" else 24)
        rows.append(f"<div class=row><div class=name style='padding-left:{indent}px'>{esc(s['name'])}</div>"
                    f"<div class=lane><div class='bar k-{kind}' style='left:{left:.2f}%;width:{width:.2f}%' "
                    f"data-tip='{esc(tip)}'></div></div></div>")
    legend = ("<div class=legend><span><i class=k-agent></i>agent step</span><span><i class=k-tool></i>tool call "
              "(obs-mcp)</span><span><i class=k-chat></i>model call</span>"
              f"<span>total {total / 1e6:,.0f} ms</span></div>")
    return legend + "<div class=tl>" + "".join(rows) + "</div>"


def run_page(run: dict[str, Any], truth: dict[str, Any] | None) -> str:
    v = run["verdict"]
    answer = "escalated to a human" if v["escalate"] or not v["service"] else v["service"]
    ok = truth is not None and not v["escalate"] and v["service"] == truth["service"]
    good, bad = "<span class=ok>verified</span>", "<span class=bad>not verified</span>"
    cites = "".join(f"<tr><td><code>{esc(c['id'])}</code></td><td>{esc(c['claim'])}</td>"
                    f"<td>{good if c['verified'] else bad}</td></tr>" for c in run["citations"])
    cites = cites or "<tr><td colspan=3 class=muted>none</td></tr>"
    tools = "".join(f"<tr><td class=num>{c['n']}</td><td><code>{esc(c['tool'])}</code></td>"
                    f"<td><code>{esc(json.dumps(c['args'], sort_keys=True))}</code></td>"
                    f"<td class=num>{c.get('ms')}</td>"
                    f"<td class=num>{len(c.get('evidence', []))}</td><td>{'' if c.get('ok') else esc(c.get('error'))}"
                    f"</td></tr>" for c in run["tool_calls"])
    cands = run.get("candidates") or []
    cand = ""
    if cands:
        cols = ["service", "z", "no_anomalous_callee", "error_origin_share", "slowdown_x", "new_log_templates",
                "k8s_events", "pagerank"]
        cand = ("<h2>Candidates scored by the tools</h2><table><tr>" + "".join(f"<th>{c}</th>" for c in cols)
                + "</tr>" + "".join("<tr>" + "".join(f"<td>{esc(r[c])}</td>" for c in cols) + "</tr>"
                                    for r in cands) + "</table>")
    llm = "".join(f"<details><summary>{esc(c['step'])}: {c['input_tokens']} tokens in, {c['output_tokens']} out, "
                  f"{c['latency_s']} s</summary><pre>{esc(c['prompt'])}</pre><pre>{esc(c['output'])}</pre></details>"
                  for c in run.get("llm_calls", []))
    truth_html = (f"True cause: <b>{esc(truth['service'])}</b> ({esc(truth['mechanism'])}). {mark(ok)}"
                  if truth else "")
    note = ""
    if run.get("fallback"):
        note = f"<p class=bad>Degraded: the model was unavailable; this is the {esc(run['fallback'])} answer.</p>"
    body = f"""<p><a href='../index.html'>← all incidents</a></p>
<h1>{esc(run['episode'])} · {esc(run['system'])}</h1><p class=lede>{esc(run['description'])}
{('· ' + esc(run['model'])) if run.get('model') else ''}</p>
<div class=card><b>Verdict:</b> {esc(answer)}{(' / ' + esc(v['mechanism'])) if v['mechanism'] else ''},
confidence {v['confidence']:.0%}. {truth_html}<br><span class=muted>{esc(v['rationale'])}</span></div>{note}
<h2>Citations</h2><table><tr><th>Evidence id</th><th>Claim</th><th>Check</th></tr>{cites}</table>
{cand}
<h2>Timeline</h2>{timeline(run.get('spans', []))}
<h2>Tool calls</h2><table><tr><th>#</th><th>Tool</th><th>Arguments</th><th>ms</th><th>Evidence</th><th>Error</th>
</tr>{tools}</table>
{('<h2>Model calls</h2>' + llm) if llm else ''}
<p class=muted>{run['usage']['tool_calls']} tool calls, {run['usage']['llm_calls']} model calls,
{run['wall_s']} s wall time.{' Resumed from a checkpoint.' if run.get('resumed') else ''}
{('Errors: ' + esc('; '.join(run['errors']))) if run.get('errors') else ''}</p>"""
    return page(f"{run['episode']} · {run['system']}", body)


def build_site(results: dict[str, Any], runs: list[dict[str, Any]], out: Path, meta: dict[str, Any]) -> int:
    (out / "runs").mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text(index(results, meta), encoding="utf-8")
    truths = {e["episode"]: e["truth"] for e in results["episodes"]}
    n = 0
    for r in runs:
        if r["trial"] != 1:
            continue
        (out / run_file(r["system"], r["episode"])).write_text(run_page(r, truths.get(r["episode"])),
                                                              encoding="utf-8")
        n += 1
    (out / "results.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
    (out / ".nojekyll").write_text("")
    return n
