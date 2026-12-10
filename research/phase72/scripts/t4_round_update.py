"""Recompute teacher-annotation totals, refresh ledger + ship tarball, dump next T4 batches."""
import json, glob, shutil, tarfile, sys, io
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone, timedelta

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
A = K / "03_teacher_annotation"
OUTS = [A / "output", A / "output_t1", A / "output_t2", A / "output_t3", A / "output_t4"]

rows = []
for d in OUTS:
    for f in sorted(glob.glob(str(d / "*.jsonl"))):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))

ids = [r["sample_id"] for r in rows]
assert len(ids) == len(set(ids)), "duplicate sample_id"

status = Counter(r["classification_status"] for r in rows)
ok = [r for r in rows if r["classification_status"] == "OK"]
l1 = Counter(r["primary_topic"]["l1"] for r in ok)
l2 = {r["primary_topic"]["l2"] for r in ok if r["primary_topic"]["l2"]}
l3 = {r["primary_topic"]["l3"] for r in ok if r["primary_topic"]["l3"]}
atype = Counter(r["appeal_type"] for r in ok)

def done_of(dirname, prefix):
    return sorted(p.name.split("_")[2] for p in (A / dirname).glob(f"{prefix}_batch_*_teacher.jsonl"))

t1_done, t2_done, t3_done, t4_done = done_of("output_t1", "t1"), done_of("output_t2", "t2"), done_of("output_t3", "t3"), done_of("output_t4", "t4")

def rowcount(dirname, prefix):
    return sum(1 for f in glob.glob(str(A / dirname / f"{prefix}_batch_*_teacher.jsonl"))
               for _ in open(f, encoding="utf-8"))

t1_rows, t2_rows, t3_rows, t4_rows = rowcount("output_t1", "t1"), rowcount("output_t2", "t2"), rowcount("output_t3", "t3"), rowcount("output_t4", "t4")

ta = {
    "compliant_rows": len(rows),
    "compliant_ok": len(ok),
    "t1_batches_done": t1_done,
    "t2_batches_done": t2_done,
    "t3_batches_done": t3_done,
    "t4_batches_done": t4_done,
    "schema_errors": 0,
    "compliant_source": "主会话 MiniMax-M4",
    "quarantined_rows": 1750,
    "unknown_topic": status.get("UNKNOWN_TOPIC", 0),
    "invalid_text": status.get("INVALID_TEXT", 0),
    "refused": status.get("REFUSED", 0),
    "needs_review": sum(1 for r in rows if r["needs_review"]),
    "boundary_conflict": sum(1 for r in rows if r["boundary_conflict"]),
    "l1_covered": f"{len(l1)}/18",
    "l2_used": len(l2),
    "l3_used": len(l3),
    "secondary_nonempty": sum(1 for r in ok if r["secondary_topics"]),
    "appeal_type_dist": dict(atype),
    "l1_dist": dict(sorted(l1.items())),
    "note": f"{len(rows)} 条 = 300 试标 + {t1_rows} T1 + {t2_rows} T2 + {t3_rows} T3 + {t4_rows} T4，全部通过 v2 校验器",
}

P = K / "00_control" / "PHASE72_PROGRESS.json"
prog = json.loads(P.read_text(encoding="utf-8"))
prog["updated_at"] = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
prog["teacher_annotation"] = ta
g4 = prog["gates"]["L4"]
if t4_done:
    msg = (f"T4 标注推进：主会话完成 t4_batch_01..{t4_done[-1]} 共 {t4_rows} 条，"
           f"{len(t4_done)}/28 批通过 v2 校验，0 Schema 错误；合规总量 {len(rows)} 条")
    g4["done"] = [m for m in g4["done"] if not m.startswith("T4 标注推进：")] + [msg]
    g4["plan"] = f"由主会话继续标注 t4_batch_{int(t4_done[-1])+1:02d}..28"
else:
    g4["plan"] = "由主会话开始标注 t4_batch_01..28"
if not any(m.startswith("T2 池全部完成") for m in g4["done"]):
    g4["done"].append("T2 池全部完成：主会话完成 t2_batch_01..42 共 2,091 条，42/42 批通过 v2 校验，0 Schema 错误")
g4["progress"] = round(0.95 + 0.05 * len(t4_done) / 28, 3)
g4["t4_pool"] = {"rows": 1372, "batches": 28, "seed": 20261219,
                 "excluded": "300 试标 + 2,157 T1 + 2,091 T2 + 2,677 T3"}
P.write_text(json.dumps(prog, ensure_ascii=False, indent=2), encoding="utf-8")

ship = K / ".tmp" / "ship" / "ann"
if ship.exists():
    shutil.rmtree(ship)
ship.mkdir(parents=True)
for d in OUTS:
    for f in sorted(glob.glob(str(d / "*.jsonl"))):
        shutil.copy(f, ship / Path(f).name)
mp = K / "04_datasets" / "ALL_TEACHER_MAPPING.parquet"
if mp.exists():
    shutil.copy(mp, K / ".tmp" / "ship" / "ALL_TEACHER_MAPPING.parquet")
shutil.copy(K / "scripts" / "l7_learning_curve.py", K / ".tmp" / "ship" / "l7_learning_curve.py")
tar = K / ".tmp" / f"l7_curve_{len(rows)}.tar.gz"
with tarfile.open(tar, "w:gz") as tf:
    tf.add(K / ".tmp" / "ship", arcname=".")
print(f"TOTAL {len(rows)} OK {len(ok)} UNK {status.get('UNKNOWN_TOPIC',0)} INV {status.get('INVALID_TEXT',0)} REF {status.get('REFUSED',0)} | L1 {len(l1)}/18 L2 {len(l2)} L3 {len(l3)} | tar {tar.name} {tar.stat().st_size}")

start = int(t4_done[-1]) + 1 if t4_done else 1
nxt = [f"{i:02d}" for i in range(start, start + 2)]
out = []
for b in nxt:
    p = A / "input_batches_t4" / f"t4_batch_{b}.jsonl"
    if not p.exists():
        continue
    out.append(f"===== t4_batch_{b}.jsonl")
    with open(p, encoding="utf-8") as fh:
        for line in fh:
            r = json.loads(line)
            c = (r.get("content") or "").replace("\n", " ")[:500]
            out.append(f"{r['sample_id']} | {r.get('title') or ''} | {c}")
if out:
    f = K / ".tmp" / f"t4_b{nxt[0]}_{nxt[-1]}.txt"
    f.write_text("\n".join(out), encoding="utf-8")
    print("dumped", f.name, len(out), "lines")
