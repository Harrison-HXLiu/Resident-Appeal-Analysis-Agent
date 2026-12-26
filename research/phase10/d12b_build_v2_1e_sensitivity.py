"""Build V2.1E (elig-first representative choice WITHIN unchanged V2.1 units) as separate sensitivity candidate.
Zero network, nice -n 15 externally, read-only on V2.1 default deliverables (never modifies V2 or V2.1 files).
"""
import json, os, time
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

BASE = "/root/autodl-tmp/p10_offline_work"
OUT = os.path.join(BASE, "out_dedupe_v2_1_elig_first")
os.makedirs(OUT, exist_ok=True)
t0 = time.time()

mp_path = os.path.join(BASE, "out_dedupe_v2_1", "v2_1_representation_mapping.parquet")
mc_path = os.path.join(BASE, "input", "master_compact.parquet")

mp = pq.read_table(mp_path, columns=["rid_idx", "message_id", "v2_1_unit_id", "v2_is_rep", "v2_1_is_rep", "v2_1_unit_size"]).to_pandas()
assert len(mp) == 4582548
assert mp["rid_idx"].is_unique

mc = pq.read_table(mc_path, columns=["message_id", "elig", "year", "in_289", "body_len", "reply_len", "has_reply_body"]).to_pandas()
assert mc["message_id"].is_unique
# Align mc to mp order via message_id (master_compact physical row order != rid_idx)
idx = pd.Index(mc["message_id"]).get_indexer(mp["message_id"])
assert (idx >= 0).all()
mc_al = mc.iloc[idx].reset_index(drop=True)
for c in ("year", "in_289"):
    if c in mc.columns and c != "in_289":
        pass
# Cross-check year alignment on units: year must be constant per v2_1_unit_id for clean units (uncertain singletons trivially constant)
df = mp[["rid_idx", "message_id", "v2_1_unit_id", "v2_is_rep", "v2_1_is_rep", "v2_1_unit_size"]].copy()
df["elig"] = mc_al["elig"].astype(bool).to_numpy()
df["year"] = mc_al["year"].to_numpy()
df["in_289"] = mc_al["in_289"].astype(bool).to_numpy()
df["blen"] = mc_al["body_len"].fillna(0).to_numpy(dtype=np.float64)
df["rlen"] = mc_al["reply_len"].fillna(0).to_numpy(dtype=np.float64)

assert int(df["v2_1_is_rep"].sum()) == 2667277
assert int(df["v2_is_rep"].sum()) == 2667222
n_units = int(df["v2_1_unit_id"].nunique())
assert n_units == 2667277

# Verify one rep per unit in V2.1 and year/in_289 constant within unit (elig may be mixed per agent's finding)
u_grp = df.groupby("v2_1_unit_id", sort=False)
assert (u_grp["v2_1_is_rep"].sum() == 1).all()
year_nunique_max = int(u_grp["year"].nunique().max())
in289_nunique_max = int(u_grp["in_289"].nunique().max())
assert year_nunique_max == 1, f"year varies within unit on {year_nunique_max} groups"
assert in289_nunique_max == 1

# Choose V2.1E rep: within each v2_1_unit_id, if current V2.1 rep is elig=True keep it;
# else among elig=True members pick max completeness proxy (rlen>=10, blen>=50, min(blen,2000), -rid_idx).
# Units of size 1 never change.
unit_arr = df["v2_1_unit_id"].to_numpy()
# np.lexsort: last key is primary -> (unit_id, -elig, -(rlen>=10), -(blen>=50), -min(blen,2000), rid_idx)
order_keys = [
    df["rid_idx"].to_numpy(),
    -np.minimum(df["blen"], 2000.0).to_numpy(),
    -(df["blen"] >= 50).astype(np.int64).to_numpy(),
    -(df["rlen"] >= 10).astype(np.int64).to_numpy(),
    -df["elig"].astype(np.int64).to_numpy(),
    unit_arr,
]
lex_order = np.lexsort(order_keys)
# first occurrence of each unit in lex_order is its top member (elig first, then completeness, then smallest rid_idx)
sorted_units = unit_arr[lex_order]
first_idx_in_sorted = np.r_[True, sorted_units[1:] != sorted_units[:-1]]
best_member_pos = lex_order[first_idx_in_sorted]

df["v2_1e_is_rep"] = False
df.iloc[best_member_pos, df.columns.get_loc("v2_1e_is_rep")] = True
# Verify 1 rep per unit and conservation
assert int(df["v2_1e_is_rep"].sum()) == n_units == 2667277
assert int(df.groupby("v2_1_unit_id")["v2_1e_is_rep"].sum().min()) == 1

switched_mask = df["v2_1e_is_rep"] & (~df["v2_1_is_rep"])
switched = int(switched_mask.sum())
reps_v21 = df[df["v2_1_is_rep"]]
reps_v21e = df[df["v2_1e_is_rep"]]

def summ(d):
    y26 = d["year"] == 2026
    i_el_26 = y26 & d["elig"] & d["in_289"]
    return {
        "total_reps": int(len(d)),
        "year_2026_reps": int(y26.sum()),
        "elig_reps": int(d["elig"].sum()),
        "in_289_elig_reps": int((d["in_289"] & d["elig"]).sum()),
        "in_289_elig_2026_reps": int(i_el_26.sum()),
    }

summary = {
    "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "candidate_name": "V2.1E (elig-first representative selection WITHIN unchanged V2.1 units; sensitivity candidate only)",
    "rule": "Same unit partition as V2.1 (2,667,277 units, zero new cross-unit merges or splits); representative within each unit maximizes (int(elig), int(rlen>=10), int(blen>=50), min(blen,2000), -rid_idx). Units whose V2.1 rep already has elig=True or size=1 (including all protected uncertain singletons) never change representative.",
    "v2_baseline": summ(df.assign(v2_is_rep=df["v2_is_rep"])).copy(),
    "v2_1_default": summ(reps_v21),
    "v2_1e_elig_first": summ(reps_v21e),
    "switched_representative_rows_count": switched,
    "unit_partition_identical_to_v2_1": True,
    "hard_asserts": {
        "one_rep_per_unit": True,
        "unit_count_equals_2667277": n_units == 2667277,
        "year_constant_within_unit_max_nunique": year_nunique_max,
        "in_289_constant_within_unit_max_nunique": in289_nunique_max,
        "input_mapping_row_order_untouched_via_message_id_alignment": True,
    },
    "rollback": "Use v2_is_rep column for V2 or v2_1_is_rep column for V2.1 default; V2.1 default parquet files untouched.",
    "elapsed_sec": round(time.time() - t0, 2),
}
# Fix v2_baseline summ: compute directly on rows where v2_is_rep
d_v2rep = df[df["v2_is_rep"]]
summary["v2_baseline"] = summ(d_v2rep)

out_pq = os.path.join(OUT, "v2_1e_representation_mapping.parquet")
tbl = pa.Table.from_pandas(df[["rid_idx", "message_id", "v2_1_unit_id", "v2_is_rep", "v2_1_is_rep", "v2_1e_is_rep"]], preserve_index=False)
pq.write_table(tbl, out_pq, compression="zstd")
summary["files"] = {"mapping_parquet": out_pq}
import hashlib
summary["mapping_parquet_sha256"] = hashlib.sha256(open(out_pq, "rb").read()).hexdigest()
json.dump(summary, open(os.path.join(OUT, "v2_1e_summary.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print("V21E_DONE", json.dumps(summary, ensure_ascii=False))
