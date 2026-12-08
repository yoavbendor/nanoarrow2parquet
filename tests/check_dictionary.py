#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Verify the dictionary-column file written by test_dictionary.cpp: read it back with pyarrow, assert
# every value row by row across the three row groups (one per batch), assert the dictionary-encoded
# columns use RLE_DICTIONARY in every row group, and assert the statistics of `cat` in row group 0.
import sys
import pyarrow.parquet as pq

path = sys.argv[1] if len(sys.argv) > 1 else "n2p_dictionary.parquet"
pf = pq.ParquetFile(path)
d = pf.read().to_pydict()

BATCH_ROWS = [8, 6, 6]
OFFSETS = [0, 8, 14]
CAT_B0 = ["Sync", "Follow_Up", "Pdelay_Req"]
CAT_B1 = ["a", "b"]
KEY = ["x", "yy", "zzz"]
BIN = [b"\x00\x01", b"hello", "wörld".encode("utf-8")]

exp_cat, exp_k, exp_n, exp_s, exp_b = [], [], [], [], []
for b, rows in enumerate(BATCH_ROWS):
    for i in range(rows):
        if b == 0:
            cat = None if i % 4 == 3 else CAT_B0[i % 3]
        else:
            cat = None if i % 3 == 2 else CAT_B1[i % 2]
        exp_cat.append(cat)
        exp_k.append(KEY[(i + b) % 3])
        exp_n.append((OFFSETS[b] + i) * 10)
        if i % 5 == 4:  # the whole struct is null
            exp_s.append(None)
            exp_b.append(None)
        else:
            value_b = None if i % 3 == 0 else BIN[(i + b) % 3]
            exp_s.append({"b": value_b})
            exp_b.append(value_b)
total = len(exp_cat)

problems = []


def check_column(name, expected):
    got = d.get(name)
    if got is None:
        problems.append(f"column {name} missing")
        return
    for r, (g, e) in enumerate(zip(got, expected)):
        if g != e:
            problems.append(f"{name}[{r}] = {g!r}, expected {e!r}")
            break
    if len(got) != len(expected):
        problems.append(f"{name} has {len(got)} rows, expected {len(expected)}")


check_column("cat", exp_cat)
check_column("k", exp_k)
check_column("n", exp_n)
if d.get("s") is None:
    problems.append("column s missing")
else:
    for r, (g, e) in enumerate(zip(d["s"], exp_s)):
        if (g is None) != (e is None):
            problems.append(f"s[{r}] null mismatch: {g!r}, expected {e!r}")
            break
        if g is not None and g.get("b") != e["b"]:
            problems.append(f"s[{r}].b = {g.get('b')!r}, expected {e['b']!r}")
            break
if len(d.get("cat", [])) != total:
    problems.append(f"row count {len(d.get('cat', []))}, expected {total}")

# Row groups: one per batch.
md = pf.metadata
if md.num_row_groups != len(BATCH_ROWS):
    problems.append(f"{md.num_row_groups} row groups, expected {len(BATCH_ROWS)}")
DICT_MARKERS = {"RLE_DICTIONARY", "PLAIN_DICTIONARY"}
for g in range(md.num_row_groups):
    rg = md.row_group(g)
    for j in range(rg.num_columns):
        col = rg.column(j)
        path_name = col.path_in_schema
        if path_name in ("cat", "k", "s.b") and not (set(col.encodings) & DICT_MARKERS):
            problems.append(f"row group {g} column {path_name} is not dictionary-encoded: {sorted(col.encodings)}")

# Statistics of cat in row group 0: min / max of the values the batch's present rows use.
rg0 = md.row_group(0)
cat_idx = next(j for j in range(rg0.num_columns) if rg0.column(j).path_in_schema == "cat")
st = rg0.column(cat_idx).statistics
used0 = [v for v in exp_cat[:BATCH_ROWS[0]] if v is not None]
if st is None or not st.has_min_max:
    problems.append("cat row group 0 has no statistics")
else:
    if st.min != min(used0) or st.max != max(used0):
        problems.append(f"cat row group 0 stats min/max = {st.min!r}/{st.max!r}, expected {min(used0)!r}/{max(used0)!r}")

if problems:
    print("DICTIONARY CHECK FAILED:")
    for p in problems:
        print("  -", p)
    sys.exit(1)
print(f"dictionary check OK: {total} rows in {md.num_row_groups} row groups; cat/k/s.b dictionary-encoded")
