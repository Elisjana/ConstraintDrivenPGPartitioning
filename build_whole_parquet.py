#!/usr/bin/env python3
# Rebuilds output/neo4jExport/nodes_whole.parquet and relations_whole.parquet
# from nodes_annotated.parquet / relations_annotated.parquet, mirroring the
# exact column transform pgpartitioner's KaHIP/Main.scala (lines 515-557)
# applies for nodes_final_k*/relations_final_k* -- just without partitioning.
import glob
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/output/neo4jExport"

nodes_files = glob.glob(f"{ROOT}/nodes_annotated.parquet/*.parquet")
rels_files  = glob.glob(f"{ROOT}/relations_annotated.parquet/*.parquet")

nodes = pd.concat([pd.read_parquet(f) for f in nodes_files], ignore_index=True)
rels  = pd.concat([pd.read_parquet(f) for f in rels_files], ignore_index=True)

print(f"nodes_annotated: {len(nodes)} rows, relations_annotated: {len(rels)} rows")

def fix_props(s):
    if s is None or s == "":
        return "{}"
    return s if s.endswith("}") else s + "}"

nodes_whole = pd.DataFrame({
    "id": nodes["node_ID"].astype("int64"),
    "label": nodes["label"].fillna("Unknown"),
    "properties": nodes["propsJson"].map(fix_props),
})

rels_whole = pd.DataFrame({
    "id": range(len(rels)),
    "fromId": rels["src_ID"].astype("int64"),
    "toId": rels["dst_ID"].astype("int64"),
    "label": rels["rel_Type"].fillna("UNDEFINED"),
    "properties": "{}",
})
rels_whole["id"] = rels_whole["id"].astype("int64")

nodes_out = f"{ROOT}/nodes_whole.parquet"
rels_out  = f"{ROOT}/relations_whole.parquet"

pq.write_table(pa.Table.from_pandas(nodes_whole, preserve_index=False), nodes_out)
pq.write_table(pa.Table.from_pandas(rels_whole, preserve_index=False), rels_out)

print(f"wrote {nodes_out} ({len(nodes_whole)} rows)")
print(f"wrote {rels_out} ({len(rels_whole)} rows)")
