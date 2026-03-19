#!/usr/bin/env python3
import csv
import random
import shutil
from pathlib import Path


#SRC = Path("/home/yelisjana/ConstraintDrivenPGPartitioning/datasets/LDBC")
#DST = Path("/home/yelisjana/ConstraintDrivenPGPartitioning/datasets/LDBC_SAMPLE_BASED")

BASE = Path.home() / "ConstraintDrivenPGPartitioning"
SRC = BASE / "datasets" / "LDBC"
DST = BASE / "datasets" / "LDBC_SAMPLE_BASED"


DELIM = "|"
RANDOM_SEED = 42
random.seed(RANDOM_SEED)

# ------------------------------------------------------------
# Node files
# ------------------------------------------------------------
NODE_FILE_TO_LABEL = {
    "comment_0_0.csv": "Comment",
    "forum_0_0.csv": "Forum",
    "person_0_0.csv": "Person",
    "post_0_0.csv": "Post",
    "place_0_0.csv": "Place",
    "organisation_0_0.csv": "Organisation",
    "tagclass_0_0.csv": "TagClass",
    "tag_0_0.csv": "Tag",
}

# ------------------------------------------------------------
# Relationship files with (src_label, dst_label)
# ------------------------------------------------------------
REL_FILES = {
    "comment_hasCreator_person_0_0.csv": ("Comment", "Person"),
    "comment_hasTag_tag_0_0.csv": ("Comment", "Tag"),
    "comment_isLocatedIn_place_0_0.csv": ("Comment", "Place"),
    "comment_replyOf_comment_0_0.csv": ("Comment", "Comment"),
    "comment_replyOf_post_0_0.csv": ("Comment", "Post"),
    "forum_containerOf_post_0_0.csv": ("Forum", "Post"),
    "forum_hasMember_person_0_0.csv": ("Forum", "Person"),
    "forum_hasModerator_person_0_0.csv": ("Forum", "Person"),
    "forum_hasTag_tag_0_0.csv": ("Forum", "Tag"),
    "person_hasInterest_tag_0_0.csv": ("Person", "Tag"),
    "person_isLocatedIn_place_0_0.csv": ("Person", "Place"),
    "person_knows_person_0_0.csv": ("Person", "Person"),
    "person_likes_comment_0_0.csv": ("Person", "Comment"),
    "person_likes_post_0_0.csv": ("Person", "Post"),
    "person_studyAt_organisation_0_0.csv": ("Person", "Organisation"),
    "person_workAt_organisation_0_0.csv": ("Person", "Organisation"),
    "post_hasCreator_person_0_0.csv": ("Post", "Person"),
    "post_hasTag_tag_0_0.csv": ("Post", "Tag"),
    "post_isLocatedIn_place_0_0.csv": ("Post", "Place"),
    "organisation_isLocatedIn_place_0_0.csv": ("Organisation", "Place"),
    "place_isPartOf_place_0_0.csv": ("Place", "Place"),
    "tag_hasType_tagclass_0_0.csv": ("Tag", "TagClass"),
    "tagclass_isSubclassOf_tagclass_0_0.csv": ("TagClass", "TagClass"),
}

# ------------------------------------------------------------
# Seed edge quotas
# 10 files x 100 = 1000 seed edges total
# ------------------------------------------------------------
SEED_EDGE_QUOTAS = {
    "forum_hasMember_person_0_0.csv": 100,
    "forum_hasModerator_person_0_0.csv": 100,
    "person_knows_person_0_0.csv": 100,
    "person_workAt_organisation_0_0.csv": 100,
    "person_studyAt_organisation_0_0.csv": 100,
    "post_hasCreator_person_0_0.csv": 100,
    "comment_hasCreator_person_0_0.csv": 100,
    "forum_containerOf_post_0_0.csv": 100,
    "comment_replyOf_post_0_0.csv": 100,
    "comment_replyOf_comment_0_0.csv": 100,
}

# If True, sample random rows from each seed file.
# If False, keep the first N rows.
USE_RANDOM_SAMPLING = False


def read_csv(path: Path):
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter=DELIM)
        rows = list(reader)
    if not rows:
        raise ValueError(f"Empty CSV: {path}")
    return rows[0], rows[1:]


def write_csv(path: Path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, delimiter=DELIM, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def sample_rows(rows, limit: int):
    if limit <= 0:
        return []
    if len(rows) <= limit:
        return rows
    if USE_RANDOM_SAMPLING:
        return random.sample(rows, limit)
    return rows[:limit]


def reset_output_dir():
    if DST.exists():
        shutil.rmtree(DST)
    DST.mkdir(parents=True, exist_ok=True)


def main():
    reset_output_dir()

    # kept node ids by label
    kept_ids = {label: set() for label in NODE_FILE_TO_LABEL.values()}

    # --------------------------------------------------------
    # Step 1: sample seed edges and collect touched node ids
    # NOTE: We do NOT write files here, because the final files
    # will be written in Step 2 and Step 3 directly into DST.
    # --------------------------------------------------------
    print("=== STEP 1: Sampling seed edges ===")
    total_seed_edges = 0

    for rel_file, quota in SEED_EDGE_QUOTAS.items():
        src_label, dst_label = REL_FILES[rel_file]
        src_path = SRC / rel_file

        header, rows = read_csv(src_path)
        sampled = sample_rows(rows, quota)

        for r in sampled:
            if len(r) < 2:
                continue
            src_id = r[0]
            dst_id = r[1]
            kept_ids[src_label].add(src_id)
            kept_ids[dst_label].add(dst_id)

        total_seed_edges += len(sampled)

        print(
            f"{rel_file}: source rows={len(rows)}, quota={quota}, "
            f"sampled seed edges={len(sampled)}"
        )

    print(f"Total seed edges kept: {total_seed_edges}")

    # --------------------------------------------------------
    # Step 2: keep all node rows touched by sampled edges
    # These node files are written directly into DST
    # --------------------------------------------------------
    print("\n=== STEP 2: Keeping touched node rows ===")
    total_nodes_kept = 0

    for node_file, label in NODE_FILE_TO_LABEL.items():
        src_path = SRC / node_file
        dst_path = DST / node_file

        header, rows = read_csv(src_path)

        kept_rows = []
        for r in rows:
            if not r:
                continue
            node_id = r[0]
            if node_id in kept_ids[label]:
                kept_rows.append(r)

        write_csv(dst_path, header, kept_rows)
        total_nodes_kept += len(kept_rows)

        print(
            f"{node_file}: kept {len(kept_rows)} nodes "
            f"(unique tracked ids for {label} = {len(kept_ids[label])})"
        )

    print(f"Total node rows kept: {total_nodes_kept}")

    # --------------------------------------------------------
    # Step 3: keep ALL relationship rows whose endpoints
    # are both in the kept node set
    # These edge files are written directly into DST
    # --------------------------------------------------------
    print("\n=== STEP 3: Inducing all valid edges among kept nodes ===")
    total_edges_kept = 0

    for rel_file, (src_label, dst_label) in REL_FILES.items():
        src_path = SRC / rel_file
        dst_path = DST / rel_file

        header, rows = read_csv(src_path)

        kept_rows = []
        for r in rows:
            if len(r) < 2:
                continue
            src_id = r[0]
            dst_id = r[1]

            if src_id in kept_ids[src_label] and dst_id in kept_ids[dst_label]:
                kept_rows.append(r)

        write_csv(dst_path, header, kept_rows)
        total_edges_kept += len(kept_rows)

        print(
            f"{rel_file}: kept {len(kept_rows)} induced edges "
            f"(src kept ids={len(kept_ids[src_label])}, dst kept ids={len(kept_ids[dst_label])})"
        )

    # --------------------------------------------------------
    # Step 4: summary
    # --------------------------------------------------------
    print("\n=== SUMMARY ===")
    print(f"Seed edges sampled initially : {total_seed_edges}")
    print(f"Node rows kept              : {total_nodes_kept}")
    print(f"All induced edge rows kept  : {total_edges_kept}")
    print(f"Final output folder         : {DST}")


if __name__ == "__main__":
    main()