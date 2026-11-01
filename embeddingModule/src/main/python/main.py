#!/usr/bin/env python3
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import embedding_evaluator
import embedding_metrics
import embeddings_link_prediction
import locality_evaluator
from common import SOURCES, build_spark, output_dir

ALGORITHM_NAMES = {"cappg": "capPG", "kahip": "KaHIP", "metis": "METIS"}


def flag(value):
    return str(value).strip().lower() == "true"


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--outputDir")
    ap.add_argument("--resultsDir")
    ap.add_argument("--dataset", default="LDBC")
    ap.add_argument("--source", default="cappg", choices=SOURCES)
    ap.add_argument("--algorithm")
    ap.add_argument("--kValues", default="2,4,6,8,10")
    ap.add_argument("--threshold", type=float, default=0.85)
    ap.add_argument("--dimensions", type=int, default=64)
    ap.add_argument("--walkLength", type=int, default=30)
    ap.add_argument("--numWalks", type=int, default=100)
    ap.add_argument("--windowSize", type=int, default=5)
    ap.add_argument("--w2vIter", type=int, default=5)
    ap.add_argument("--returnParam", type=float, default=1.0)
    ap.add_argument("--inOutParam", type=float, default=1.0)
    ap.add_argument("--maxPairs", type=int, default=500)
    ap.add_argument("--minNodes", type=int, default=3)
    ap.add_argument("--holdoutRatio", type=float, default=0.10)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--neo4jUri", default="bolt://localhost:7687")
    ap.add_argument("--neo4jUser", default="neo4j")
    ap.add_argument("--neo4jPass", default="password")
    ap.add_argument("--samplesPerQuery", type=int, default=30)
    for stage in ("skipEmbed", "skipMetrics", "skipEval", "skipLocality"):
        ap.add_argument(f"--{stage}", default="false")
    return ap.parse_args()


def main():
    args = parse_args()
    dataset = args.dataset
    algorithm = args.algorithm or ALGORITHM_NAMES[args.source]
    k_values = [int(x.strip()) for x in args.kValues.split(",")]
    out_dir = args.outputDir or output_dir(dataset, args.source)
    results_dir = args.resultsDir or f"{out_dir}/results"
    skip = {s: flag(getattr(args, s)) for s in ("skipEmbed", "skipMetrics", "skipEval", "skipLocality")}

    cfg = embeddings_link_prediction.EmbeddingConfig(
        dimensions=args.dimensions, walk_length=args.walkLength, num_walks=args.numWalks,
        window=args.windowSize, iterations=args.w2vIter, threshold=args.threshold,
        p=args.returnParam, q=args.inOutParam, max_pairs=args.maxPairs, min_nodes=args.minNodes,
        holdout_ratio=args.holdoutRatio, seed=args.seed)
    neo4j_cfg = locality_evaluator.Neo4jConfig(args.neo4jUri, args.neo4jUser, args.neo4jPass)

    op_csv = f"{results_dir}/experiments_{dataset.lower()}.csv"
    eval_csv = f"{results_dir}/experiments_{dataset.lower()}_eval.csv"
    locality_csv = f"{results_dir}/experiments_{dataset.lower()}_locality.csv"

    print("=" * 64)
    print(" embeddingModule -- Full Embedding + Evaluation Pipeline")
    print("=" * 64)
    print(f"  dataset        = {dataset}   algorithm = {algorithm}   source = {args.source}")
    print(f"  kValues        = {', '.join(map(str, k_values))}")
    print(f"  outputDir      = {out_dir}")
    print(f"  stages skipped = embed:{skip['skipEmbed']}  metrics:{skip['skipMetrics']}  "
          f"eval:{skip['skipEval']}  locality:{skip['skipLocality']}")
    print(f"  neo4j          = {neo4j_cfg.uri}")
    print(f"  samplesPerQ    = {args.samplesPerQuery}")
    print("=" * 64)

    spark = build_spark("embeddingModule-EmbeddingPipeline")
    os.makedirs(results_dir, exist_ok=True)
    t0 = time.time()
    try:
        if not skip["skipEmbed"]:
            print("\n[Main] ── Stage 1: Embeddings ──")
            embeddings_link_prediction.run(spark, dataset, args.source, k_values, cfg, out_dir)
        else:
            print("\n[Main] ── Stage 1: SKIPPED ──")

        if not skip["skipMetrics"]:
            print("\n[Main] ── Stage 2: Operational metrics ──")
            embedding_metrics.run(spark, dataset, args.source, k_values, algorithm, out_dir, op_csv)
        else:
            print("\n[Main] ── Stage 2: SKIPPED ──")

        if not skip["skipEval"]:
            print("\n[Main] ── Stage 3: Edge + partition quality evaluation ──")
            embedding_evaluator.run(spark, dataset, args.source, k_values, algorithm, out_dir,
                                    eval_csv, seed=args.seed)
        else:
            print("\n[Main] ── Stage 3: SKIPPED ──")

        if not skip["skipLocality"]:
            print("\n[Main] ── Stage 4: Query locality (downstream task) ──")
            locality_evaluator.run(spark, dataset, args.source, k_values, algorithm, out_dir,
                                   neo4j_cfg, locality_csv, samples_per_query=args.samplesPerQuery,
                                   seed=args.seed)
        else:
            print("\n[Main] ── Stage 4: SKIPPED ──")

        print(f"\n[Main] Pipeline complete -- total time: {time.time() - t0:.1f} s")
        print(f"\n  Operational CSV  : {op_csv}")
        print(f"  Eval CSV         : {eval_csv}")
        print(f"  Locality CSV     : {locality_csv}")
        print("\n  Run figures:")
        print(f"    python run_benchmark.py --csv {locality_csv} --out figures/locality/")
        print(f"    python run_benchmark.py --csv {eval_csv}     --out figures/eval/")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
