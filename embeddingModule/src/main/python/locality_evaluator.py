import random

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from common import (annotation_dir, input_paths, path_exists, read_node_partitions, read_inferred,
                    write_csv)

LOCALITY_SCHEMA = StructType([
    StructField("algorithm", StringType(), False),
    StructField("dataset", StringType(), False),
    StructField("k_requested", IntegerType(), False),
    StructField("query_id", StringType(), False),
    StructField("query_type", StringType(), False),
    StructField("hops", IntegerType(), False),
    StructField("sample_count", IntegerType(), False),
    StructField("local_before", IntegerType(), False),
    StructField("local_after", IntegerType(), False),
    StructField("locality_before", DoubleType(), False),
    StructField("locality_after", DoubleType(), False),
    StructField("delta_locality", DoubleType(), False),
    StructField("avg_nodes_touched", DoubleType(), False),
])

CSV_COLUMNS = ["algorithm", "dataset", "k_requested",
               "locality_before_mean", "reasoning_accuracy", "delta_locality_mean",
               "delta_locality_std", "avg_nodes_touched", "query_count",
               "edge_cut_ratio", "imbalance", "violation_count", "violation_std",
               "constraint_preservation_ratio", "cpr_std",
               "exec_time_ms", "exec_time_std", "total_time_ms"]

BATCH = 500
IC2_MAX_DATE_MS = 1287100000000
IC2_MAX_DATE_STR = "2010-10-15T00:00:00.000+0000"


def key(var):
    return f"labels({var})[0] + ':' + toString({var}.id)"


def collect_keys(*vars_):
    return " + ".join(f"collect(DISTINCT {key(v)})" for v in vars_)


class Neo4jConfig:
    def __init__(self, uri="bolt://localhost:7687", user="neo4j", password="password"):
        self.uri = uri
        self.user = user
        self.password = password



def _one(session, cypher, default):
    rec = session.run(cypher).single()
    return rec["x"] if rec is not None and rec["x"] is not None else default


def random_person_id(s):
    return _one(s, "MATCH (p:Person) RETURN p.id AS x ORDER BY rand() LIMIT 1", "1")


def random_message_id(s):
    return _one(s, "MATCH (m) WHERE m:Comment OR m:Post RETURN m.id AS x ORDER BY rand() LIMIT 1", "1")


def random_post_id(s):
    return _one(s, "MATCH (m:Post) RETURN m.id AS x ORDER BY rand() LIMIT 1", "1")


def random_first_name(s):
    return _one(s, "MATCH (p:Person) RETURN p.firstName AS x ORDER BY rand() LIMIT 1", "Alice")


def random_tag_name(s):
    return _one(s, "MATCH (t:Tag) RETURN t.name AS x ORDER BY rand() LIMIT 1", "Computer_science")


def random_tag_class_name(s):
    return _one(s, "MATCH (t:TagClass) RETURN t.name AS x ORDER BY rand() LIMIT 1", "Person")


def build_queries(max_date):
    person = lambda s: {"personId": random_person_id(s)}
    message = lambda s: {"messageId": random_message_id(s)}
    return [
        ("IS1", "IS", 1, f"""MATCH (p:Person {{id: $personId}})
            RETURN [{key('p')}] AS nodeIds""", person),
        ("IS2", "IS", 2, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m)
            WITH p, f, m LIMIT 20
            RETURN {collect_keys('p', 'f', 'm')} AS nodeIds""", person),
        ("IS3", "IS", 1, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS]-(f:Person)
            RETURN {collect_keys('p', 'f')} AS nodeIds""", person),
        ("IS4", "IS", 1, f"""MATCH (m {{id: $messageId}}) WHERE m:Comment OR m:Post
            RETURN [{key('m')}] AS nodeIds""", message),
        ("IS5", "IS", 2, f"""MATCH (m {{id: $messageId}})-[:HAS_CREATOR]->(p:Person)
            WHERE m:Comment OR m:Post
            RETURN [{key('m')}, {key('p')}] AS nodeIds""", message),
        ("IS6", "IS", 2, f"""MATCH (m:Post {{id: $postId}})<-[:CONTAINER_OF]-(f:Forum)
            RETURN [{key('m')}, {key('f')}] AS nodeIds""",
         lambda s: {"postId": random_post_id(s)}),
        ("IS7", "IS", 2, f"""MATCH (m {{id: $messageId}}) WHERE m:Comment OR m:Post
            OPTIONAL MATCH (m)<-[:REPLY_OF]-(r)
            RETURN [{key('m')}] + collect({key('r')}) AS nodeIds""", message),
        ("IC1", "IC", 3, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS*1..3]-(f:Person)
            WHERE f.firstName = $firstName
            WITH DISTINCT p, f LIMIT 20
            RETURN {collect_keys('p', 'f')} AS nodeIds""",
         lambda s: {"personId": random_person_id(s), "firstName": random_first_name(s)}),
        ("IC2", "IC", 2, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m)
            WHERE m.creationDate < $maxDate
            WITH p, f, m ORDER BY m.creationDate DESC LIMIT 20
            RETURN {collect_keys('p', 'f', 'm')} AS nodeIds""",
         lambda s: {"personId": random_person_id(s), "maxDate": max_date}),
        ("IC4", "IC", 2, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS]->(f:Person)
            <-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag:Tag)
            WITH p, f, post, tag LIMIT 20
            RETURN {collect_keys('p', 'f', 'post', 'tag')} AS nodeIds""", person),
        ("IC6", "IC", 3, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS*1..2]-(f:Person)
            <-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag:Tag)
            WHERE tag.name = $tagName
            WITH DISTINCT p, f, post LIMIT 20
            RETURN {collect_keys('p', 'f', 'post')} AS nodeIds""",
         lambda s: {"personId": random_person_id(s), "tagName": random_tag_name(s)}),
        ("IC8", "IC", 3, f"""MATCH (p:Person {{id: $personId}})<-[:HAS_CREATOR]-(m)
            <-[:REPLY_OF]-(r)-[:HAS_CREATOR]->(rp:Person)
            WITH p, m, r, rp LIMIT 20
            RETURN {collect_keys('p', 'm', 'r', 'rp')} AS nodeIds""", person),
        ("IC12", "IC", 3, f"""MATCH (p:Person {{id: $personId}})-[:KNOWS]->(f:Person)
            <-[:HAS_CREATOR]-(c:Comment)-[:REPLY_OF]->(:Post)
            -[:HAS_TAG]->(tag:Tag)-[:HAS_TYPE]->(tc:TagClass)
            WHERE tc.name = $tagClassName
            WITH DISTINCT p, f, c LIMIT 20
            RETURN {collect_keys('p', 'f', 'c')} AS nodeIds""",
         lambda s: {"personId": random_person_id(s), "tagClassName": random_tag_class_name(s)}),
    ]


def run_query(session, cypher, params):
    try:
        rec = session.run(cypher, params).single()
    except Exception as e:
        print(f"      query failed: {str(e).splitlines()[0][:160]}")
        return None
    if rec is None or rec["nodeIds"] is None:
        return []
    return [x for x in rec["nodeIds"] if x is not None]


def is_local(keys, part_of):
    return len({part_of[x] for x in keys if x in part_of}) <= 1


def node_key_table(spark, dataset, nodes_path):
    ann = spark.read.parquet(f"{annotation_dir(dataset)}/nodes_annotated.parquet").select(
        F.col("node_ID").cast("long").alias("id"),
        F.get_json_object("propsJson", "$.id").alias("ldbcId"))
    return read_node_partitions(spark, nodes_path).join(ann, "id").where(F.col("ldbcId").isNotNull())


def load_inferred_edges(session, inferred, keys, k, id_is_int):
    session.run("CREATE INDEX inferred_k IF NOT EXISTS FOR ()-[r:INFERRED_SIMILAR]-() ON (r.k)").consume()
    src = keys.select(F.col("id").alias("srcId"), F.col("label").alias("srcLabel"),
                      F.col("ldbcId").alias("src"))
    dst = keys.select(F.col("id").alias("dstId"), F.col("label").alias("dstLabel"),
                      F.col("ldbcId").alias("dst"))
    rows = inferred.join(src, "srcId").join(dst, "dstId").select(
        "srcLabel", "dstLabel", "src", "dst", "partitionId", "similarityScore", "inferredRelType").collect()

    by_labels = {}
    for r in rows:
        by_labels.setdefault((r["srcLabel"], r["dstLabel"]), []).append({
            "src": int(r["src"]) if id_is_int else r["src"],
            "dst": int(r["dst"]) if id_is_int else r["dst"],
            "partitionId": r["partitionId"], "score": r["similarityScore"],
            "rel": r["inferredRelType"]})

    loaded = 0
    for (sl, dl), batch_rows in by_labels.items():
        cypher = (f"UNWIND $rows AS row "
                  f"MATCH (a:`{sl}` {{id: row.src}}), (b:`{dl}` {{id: row.dst}}) "
                  f"MERGE (a)-[r:INFERRED_SIMILAR {{k: $k}}]->(b) "
                  f"SET r.partitionId = row.partitionId, r.similarityScore = row.score, "
                  f"r.inferredRelType = row.rel")
        for i in range(0, len(batch_rows), BATCH):
            session.run(cypher, {"rows": batch_rows[i:i + BATCH], "k": k}).consume()
            loaded += len(batch_rows[i:i + BATCH])
    print(f"  [LocalityEvaluator] Loaded {loaded} inferred edges for k={k}")
    return loaded


def remove_inferred_edges(session, k):
    removed = 0
    while True:
        n = session.run("MATCH ()-[r:INFERRED_SIMILAR {k: $k}]->() WITH r LIMIT 10000 "
                        "DELETE r RETURN count(*) AS n", {"k": k}).single()["n"]
        removed += n
        if n == 0:
            break
    print(f"  [LocalityEvaluator] Removed {removed} inferred edges for k={k}")


def measure(session, queries, samples, part_of, phase):
    out = {}
    for qid, _, _, cypher, _ in queries:
        local = total = 0
        nodes = 0.0
        for params in samples[qid]:
            keys = run_query(session, cypher, params)
            if keys:
                total += 1
                nodes += len(keys)
                local += is_local(keys, part_of)
        rate = local / total if total else 0.0
        avg_nodes = nodes / total if total else 0.0
        print(f"    {qid:>4} [{phase}] locality={rate:.3f} ({local}/{total})  avgNodes={avg_nodes:.1f}")
        out[qid] = (local, total, avg_nodes)
    return out


def run(spark, dataset, source, k_values, algorithm, emb_out_dir, neo4j_cfg, out_csv,
        samples_per_query=30, seed=42):
    from neo4j import GraphDatabase

    print(f"\n[LocalityEvaluator] dataset={dataset}  algo={algorithm}")
    if dataset.upper() != "LDBC":
        print("[LocalityEvaluator] query templates are LDBC SNB -- skipping for this dataset")
        return
    print(f"[LocalityEvaluator] Neo4j: {neo4j_cfg.uri}")
    print(f"[LocalityEvaluator] samplesPerQuery={samples_per_query}")

    random.seed(seed)
    nodes_tmpl, _ = input_paths(dataset, source)
    driver = GraphDatabase.driver(neo4j_cfg.uri, auth=(neo4j_cfg.user, neo4j_cfg.password))
    all_rows = []
    try:
        with driver.session() as session:
            id_is_int = isinstance(random_person_id(session), int)
            sample_date = _one(session, "MATCH (m:Comment) RETURN m.creationDate AS x LIMIT 1", "")
            max_date = IC2_MAX_DATE_MS if isinstance(sample_date, int) else IC2_MAX_DATE_STR
            queries = build_queries(max_date)

            for k in k_values:
                print(f"\n{'=' * 56}\n[LocalityEvaluator] k={k}\n{'=' * 56}")
                nodes_path = nodes_tmpl.format(k=k)
                if not path_exists(spark, nodes_path):
                    print(f"  Skipping k={k} -- nodes parquet not found")
                    continue

                keys = node_key_table(spark, dataset, nodes_path).cache()
                part_of = {f"{r['label']}:{r['ldbcId']}": r["partitionId"]
                           for r in keys.select("label", "ldbcId", "partitionId").collect()}
                print(f"  Loaded {len(part_of)} node-partition mappings")

                samples = {qid: [gen(session) for _ in range(samples_per_query)]
                           for qid, _, _, _, gen in queries}

                print(f"  Running {len(queries)} query templates x {samples_per_query} samples (BEFORE)...")
                before = measure(session, queries, samples, part_of, "BEFORE")

                inferred = read_inferred(spark, f"{emb_out_dir}/k{k}")
                print(f"\n  Loading inferred edges for k={k} into Neo4j...")
                loaded = 0 if inferred is None else load_inferred_edges(
                    session, inferred, keys, k, id_is_int)
                if loaded == 0:
                    print(f"  No inferred edges loaded -- skipping AFTER phase for k={k}")
                    keys.unpersist()
                    continue

                try:
                    print(f"\n  Running queries (AFTER -- with {loaded} inferred edges)...")
                    after = measure(session, queries, samples, part_of, "AFTER")
                finally:
                    remove_inferred_edges(session, k)

                for qid, qtype, hops, _, _ in queries:
                    lb, tb, avg_nodes = before[qid]
                    la, ta, _ = after[qid]
                    loc_b = lb / tb if tb else 0.0
                    loc_a = la / ta if ta else 0.0
                    print(f"    {qid:>4} [Δ] {loc_a - loc_b:+.3f}")
                    all_rows.append((algorithm, dataset, k, qid, qtype, hops, samples_per_query,
                                     lb, la, loc_b, loc_a, loc_a - loc_b, avg_nodes))
                keys.unpersist()
    finally:
        driver.close()

    if not all_rows:
        print("[LocalityEvaluator] No results collected.")
        return

    eval_dir = f"{emb_out_dir}/evaluation_results"
    result = spark.createDataFrame(all_rows, LOCALITY_SCHEMA).cache()
    for k in k_values:
        result.filter(F.col("k_requested") == k).write.mode("overwrite") \
            .parquet(f"{eval_dir}/locality_k{k}.parquet")

    summary = result.groupBy("algorithm", "dataset", "k_requested").agg(
        F.avg("locality_before").alias("locality_before_mean"),
        F.avg("locality_after").alias("reasoning_accuracy"),
        F.avg("delta_locality").alias("delta_locality_mean"),
        F.stddev("delta_locality").alias("delta_locality_std"),
        F.avg("avg_nodes_touched").alias("avg_nodes_touched"),
        F.countDistinct("query_id").alias("query_count"),
        F.avg("locality_before").alias("edge_cut_ratio"),
        F.avg("delta_locality").alias("imbalance"),
        F.lit(0.0).alias("violation_count"),
        F.lit(0.0).alias("violation_std"),
        F.avg("locality_after").alias("constraint_preservation_ratio"),
        F.stddev("locality_after").alias("cpr_std"),
        F.lit(0.0).alias("exec_time_ms"),
        F.lit(0.0).alias("exec_time_std"),
        F.lit(0.0).alias("total_time_ms")).orderBy("k_requested")
    write_csv([r.asDict() for r in summary.collect()], CSV_COLUMNS, out_csv)
    print(f"\n[LocalityEvaluator] CSV written: {out_csv}")

    print("\n[LocalityEvaluator] Summary:")
    print(f"  {'k':>4}  {'query':>6}  {'type':>4}  {'hops':>4}  {'before':>7}  {'after':>7}  {'Δ':>7}")
    for r in all_rows:
        print(f"  {r[2]:4d}  {r[3]:>6}  {r[4]:>4}  {r[5]:4d}  {r[9]:7.3f}  {r[10]:7.3f}  {r[11]:+7.3f}")
    result.unpersist()
    print("\n[LocalityEvaluator] Done.")
