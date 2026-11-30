"""Partie 6 / étapes 2-3 et 5 - Analyse GraphFrames (PySpark) : comptages, motifs find(), degrés, composantes.

Prérequis : prepare_graph.py exécuté. Le jar GraphFrames est dans /opt/spark/jars (image Docker) ;
hors Docker : spark-submit --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12
Lancement : python src/part6_graph/graphframes_analysis.py
Résultats : lake/gold/graph_analysis/{graphframes_degrees,graphframes_motifs,graphframes_components}
            + outputs/part6_graphframes_results.json
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from graphframes import GraphFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.report_utils import save_json, timed  # noqa: E402
from common.spark_session import get_spark  # noqa: E402

MAX_GAP_H = 48          # un enchaînement A->B->C ou A->B->A est « du même parcours » s'il tient en 48 h


def main():
    spark = get_spark("UrgenceNet-Part6-GraphFrames", shuffle_partitions=8)
    spark.sparkContext.setCheckpointDir(config.lake("checkpoints/graphframes"))   # requis par connectedComponents
    base = config.lake("gold/graph_analysis")
    res, tm = {}, {}

    v = spark.read.parquet(base + "/graph_input/vertices")        # id, type, hospital_group, ...
    e = spark.read.parquet(base + "/graph_input/edges")           # src, dst, relationship, ...
    g = GraphFrame(v, e)
    print(f"Graphe complet : {g.vertices.count()} sommets, {g.edges.count()} arêtes")

    # ---- 2. contrôles par groupe et par type -------------------------------------------------------
    vc = g.vertices.groupBy("hospital_group").pivot("type", ["PATIENT", "FACILITY", "SERVICE"]).count().orderBy("hospital_group")
    ec = g.edges.groupBy("hospital_group").pivot("relationship").count().orderBy("hospital_group")
    vc.show(); ec.show()
    fac_t = v.filter("type = 'FACILITY'").select(F.col("id").alias("dst"), F.col("facility_type").alias("dst_type"))
    inter = (e.filter("relationship = 'TRANSFERRED_TO' AND src_group != dst_group").join(fac_t, "dst")
              .groupBy("src_group", "dst_group", "dst_type").count().orderBy("src_group", "dst_group"))
    inter.show(truncate=False)
    n_bad = inter.filter("dst_type != 'CHU'").agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0]
    print(f"transferts inter-groupes vers un non-CHU (interdits) : {n_bad}")
    res["vertices"] = [r.asDict() for r in vc.collect()]
    res["inter_group"] = [r.asDict() for r in inter.collect()]
    res["inter_group_non_chu"] = n_bad

    # ---- 3a. motifs : sous-graphe établissement -> établissement ---------------------------------------
    fac_v = v.filter("type = 'FACILITY'")
    tr = e.filter("relationship = 'TRANSFERRED_TO'")
    gt = GraphFrame(fac_v, tr)

    # chaînes A -> B -> C d'un MÊME patient, dans l'ordre du temps (A, B, C distincts)
    chains = (gt.find("(a)-[e1]->(b); (b)-[e2]->(c)")
                .filter("a.id != c.id AND e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time")
                .filter(F.unix_timestamp("e2.event_time") - F.unix_timestamp("e1.event_time") < MAX_GAP_H * 3600)
                .select(F.col("e1.patient_id").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"),
                        F.col("c.id").alias("c"), F.col("a.hospital_group").alias("hospital_group"),
                        F.col("e1.event_time").alias("t1"), F.col("e2.event_time").alias("t2")))
    # boucles A -> B -> A d'un même patient
    loops = (gt.find("(a)-[e1]->(b); (b)-[e2]->(a)")
               .filter("e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time")
               .filter(F.unix_timestamp("e2.event_time") - F.unix_timestamp("e1.event_time") < MAX_GAP_H * 3600)
               .select(F.col("e1.patient_id").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"),
                       F.col("a.facility_type").alias("a_type"), F.col("b.facility_type").alias("b_type"),
                       F.col("a.hospital_group").alias("hospital_group"),
                       F.col("e1.event_time").alias("t_ab"), F.col("e2.event_time").alias("t_ba")))
    n_chains = timed("find chaînes A->B->C", chains.count, tm)
    n_loops = timed("find boucles A->B->A", loops.count, tm)
    print(f"chaînes A->B->C (même patient, < {MAX_GAP_H} h) : {n_chains} | boucles A->B->A : {n_loops}")
    loops.groupBy("a_type", "b_type").count().show()
    loops_non_chu = loops.filter("a_type != 'CHU' AND b_type != 'CHU'")
    print("boucles entre deux non-CHU :", loops_non_chu.count())
    loops_non_chu.groupBy("a", "b").agg(F.countDistinct("patient_id").alias("patients")).show()

    # patients admis dans plusieurs établissements (sous-graphe ADMITTED_AT : patient -> établissement)
    ga = GraphFrame(v, e.filter("relationship = 'ADMITTED_AT'"))
    multi = (ga.find("(p)-[e1]->(f1); (p)-[e2]->(f2)")
               .filter("f1.id < f2.id AND e1.visit_id != e2.visit_id")
               .groupBy(F.col("p.id").alias("patient_id"), F.col("p.hospital_group").alias("hospital_group"))
               .agg(F.countDistinct("f1.id", "f2.id").alias("n_pairs")))
    n_multi = timed("find patients multi-établissements", multi.count, tm)
    print(f"patients admis dans >= 2 établissements différents : {n_multi}")

    # ---- 3b. degrés sur le graphe établissement -> établissement ----------------------------------------
    # graphe agrégé : une arête par couple (src, dst) avec weight = nombre de transferts (même graphe que GraphX)
    agg_e = tr.groupBy("src", "dst", "src_group", "dst_group").agg(F.count("*").alias("weight"))
    intra = agg_e.filter("src_group = dst_group")
    gi = GraphFrame(fac_v, intra)
    deg = (gi.inDegrees.join(gi.outDegrees, "id", "outer").na.fill(0)
             .join(fac_v.select("id", "hospital_group", "facility_type", "name"), "id", "right").na.fill(0, ["inDegree", "outDegree"]))
    w_in = intra.groupBy(F.col("dst").alias("id")).agg(F.sum("weight").alias("in_weight"))
    w_out = intra.groupBy(F.col("src").alias("id")).agg(F.sum("weight").alias("out_weight"))
    deg = (deg.join(w_in, "id", "left").join(w_out, "id", "left").na.fill(0, ["in_weight", "out_weight"])
              .withColumnRenamed("id", "facility_id").withColumnRenamed("inDegree", "in_degree")
              .withColumnRenamed("outDegree", "out_degree"))
    timed("degrés", deg.cache().count, tm)
    deg.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/graphframes_degrees")
    # établissements qui envoient / reçoivent un nombre très élevé de transferts : > moyenne + 2 écarts-types du groupe
    stats = deg.groupBy("hospital_group").agg(F.avg("in_weight").alias("m_in"), F.stddev("in_weight").alias("s_in"),
                                              F.avg("out_weight").alias("m_out"), F.stddev("out_weight").alias("s_out"))
    outl = (deg.join(stats, "hospital_group")
               .filter("in_weight > m_in + 2*s_in OR out_weight > m_out + 2*s_out")
               .select("hospital_group", "facility_id", "name", "facility_type", "in_weight", "out_weight"))
    outl.show(truncate=False)
    res["high_degree"] = [r.asDict() for r in outl.collect()]

    # ---- 3c. composantes connexes, groupe par groupe -------------------------------------------------------
    comps = None
    for grp in [r[0] for r in fac_v.select("hospital_group").distinct().orderBy("hospital_group").collect()]:
        gg = GraphFrame(fac_v.filter(F.col("hospital_group") == grp), intra.filter(F.col("src_group") == grp))
        c = timed(f"connectedComponents {grp}", lambda: gg.connectedComponents().select("id", "hospital_group", "component").cache(), tm)
        c.count()
        comps = c if comps is None else comps.unionByName(c)
    comps.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/graphframes_components")
    sizes = comps.groupBy("hospital_group", "component").count().groupBy("hospital_group").agg(
        F.count("*").alias("n_components"), F.max("count").alias("largest"))
    sizes.show()
    res["components"] = [r.asDict() for r in sizes.collect()]

    chains.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/graphframes_motifs/chains")
    loops.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/graphframes_motifs/loops")

    # ---- 5. comparaison avec GraphX (si graphx_metrics existe) ---------------------------------------------
    try:
        gx = spark.read.parquet(base + "/graphx_metrics").select(
            "facility_id", F.col("in_degree").alias("gx_in"), F.col("out_degree").alias("gx_out"),
            F.col("in_weight").alias("gx_win"), F.col("out_weight").alias("gx_wout"))
        cmp_ = deg.join(gx, "facility_id")
        diff = cmp_.filter("in_degree != gx_in OR out_degree != gx_out OR in_weight != gx_win OR out_weight != gx_wout")
        n_diff = diff.count()
        print(f"Comparaison degrés GraphFrames vs GraphX : {cmp_.count()} établissements, {n_diff} différences")
        res["compare_graphx"] = {"compared": cmp_.count(), "differences": n_diff}
    except Exception as exc:  # GraphX pas encore exécuté
        print("Comparaison GraphX ignorée :", str(exc)[:120])

    res.update({"n_chains": n_chains, "n_loops": n_loops, "n_loops_non_chu": loops_non_chu.count(),
                "n_multi_facility_patients": n_multi, "timings_s": tm})
    save_json("part6_graphframes_results.json", res)
    spark.stop()


if __name__ == "__main__":
    main()
