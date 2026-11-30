"""Partie 6 / étape 1 - Préparation du graphe à partir de l'historique nettoyé (Silver, Partie 3).

Sommets (id stable, type, hospital_group) :
    PATIENT   "P-xxxxx"                    groupe = groupe de son premier établissement d'admission
    FACILITY  "F-xxx"                      groupe = celui du référentiel
    SERVICE   "D-<GROUPE>-<SERVICE>"       un service par groupe hospitalier (ex. D-NORD-CARDIO) : chaque
                                           sommet appartient ainsi à UN groupe, la frontière d'analyse reste nette
Arêtes : ADMITTED_AT (patient->établissement, ARRIVED) | TREATED_IN (patient->service, CARE_STARTED)
         HAS_DEPARTMENT (établissement->service) | TRANSFERRED_TO (établissement->établissement, TRANSFERRED,
         avec visit_id, patient_id, event_time)
Les transferts vers un établissement inexistant ou vers soi-même sont écartés du graphe et rangés dans
dq_transfers (contrôle de cohérence, étape 6).

    python src/part6_graph/prepare_graph.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.report_utils import save_json  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.transforms import read_facilities  # noqa: E402

DEPT_CODE = {"Médecine générale": "MEDGEN", "Traumatologie": "TRAUMA", "Pédiatrie": "PEDIA", "Cardiologie": "CARDIO",
             "Pneumologie": "PNEUMO", "Gynécologie-Obstétrique": "GYNOBS", "Chirurgie viscérale": "CHIRVISC",
             "Neurologie": "NEURO"}
GROUP_CODE = {"GHT-Atlantique": "ATL", "GHT-Nord": "NORD", "GHT-Sud": "SUD"}


def main():
    spark = get_spark("UrgenceNet-Part6-Prepare", shuffle_partitions=8)
    base = config.lake("gold/graph_analysis/graph_input")
    res = {}

    ev = spark.read.parquet(config.lake("silver/urgences_history")).select(
        "visit_id", "patient_id", "facility_id", "department", "status", "transfer_to",
        F.col("event_ts").alias("event_time"))
    fac = read_facilities(spark)
    fgrp = fac.select("facility_id", F.col("hospital_group").alias("fgroup"), F.col("type").alias("ftype"))

    dept_map = F.create_map(*[F.lit(x) for kv in DEPT_CODE.items() for x in kv])
    grp_map = F.create_map(*[F.lit(x) for kv in GROUP_CODE.items() for x in kv])

    def service_id(group_col, dept_col):
        return F.concat(F.lit("D-"), grp_map[group_col], F.lit("-"), dept_map[dept_col])

    ev = ev.join(F.broadcast(fgrp), "facility_id", "left")            # fgroup, ftype de l'établissement de l'événement

    # ---------------- sommets -------------------------------------------------------------------
    v_fac = fac.select(F.col("facility_id").alias("id"), F.lit("FACILITY").alias("type"), "hospital_group",
                       "name", "city", F.col("type").alias("facility_type"), "beds")
    v_srv = (ev.select("fgroup", "department").distinct()
             .select(service_id(F.col("fgroup"), F.col("department")).alias("id"), F.lit("SERVICE").alias("type"),
                     F.col("fgroup").alias("hospital_group"), F.col("department").alias("name"),
                     F.lit(None).cast("string").alias("city"), F.lit(None).cast("string").alias("facility_type"),
                     F.lit(None).cast("int").alias("beds")))
    first = (ev.filter("status = 'ARRIVED'").groupBy("patient_id")
             .agg(F.min(F.struct("event_time", "fgroup")).alias("f")))
    v_pat = first.select(F.col("patient_id").alias("id"), F.lit("PATIENT").alias("type"),
                         F.col("f.fgroup").alias("hospital_group"), F.lit(None).cast("string").alias("name"),
                         F.lit(None).cast("string").alias("city"), F.lit(None).cast("string").alias("facility_type"),
                         F.lit(None).cast("int").alias("beds"))
    vertices = v_fac.unionByName(v_srv).unionByName(v_pat).cache()
    n_v, n_vd = vertices.count(), vertices.select("id").distinct().count()
    assert n_v == n_vd, f"collision d'identifiants entre types de sommets : {n_v} lignes, {n_vd} id distincts"
    vgrp = vertices.select(F.col("id").alias("vid"), F.col("hospital_group").alias("vgroup"))

    # ---------------- arêtes ----------------------------------------------------------------------
    def edges(df, rel, src, dst):
        return df.select(F.col(src).alias("src"), F.col(dst).alias("dst"), F.lit(rel).alias("relationship"),
                         "visit_id", "patient_id", "event_time")

    nul = {"visit_id": F.lit(None).cast("string"), "patient_id": F.lit(None).cast("string"),
           "event_time": F.lit(None).cast("timestamp")}
    admitted = edges(ev.filter("status = 'ARRIVED'"), "ADMITTED_AT", "patient_id", "facility_id")
    treated = (ev.filter("status = 'CARE_STARTED'")
               .withColumn("service", service_id(F.col("fgroup"), F.col("department")))
               .transform(lambda d: edges(d, "TREATED_IN", "patient_id", "service")))
    has_dep = (ev.select("facility_id", "fgroup", "department").distinct()
               .withColumn("service", service_id(F.col("fgroup"), F.col("department")))
               .select(F.col("facility_id").alias("src"), F.col("service").alias("dst"),
                       F.lit("HAS_DEPARTMENT").alias("relationship"), *[v.alias(k) for k, v in nul.items()]))
    tr_all = edges(ev.filter("status = 'TRANSFERRED'"), "TRANSFERRED_TO", "facility_id", "transfer_to")

    known = fac.select(F.col("facility_id").alias("kid"))
    tr_chk = (tr_all.join(known.withColumnRenamed("kid", "ksrc"), F.col("src") == F.col("ksrc"), "left")
              .join(known.withColumnRenamed("kid", "kdst"), F.col("dst") == F.col("kdst"), "left")
              .withColumn("dq_reason", F.when(F.col("kdst").isNull(), "DESTINATION_INCONNUE")
                                        .when(F.col("src") == F.col("dst"), "AUTO_TRANSFERT")))
    dq = tr_chk.filter("dq_reason IS NOT NULL").select("visit_id", "patient_id", "src", "dst", "event_time", "dq_reason")
    transfers = tr_chk.filter("dq_reason IS NULL").select("src", "dst", "relationship", "visit_id", "patient_id", "event_time")

    all_edges = (admitted.unionByName(treated).unionByName(has_dep).unionByName(transfers)
                 .join(vgrp.withColumnRenamed("vid", "src").withColumnRenamed("vgroup", "src_group"), "src", "left")
                 .join(vgrp.withColumnRenamed("vid", "dst").withColumnRenamed("vgroup", "dst_group"), "dst", "left")
                 .withColumn("hospital_group", F.col("src_group"))
                 .select("src", "dst", "relationship", "visit_id", "patient_id", "event_time", "src_group", "dst_group",
                         "hospital_group").cache())

    # arêtes orphelines : toute extrémité doit être un sommet
    orphans = all_edges.filter("src_group IS NULL OR dst_group IS NULL").count()
    assert orphans == 0, f"{orphans} arêtes pointent vers un sommet inconnu"

    # ---------------- écriture (Parquet, séparation par groupe) -----------------------------------
    vertices.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/vertices")
    all_edges.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/edges")
    dq.write.mode("overwrite").parquet(config.lake("gold/graph_analysis/dq_transfers"))

    # ---------------- contrôles ---------------------------------------------------------------------
    print("\n=== Sommets par groupe hospitalier et par type ===")
    vc = vertices.groupBy("hospital_group").pivot("type", ["PATIENT", "FACILITY", "SERVICE"]).count().orderBy("hospital_group")
    vc.show()
    print("=== Arêtes par relation et groupe de la source ===")
    ec = all_edges.groupBy("hospital_group").pivot("relationship",
                                                   ["ADMITTED_AT", "TREATED_IN", "HAS_DEPARTMENT", "TRANSFERRED_TO"]).count().orderBy("hospital_group")
    ec.show()
    print("=== Transferts entre groupes (autorisés uniquement vers un CHU) ===")
    fac_t = fac.select(F.col("facility_id").alias("dst"), F.col("type").alias("dst_type"))
    inter = (all_edges.filter("relationship = 'TRANSFERRED_TO' AND src_group != dst_group")
             .join(fac_t, "dst").groupBy("src_group", "dst_group", "dst_type").count().orderBy("src_group", "dst_group"))
    inter.show(truncate=False)
    n_inter = all_edges.filter("relationship = 'TRANSFERRED_TO' AND src_group != dst_group").count()
    n_bad = (all_edges.filter("relationship = 'TRANSFERRED_TO' AND src_group != dst_group")
             .join(fac_t, "dst").filter("dst_type != 'CHU'").count())
    print(f"transferts inter-groupes : {n_inter} dont {n_bad} vers un établissement qui n'est PAS un CHU")
    print("=== Contrôle de cohérence : transferts écartés du graphe ===")
    dq.groupBy("dq_reason").count().show()

    res.update({"vertices": {r["hospital_group"]: r.asDict() for r in vc.collect()},
                "edges": {r["hospital_group"]: r.asDict() for r in ec.collect()},
                "n_vertices": n_v, "n_edges": all_edges.count(), "inter_group_transfers": n_inter,
                "inter_group_non_chu": n_bad,
                "dq": {r["dq_reason"]: r["count"] for r in dq.groupBy("dq_reason").count().collect()}})
    save_json("part6_prepare_results.json", res)
    spark.stop()


if __name__ == "__main__":
    main()
