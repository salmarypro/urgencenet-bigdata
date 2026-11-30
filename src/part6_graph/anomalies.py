"""Partie 6 / étape 6 - Détection d'anomalies par règles explicites + évaluation des règles.

Les règles ne s'appuient que sur le graphe préparé (prepare_graph.py) ; elles tournent donc avec PySpark seul
(les mêmes motifs, exprimés avec GraphFrames.find(), sont dans graphframes_analysis.py).

Évaluation (« cas détectés à tort ou manqués ») : le générateur étant déterministe (graine 42), on reconstruit
SES scénarios cachés (patients à chaînes, clinique « aimant », boucle, transfert inter-groupe non CHU, patient
nomade) avec producer.Population. Cette vérité terrain ne sert QU'À noter les règles, jamais à les définir.

    python src/part6_graph/anomalies.py
"""
import os
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, ROOT)

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.report_utils import save_json  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.transforms import read_facilities  # noqa: E402

# ---- seuils explicites ------------------------------------------------------------------------------
MIN_TRANSFERS_PER_PATIENT = 4        # R1 : chaîne de transferts d'un même patient
HUB_SHARE_MIN = 0.25                 # R3 : un non-CHU reçoit >= 25 % des transferts intra-groupe de son groupe
HUB_MIN_COUNT = 10                   #      ... et au moins 10 transferts (évite les petits effectifs)
MIN_SPONTANEOUS_FACILITIES = 3       # R5 : admissions spontanées dans >= 3 établissements distincts
MIN_SPONTANEOUS_VISITS = 8           #      ET au moins 8 passages spontanés sur la période (fréquence anormale)
TRANSFER_WINDOW_H = 6                #      une admission < 6 h après un transfert vers cet établissement est « induite »
LOOP_MAX_GAP_H = 48                  # R2 : aller-retour A->B->A en moins de 48 h


def ground_truth():
    """Scénarios cachés du générateur (graine 42, mêmes paramètres que `producer.py --mode file`)."""
    import json
    import producer
    facs = producer.load_facilities(os.path.join(ROOT, "data", "facilities.json"))
    pop = producer.Population(facs, 42)
    x, y = pop.grp_c
    return {"R1_chain_patients": set(pop.grp_a), "R2_loop_pair": {x, y}, "R3_hub": {pop.grp_b},
            "R4_cross_non_chu": {tuple(pop.grp_d)}, "R5_nomad_patient": {pop.grp_e}}


def prf(flagged, truth):
    tp = len(flagged & truth)
    return {"flagged": len(flagged), "truth": len(truth), "true_positives": tp,
            "false_positives": sorted(map(str, flagged - truth)), "missed": sorted(map(str, truth - flagged)),
            "precision": round(tp / len(flagged), 3) if flagged else None,
            "recall": round(tp / len(truth), 3) if truth else None}


def main():
    spark = get_spark("UrgenceNet-Part6-Anomalies", shuffle_partitions=4)
    base = config.lake("gold/graph_analysis")
    v = spark.read.parquet(base + "/graph_input/vertices")
    e = spark.read.parquet(base + "/graph_input/edges")
    dq = spark.read.parquet(base + "/dq_transfers")
    fac = read_facilities(spark).select("facility_id", "type", "hospital_group", "city", "name")
    ftype = fac.select(F.col("facility_id").alias("id"), F.col("type").alias("ftype"))

    tr = (e.filter("relationship = 'TRANSFERRED_TO'")
          .join(ftype.withColumnRenamed("id", "src").withColumnRenamed("ftype", "src_type"), "src")
          .join(ftype.withColumnRenamed("id", "dst").withColumnRenamed("ftype", "dst_type"), "dst").cache())
    out, truth, found = {}, ground_truth(), {}

    # ---- R6 (cohérence des données) : destination inconnue / auto-transfert ---------------------------
    dq_rows = dq.collect()
    found["R6_data_quality"] = {(r["visit_id"], r["dq_reason"]) for r in dq_rows}
    print("\n[R6] transferts incohérents écartés :", len(dq_rows))
    dq.orderBy("event_time").show(10, truncate=False)

    # ---- R1 : patients avec >= 4 transferts ------------------------------------------------------------
    per_pat = tr.groupBy("patient_id").agg(F.count("*").alias("n_transfers"), F.min("event_time").alias("first"),
                                           F.max("event_time").alias("last"),
                                           F.collect_list(F.concat_ws(">", "src", "dst")).alias("hops"))
    r1 = per_pat.filter(F.col("n_transfers") >= MIN_TRANSFERS_PER_PATIENT).orderBy(F.desc("n_transfers"))
    print(f"[R1] patients avec >= {MIN_TRANSFERS_PER_PATIENT} transferts :")
    r1.select("patient_id", "n_transfers", "first", "last").show(truncate=False)
    found["R1_chain_patients"] = {r["patient_id"] for r in r1.collect()}

    # ---- R2 : boucle A -> B -> A d'un même patient, hors « retour après avis au CHU » ------------------
    t1, t2 = tr.alias("t1"), tr.alias("t2")
    loops = (t1.join(t2, (F.col("t1.patient_id") == F.col("t2.patient_id")) & (F.col("t1.dst") == F.col("t2.src"))
                     & (F.col("t1.src") == F.col("t2.dst")) & (F.col("t1.event_time") < F.col("t2.event_time"))
                     & (F.unix_timestamp("t2.event_time") - F.unix_timestamp("t1.event_time") < LOOP_MAX_GAP_H * 3600))
             .select(F.col("t1.patient_id").alias("patient_id"), F.col("t1.src").alias("a"), F.col("t1.dst").alias("b"),
                     F.col("t1.src_type").alias("a_type"), F.col("t1.dst_type").alias("b_type"),
                     F.col("t1.event_time").alias("t_ab"), F.col("t2.event_time").alias("t_ba")))
    n_loops_all = loops.count()
    # Un retour vers l'établissement d'origine après passage au CHU est le circuit normal : on ne retient
    # que les boucles dont AUCUNE extrémité n'est un CHU.
    r2 = loops.filter("a_type != 'CHU' AND b_type != 'CHU'")
    print(f"[R2] boucles A->B->A : {n_loops_all} au total, dont {r2.count()} entre deux non-CHU (retenues)")
    r2.orderBy("t_ab").show(10, truncate=False)
    found["R2_loop_pair"] = {x for r in r2.collect() for x in (r["a"], r["b"])}
    # (étiquettes par paire d'établissements, pour juger la règle)
    found["R2_loop_pair_visits"] = {(r["a"], r["b"]) for r in r2.collect()}

    # ---- R3 : clinique/hôpital qui concentre une part anormale des transferts intra-groupe ---------------
    intra = tr.filter("src_group = dst_group")
    recv = intra.groupBy("dst", "dst_group", "dst_type").agg(F.count("*").alias("n_in"))
    tot = intra.groupBy("dst_group").agg(F.count("*").alias("n_group"))
    shares = (recv.join(tot, "dst_group").withColumn("share", F.round(F.col("n_in") / F.col("n_group"), 3))
              .join(fac.select(F.col("facility_id").alias("dst"), "name", "city"), "dst"))
    print("[R3] part des transferts intra-groupe reçus par établissement non-CHU (top 6) :")
    shares.filter("dst_type != 'CHU'").orderBy(F.desc("share")).select("dst_group", "dst", "name", "dst_type", "n_in", "n_group",
                                                                       "share").show(6, truncate=False)
    r3 = shares.filter(f"dst_type != 'CHU' AND share >= {HUB_SHARE_MIN} AND n_in >= {HUB_MIN_COUNT}")
    found["R3_hub"] = {r["dst"] for r in r3.collect()}

    # ---- R4 : transfert entre groupes vers un établissement qui n'est pas un CHU -------------------------
    r4 = (tr.filter("src_group != dst_group AND dst_type != 'CHU'")
          .groupBy("src", "dst", "src_type", "dst_type").agg(F.count("*").alias("n"), F.countDistinct("patient_id").alias("patients"))
          .orderBy(F.desc("n")))
    print("[R4] transferts inter-groupes vers un non-CHU, par couple :")
    r4.show(truncate=False)
    r4_rows = r4.collect()
    found["R4_cross_non_chu"] = {(r["src"], r["dst"]) for r in r4_rows}

    # Les transferts inter-groupes non-CHU qui sont un RETOUR à l'établissement d'origine (le patient en venait
    # juste) sont les faux positifs naturels de R4 : on les quantifie.
    prev = (tr.alias("p").join(tr.alias("c"), (F.col("p.patient_id") == F.col("c.patient_id")) & (F.col("p.dst") == F.col("c.src"))
                               & (F.col("p.src") == F.col("c.dst")) & (F.col("p.event_time") < F.col("c.event_time")))
            .select(F.col("c.visit_id").alias("visit_id")).distinct())
    r4_ret = (tr.filter("src_group != dst_group AND dst_type != 'CHU'").join(prev, "visit_id")).count()
    print(f"[R4] dont {r4_ret} transferts sont un retour vers l'établissement d'origine (cas légitime)")

    # ---- R5 : patient « nomade » : admissions spontanées dans >= 4 établissements distincts ----------------
    adm = e.filter("relationship = 'ADMITTED_AT'").select("patient_id", F.col("dst").alias("facility"), F.col("event_time").alias("t_adm"))
    induced = (adm.join(tr.select(F.col("patient_id").alias("tp"), F.col("dst").alias("tdst"), F.col("event_time").alias("t_tr")),
                        (F.col("patient_id") == F.col("tp")) & (F.col("facility") == F.col("tdst"))
                        & (F.col("t_adm") > F.col("t_tr"))
                        & (F.unix_timestamp("t_adm") - F.unix_timestamp("t_tr") <= TRANSFER_WINDOW_H * 3600), "left")
               .withColumn("induced", F.col("tp").isNotNull()))
    spont = (induced.filter("NOT induced").groupBy("patient_id")
             .agg(F.countDistinct("facility").alias("n_facilities"), F.count("*").alias("n_visits")))
    # Règle naïve (>= 4 établissements seuls) gardée pour comparaison : elle signale ~165 patients (précision 0,6 %).
    n_naive = spont.filter("n_facilities >= 4").count()
    r5 = (spont.filter((F.col("n_facilities") >= MIN_SPONTANEOUS_FACILITIES) & (F.col("n_visits") >= MIN_SPONTANEOUS_VISITS))
          .orderBy(F.desc("n_visits")))
    print(f"[R5] règle naïve (>= 4 établissements) : {n_naive} patients ; règle retenue (>= {MIN_SPONTANEOUS_FACILITIES} établissements ET >= {MIN_SPONTANEOUS_VISITS} passages) :")
    print(f"[R5] patients avec admissions spontanées dans >= {MIN_SPONTANEOUS_FACILITIES} établissements :")
    r5.show(truncate=False)
    found["R5_nomad_patient"] = {r["patient_id"] for r in r5.collect()}
    dist = spont.groupBy("n_facilities").count().orderBy("n_facilities")
    dist.show()

    # ---- évaluation des règles ---------------------------------------------------------------------------
    evals = {
        "R1_chain_patients": prf(found["R1_chain_patients"], truth["R1_chain_patients"]),
        "R2_loop_pair": prf(found["R2_loop_pair"], truth["R2_loop_pair"]),
        "R3_hub": prf(found["R3_hub"], truth["R3_hub"]),
        "R4_cross_non_chu": prf(found["R4_cross_non_chu"], truth["R4_cross_non_chu"]),
        "R5_nomad_patient": prf(found["R5_nomad_patient"], truth["R5_nomad_patient"]),
    }
    print("\n=== Évaluation des règles contre les scénarios cachés du générateur ===")
    for k, ev in evals.items():
        print(f"{k:<20} signalés={ev['flagged']:>2} attendus={ev['truth']} VP={ev['true_positives']} "
              f"précision={ev['precision']} rappel={ev['recall']} faux positifs={ev['false_positives']} manqués={ev['missed']}")
    print(f"R6 données : {len(found['R6_data_quality'])} transferts incohérents ({', '.join(sorted({r for _, r in found['R6_data_quality']}))})")

    # ---- restitution : liste motivée des cas inhabituels, par groupe ---------------------------------------
    grp_of = {r["facility_id"]: r["hospital_group"] for r in fac.collect()}
    pgrp = {r["id"]: r["hospital_group"] for r in v.filter("type = 'PATIENT'").select("id", "hospital_group").collect()}
    cases = []
    for r in r1.collect():
        cases.append((pgrp.get(r["patient_id"]), "R1_CHAINE_TRANSFERTS", r["patient_id"],
                      f"{r['n_transfers']} transferts (seuil {MIN_TRANSFERS_PER_PATIENT}) du {r['first']} au {r['last']}"))
    for r in r2.collect():
        cases.append((grp_of[r["a"]], "R2_BOUCLE_NON_CHU", r["patient_id"],
                      f"{r['a']}->{r['b']}->{r['a']} ({r['a_type']}/{r['b_type']}) en < {LOOP_MAX_GAP_H} h"))
    for r in r3.collect():
        cases.append((r["dst_group"], "R3_ETABLISSEMENT_AIMANT", r["dst"],
                      f"{r['name']} ({r['dst_type']}) reçoit {r['n_in']}/{r['n_group']} transferts du groupe = {r['share']:.0%}"))
    for r in r4_rows:
        cases.append((grp_of[r["src"]], "R4_INTERGROUPE_NON_CHU", f"{r['src']}->{r['dst']}",
                      f"{r['n']} transferts vers un {r['dst_type']} d'un autre groupe ({r['patients']} patients)"))
    for r in r5.collect():
        cases.append((pgrp.get(r["patient_id"]), "R5_ADMISSIONS_MULTIPLES", r["patient_id"],
                      f"{r['n_facilities']} établissements distincts sans transfert préalable ({r['n_visits']} passages)"))
    for vid, reason in sorted(found["R6_data_quality"]):
        row = [x for x in dq_rows if x["visit_id"] == vid][0]
        cases.append((grp_of.get(row["src"]), "R6_INCOHERENCE_DONNEES", vid, f"{reason} : {row['src']}->{row['dst']}"))
    cdf = spark.createDataFrame(cases, ["hospital_group", "rule", "subject", "motivation"])
    cdf.write.mode("overwrite").partitionBy("hospital_group").parquet(base + "/anomalies")
    cdf.groupBy("hospital_group", "rule").count().orderBy("hospital_group", "rule").show(30, truncate=False)

    save_json("part6_anomalies_results.json", {
        "thresholds": {"MIN_TRANSFERS_PER_PATIENT": MIN_TRANSFERS_PER_PATIENT, "HUB_SHARE_MIN": HUB_SHARE_MIN,
                       "HUB_MIN_COUNT": HUB_MIN_COUNT, "MIN_SPONTANEOUS_FACILITIES": MIN_SPONTANEOUS_FACILITIES, "MIN_SPONTANEOUS_VISITS": MIN_SPONTANEOUS_VISITS, "R5_naive_flagged": n_naive,
                       "LOOP_MAX_GAP_H": LOOP_MAX_GAP_H, "TRANSFER_WINDOW_H": TRANSFER_WINDOW_H},
        "evaluation": evals, "loops_total": n_loops_all, "loops_non_chu": r2.count(),
        "r4_return_cases": r4_ret, "r6": sorted(found["R6_data_quality"]),
        "cases": [list(map(str, c)) for c in cases]})
    spark.stop()


if __name__ == "__main__":
    main()
