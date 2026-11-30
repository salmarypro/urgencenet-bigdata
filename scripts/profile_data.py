"""Profilage de l'historique (pandas) : sert de vérité terrain indépendante de Spark.

Usage : python scripts/profile_data.py data/urgences_history.jsonl data/facilities.json
Les chiffres produits ici sont comparés, dans le rapport, à ceux calculés par Spark.
"""
import sys
import json
import pandas as pd
import networkx as nx

hist, fac_path = sys.argv[1], sys.argv[2]
ev = pd.read_json(hist, lines=True, dtype=False)
fac = pd.read_json(fac_path, lines=True)
ev["event_time"] = pd.to_datetime(ev["event_time"], utc=True)
ftype = fac.set_index("facility_id")["type"].to_dict()
fgrp = fac.set_index("facility_id")["hospital_group"].to_dict()
fcity = fac.set_index("facility_id")["city"].to_dict()

print("== Volumes ==")
print("événements bruts :", len(ev), "| passages :", ev.visit_id.nunique())
dups = ev.duplicated(["visit_id", "status"], keep="first")
print("doublons (visit_id,status) :", int(dups.sum()), f"({dups.mean():.2%})")
clean = ev[~dups].copy()
print("après dédoublonnage :", len(clean))
print("doublons strictement identiques :", int(ev.duplicated(keep="first").sum()))
print(clean.status.value_counts().to_dict())

print("\n== Cohérence cycle de vie ==")
piv = clean.pivot(index="visit_id", columns="status", values="event_time")
print("visites sans TRIAGED :", int(piv.TRIAGED.isna().sum()),
      "| sans CARE_STARTED :", int(piv.CARE_STARTED.isna().sum()),
      "| sans issue (DISCHARGED/TRANSFERRED) :", int((piv.DISCHARGED.isna() & piv.TRANSFERRED.isna()).sum()))
lwbs = piv[piv.TRIAGED.notna() & piv.CARE_STARTED.isna()]
print("départs sans prise en charge (LWBS) :", len(lwbs))

print("\n== wait_minutes vs recalcul (ARRIVED -> CARE_STARTED) ==")
cs = clean[clean.status == "CARE_STARTED"].set_index("visit_id")
cs["recalc"] = ((cs.event_time - piv.ARRIVED.reindex(cs.index)).dt.total_seconds() // 60).astype(int)
cs["gap"] = cs.wait_minutes - cs.recalc
bad = cs[cs.gap != 0]
print("CARE_STARTED :", len(cs), "| incohérents :", len(bad))
print(bad[["wait_minutes", "recalc"]].head(8).to_string())
print("moyenne wait_minutes brute :", round(cs.wait_minutes.mean(), 2), "| recalculée :", round(cs.recalc.mean(), 2))
print("max wait brut :", cs.wait_minutes.max(), "| max recalc :", cs.recalc.max())

print("\n== Retards de réception ==")
print("(non observable dans le fichier : event_time = heure métier, l'ordre du fichier = ordre d'arrivée)")
inv = (ev.event_time.diff().dt.total_seconds() < 0)
mx = (ev.event_time.cummax() - ev.event_time).dt.total_seconds()
print("événements hors ordre :", int(inv.sum()), "| retard max (min) :", round(mx.max() / 60, 1),
      "| > 10 min :", int((mx > 600).sum()), "| > 15 min :", int((mx > 900).sum()))

print("\n== Transferts ==")
tr = clean[clean.status == "TRANSFERRED"].copy()
print("TRANSFERRED :", len(tr))
tr["self"] = tr.facility_id == tr.transfer_to
tr["unknown"] = ~tr.transfer_to.isin(fac.facility_id)
print("auto-transferts :", int(tr["self"].sum()), "| destination inconnue :", int(tr.unknown.sum()),
      sorted(tr[tr.unknown].transfer_to.unique()))
ok = tr[~tr["self"] & ~tr.unknown].copy()
ok["g_src"] = ok.facility_id.map(fgrp)
ok["g_dst"] = ok.transfer_to.map(fgrp)
ok["t_dst"] = ok.transfer_to.map(ftype)
x = ok[ok.g_src != ok.g_dst]
print("transferts inter-groupes :", len(x), "| vers un CHU :", int((x.t_dst == "CHU").sum()),
      "| vers NON-CHU (interdit) :", int((x.t_dst != "CHU").sum()))
print(x[x.t_dst != "CHU"][["visit_id", "patient_id", "facility_id", "transfer_to", "event_time"]].head(10).to_string())

print("\n== Patients à nombreux transferts ==")
npt = ok.groupby("patient_id").size().sort_values(ascending=False)
print("patients avec >=4 transferts :", int((npt >= 4).sum()), npt[npt >= 4].to_dict())
print("patients avec 3 transferts :", int((npt == 3).sum()))

print("\n== Boucles A->B->A (même patient) ==")
loops = []
for p, g in ok.sort_values("event_time").groupby("patient_id"):
    seq = list(zip(g.facility_id, g.transfer_to))
    for (a, b), (c, d) in zip(seq, seq[1:]):
        if a == d and b == c:
            loops.append((p, a, b))
print("boucles (patient, A, B) :", len(loops), "| paires :", sorted({tuple(sorted(l[1:])) for l in loops}))
print("patients concernés :", sorted({l[0] for l in loops}))

print("\n== Patients admis dans >=4 établissements ==")
arr = clean[clean.status == "ARRIVED"]
nf = arr.groupby("patient_id").facility_id.nunique().sort_values(ascending=False)
print(nf.head(8).to_dict())
print("patients >=4 établissements distincts :", int((nf >= 4).sum()))

print("\n== Graphe établissement -> établissement ==")
G = nx.DiGraph()
for a, b in zip(ok.facility_id, ok.transfer_to):
    G.add_edge(a, b, w=G.get_edge_data(a, b, {"w": 0})["w"] + 1)
ind = pd.Series(dict(G.in_degree(weight="w"))).sort_values(ascending=False)
outd = pd.Series(dict(G.out_degree(weight="w"))).sort_values(ascending=False)
print("noeuds :", G.number_of_nodes(), "| arêtes distinctes :", G.number_of_edges())
print("top in-degree pondéré :", {k: (int(v), ftype[k], fgrp[k]) for k, v in ind.head(6).items()})
print("top out-degree pondéré :", {k: (int(v), ftype[k]) for k, v in outd.head(5).items()})
for g in sorted(set(fgrp.values())):
    sub = ok[ok.g_dst == g]
    nonchu = sub[sub.t_dst != "CHU"]
    if len(nonchu):
        share = nonchu.groupby("transfer_to").size().sort_values(ascending=False)
        print(g, "part du 1er récepteur non-CHU :", f"{share.iloc[0] / len(sub):.1%}", share.index[0], ftype[share.index[0]])
