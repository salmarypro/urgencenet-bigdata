"""Partie 6 / étape 7 - Visualisation d'un sous-graphe (NetworkX + Matplotlib) et contrôle indépendant des degrés (pandas).

    python src/part6_graph/visualize.py [GHT-Nord]
Lit les Parquet du lake (lake_local/ hors Docker, sinon exporter avec mc cp). Écrit report/figures/graph_<groupe>.png.
"""
import glob, os, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
import pandas as pd

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
BASE = os.getenv("GRAPH_DIR", os.path.join(ROOT, "lake_local", "gold", "graph_analysis"))
grp = sys.argv[1] if len(sys.argv) > 1 else "GHT-Nord"

def rd(p):
    out = []
    for f in glob.glob(f"{BASE}/{p}/**/*.parquet", recursive=True):
        d = pd.read_parquet(f)
        for part in f.split(os.sep):                    # colonne de partition reconstituée depuis le chemin
            if part.startswith("hospital_group="):
                d["hospital_group"] = part.split("=", 1)[1]
        out.append(d)
    return pd.concat(out)

m, e = rd("graphx_metrics"), rd("graph_input/edges")
tr = e[(e.relationship == "TRANSFERRED_TO") & (e.src_group == e.dst_group)]
w = tr.groupby(["src", "dst"]).size().rename("w").reset_index()
# contrôle indépendant : degrés recalculés en pandas == degrés GraphX
chk = m.set_index("facility_id")
ind = w.groupby("dst").size(); outd = w.groupby("src").size()
bad = [f for f in chk.index if chk.in_degree[f] != ind.get(f, 0) or chk.out_degree[f] != outd.get(f, 0)]
print(f"contrôle pandas vs GraphX (degrés distincts) : {len(chk)} établissements, {len(bad)} écarts {bad}")
iw = w.groupby("dst").w.sum(); ow = w.groupby("src").w.sum()
badw = [f for f in chk.index if abs(chk.in_weight[f] - iw.get(f, 0)) > 1e-9 or abs(chk.out_weight[f] - ow.get(f, 0)) > 1e-9]
print(f"contrôle pandas vs GraphX (degrés pondérés)  : {len(badw)} écarts")

mg = m[m.hospital_group == grp].set_index("facility_id")
G = nx.DiGraph()
G.add_nodes_from(mg.index)
for r in w.itertuples():
    if r.src in mg.index and r.dst in mg.index:
        G.add_edge(r.src, r.dst, w=r.w)
col = {"CHU": "#d62728", "HOPITAL_REGIONAL": "#ff7f0e", "CLINIQUE": "#1f77b4", "CENTRE_SANTE": "#2ca02c"}
pos = nx.spring_layout(G, seed=7, k=1.3, weight=None)
fig, ax = plt.subplots(figsize=(8, 6))
nx.draw_networkx_nodes(G, pos, node_size=[300 + 9000 * mg.pagerank_weighted[n] for n in G], node_color=[col[mg.facility_type[n]] for n in G], ax=ax)
nx.draw_networkx_edges(G, pos, width=[0.4 + 0.25 * d["w"] for *_, d in G.edges(data=True)], alpha=0.5, arrows=True, arrowsize=10,
                       connectionstyle="arc3,rad=0.1", ax=ax)
nx.draw_networkx_labels(G, pos, font_size=7, ax=ax)
ax.legend(handles=[plt.Line2D([], [], marker="o", ls="", color=c, label=k) for k, c in col.items()], loc="lower left", fontsize=8)
ax.set_title(f"{grp} : transferts intra-groupe (épaisseur = nb de transferts, taille = PageRank pondéré)", fontsize=9)
ax.axis("off")
out = os.path.join(ROOT, "report", "figures", f"graph_{grp}.png")
fig.savefig(out, dpi=150, bbox_inches="tight"); print("figure :", out)
