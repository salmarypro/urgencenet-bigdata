"""Test de non-régression SANS Kafka ni Delta : rejoue l'historique (ordre d'arrivée) par fichiers de 1000 lignes,
fait tourner le VRAI code de pipeline.py (dédoublonnage + watermark, enrichissement, Silver, KPI Gold) et le
compare à une simulation indépendante en pandas.

    source scripts/local_env.sh && python tests/replay_test.py
"""
import glob
import json
import os
import shutil
import subprocess
import sys
import time

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHUNK = 1000
WM_MIN = 10


def split_history(src, dst):
    shutil.rmtree(dst, ignore_errors=True)
    os.makedirs(dst)
    with open(src, encoding="utf-8") as f:
        lines = f.readlines()
    t0 = time.time() - 10_000
    for i in range(0, len(lines), CHUNK):
        path = os.path.join(dst, f"chunk_{i // CHUNK:04d}.jsonl")
        with open(path, "w", encoding="utf-8") as g:
            g.writelines(lines[i:i + CHUNK])
        # La source fichiers de Spark ordonne par date de modification : on espace les dates pour garantir
        # l'ordre d'arrivée (sinon un fichier traité "trop tard" serait entièrement écarté par le watermark).
        os.utime(path, (t0 + 5 * (i // CHUNK), t0 + 5 * (i // CHUNK)))
    return len(lines)


def expected(src):
    """Référence indépendante : nombre d'événements distincts (visit_id, status) de l'historique brut."""
    df = pd.read_json(src, lines=True, dtype=False)
    return len(df), len(df.drop_duplicates(["visit_id", "status"])), \
        int(((df.status == "ARRIVED") & ~df.duplicated(["visit_id", "status"])).sum()), \
        int(((df.status == "CARE_STARTED") & ~df.duplicated(["visit_id", "status"])).sum())


def main():
    src = os.path.join(ROOT, "data", "urgences_history.jsonl")
    inp = "/tmp/replay_in"
    n = split_history(src, inp)
    lake = os.path.join(ROOT, "lake_test")
    shutil.rmtree(lake, ignore_errors=True)
    env = dict(os.environ, LAKE_BASE="file://" + lake, DELTA="0")
    cmd = [sys.executable, os.path.join(ROOT, "src/part5_production/pipeline.py"), "--source", "files",
           "--input-dir", "file://" + inp, "--available-now", "--gold-sink", "parquet-append",
           "--queries", "silver,gold,sliding,session"]
    r = subprocess.run(cmd, env=env, capture_output=True, text=True)
    open(os.path.join(ROOT, "outputs", "part5_replay_console.log"), "w").write(r.stdout + "\n" + r.stderr[-4000:])
    if r.returncode != 0:
        print(r.stderr[-3000:])
        raise SystemExit("pipeline en échec")

    silver = pd.concat([pd.read_parquet(p).assign(city=os.path.basename(os.path.dirname(os.path.dirname(p))).split("=")[1])
                        for p in glob.glob(lake + "/silver/urgences_clean/city=*/event_date=*/*.parquet")])
    n_raw, exp_distinct, exp_arr, exp_care = expected(src)
    n_rows, n_keys = len(silver), len(silver.drop_duplicates(["visit_id", "status"]))
    s_arr, s_care = int((silver.status == "ARRIVED").sum()), int((silver.status == "CARE_STARTED").sum())
    print(f"événements rejoués (bruts)     : {n_raw}")
    print(f"Silver : lignes = {n_rows}, clés (visit_id,status) distinctes = {n_keys}  -> doublons restants : {n_rows - n_keys}")
    print(f"référence pandas (distincts)   : {exp_distinct}  -> événements perdus dans Silver : {exp_distinct - n_rows}")
    print(f"colonnes enrichies             : {sorted(set(silver.columns) & {'facility_type', 'hospital_group', 'wait_band', 'name'})}")
    print("wait_band :", silver["wait_band"].value_counts(dropna=True).to_dict())
    gold = pd.concat([pd.read_parquet(p) for p in glob.glob(lake + "/gold/kpi_facility_10min/*.parquet")])
    g_arr, g_care = int(gold["n_arrivals"].sum()), int(gold["n_care_started"].sum())
    print(f"Gold tumbling : {len(gold)} lignes (fenêtre x établissement)")
    print(f"  ARRIVED      Silver={s_arr}  Gold={g_arr}  écartés par le watermark Gold={s_arr - g_arr} ({100 * (s_arr - g_arr) / s_arr:.2f} %)")
    print(f"  CARE_STARTED Silver={s_care}  Gold={g_care}  écartés par le watermark Gold={s_care - g_care} ({100 * (s_care - g_care) / s_care:.2f} %)")
    res = {"replayed": n_raw, "silver_rows": n_rows, "silver_distinct": n_keys, "expected_distinct": exp_distinct,
           "gold_rows": len(gold), "silver_arrived": s_arr, "silver_care": s_care, "gold_arrivals": g_arr, "gold_care": g_care}
    assert n_rows == n_keys, "doublons dans Silver"
    assert n_rows == exp_distinct, "événements perdus ou ajoutés dans Silver"
    assert 0 <= s_arr - g_arr <= 0.01 * s_arr and 0 <= s_care - g_care <= 0.01 * s_care
    print("OK : Silver = événements uniques de l'historique, sans doublon ; Gold cohérent avec Silver")
    json.dump(res, open(os.path.join(ROOT, "outputs", "part5_replay_results.json"), "w"), indent=2)


if __name__ == "__main__":
    main()
