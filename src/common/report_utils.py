"""Petits utilitaires pour mesurer et documenter les expériences (temps, stages Spark UI, JSON de résultats)."""
import json
import os
import time
import urllib.request

OUTPUT_DIR = os.getenv("OUTPUT_DIR", "outputs")


def timed(label, fn, results=None, repeat=1):
    """Exécute fn(), affiche et enregistre le temps (meilleur de `repeat` passes)."""
    best, out = None, None
    for _ in range(repeat):
        t0 = time.perf_counter()
        out = fn()
        dt = time.perf_counter() - t0
        best = dt if best is None else min(best, dt)
    print(f"[temps] {label}: {best:.2f} s")
    if results is not None:
        results.setdefault("timings_s", {})[label] = round(best, 3)
    return out


def save_json(name, obj):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    path = os.path.join(OUTPUT_DIR, name)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    print(f"[sortie] {path}")
    return path


def ui_stages(spark, ui_host="localhost"):
    """Lit l'API REST de la Spark UI du driver : nombre de jobs / stages / tâches (preuve pour le rapport)."""
    sc = spark.sparkContext
    base = f"http://{ui_host}:{sc.uiWebUrl.rsplit(':', 1)[-1]}/api/v1/applications/{sc.applicationId}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        stages = json.load(opener.open(base + "/stages", timeout=10))
        jobs = json.load(opener.open(base + "/jobs", timeout=10))
    except Exception as exc:  # UI inaccessible : on n'interrompt pas l'expérience
        print(f"[ui] API Spark UI indisponible ({exc})")
        return None
    done = [s for s in stages if s["status"] == "COMPLETE"]
    info = {"jobs": len(jobs), "stages_complete": len(done), "stages_skipped": len([s for s in stages if s["status"] == "SKIPPED"]),
            "tasks": sum(s["numTasks"] for s in done),
            "shuffle_write_bytes": sum(s.get("shuffleWriteBytes", 0) for s in done),
            "shuffle_read_bytes": sum(s.get("shuffleReadBytes", 0) for s in done)}
    print(f"[ui] {info}")
    return info
