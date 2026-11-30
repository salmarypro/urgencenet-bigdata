# UrgenceNet.ma — Projet Big Data 2 (EMSI 5IA)

Chaîne : `producer.py → Kafka → Spark Structured Streaming → MinIO (Bronze/Silver/Gold) → GraphX + GraphFrames`

## Démarrage
```bash
docker compose up -d --build          # Kafka (KRaft), Spark 1 master + 2 workers, MinIO, Jupyter (build : plusieurs minutes, télécharge les jars)
bash scripts/init_lake.sh             # bucket lake, arborescence, historique + référentiel en Bronze
python producer.py --mode file --n 50000 --output data/urgences_history.jsonl   # (déjà fourni dans data/)
```
UI : Spark Master http://localhost:8080 · API S3 MinIO http://localhost:9000 (minioadmin/minioadmin ; pas de console web dans l'image utilisée) · Jupyter http://localhost:8888 · Spark app http://localhost:4040.
Kafka : `localhost:9092` depuis l'hôte, `kafka:9092` depuis un conteneur. Toutes les commandes Spark se lancent avec `docker exec -it jupyter python3 /workspace/...`.
**Un seul job Spark à la fois** sur le cluster (4 cœurs) : arrêter la session précédente avant la suivante.

## Parties
| Partie | Commande |
|---|---|
| 1 | `python src/part1_cluster_check.py` |
| 2 | `python src/part2_rdd/rdd_batch.py` |
| 3 | `python src/part3_sql/sql_batch.py` (écrit `silver/urgences_history`, `outputs/part3_explain.txt`) |
| 4 | producteur : `python producer.py --mode kafka --rate 20` puis `python src/part4_streaming/stream_console.py` ; démo watermark : `src/part4_streaming/watermark_demo.py` |
| 5 | `DELTA=1 python src/part5_production/pipeline.py` (démo accélérée : producteur avec `--speed 10`) ; `gold_read.py` ; `scripts/offsets_proof.sh` ; `verify_exactly_once.py --label before/after` |
| 6 | `prepare_graph.py` → `bash scripts/run_graphx.sh` → `graphframes_analysis.py` → `anomalies.py` → `visualize.py` |

## Preuves à capturer (cluster Docker)
Master UI (2 Workers) · sortie de `mc ls --recursive local/lake/` · DAG/stages Parties 2 et 3 · `explain(True)` · console avec plusieurs micro-batchs · (`bash scripts/init_lake.sh` l'affiche) · `DESCRIBE HISTORY` · `kafka-consumer-groups.sh --describe` · avant/après redémarrage · Partie 6 (modèle, motif, GraphX, inter-groupes, comparaison des degrés, Parquet).

## Versions
Spark 3.5.3 · Scala 2.12.18 · Java 17 · Python 3.10 · Delta 3.2.1 · hadoop-aws 3.3.4 · GraphFrames 0.8.3-spark3.5-s_2.12 · Kafka 3.8.0.

## État de validation
- **Exécuté et vérifié en local (PySpark local[2])** : Parties 2, 3 ; logique des Parties 4-5 par rejeu de fichiers (`tests/replay_test.py` : 0 doublon, 0 perte) ; `prepare_graph.py`, GraphX (compilé et exécuté), `anomalies.py`, `visualize.py` (degrés GraphX = pandas).
- **Écrit mais NON exécuté** (jars Maven et Docker indisponibles dans l'environnement de développement) : `docker-compose.yml`/Dockerfile, lecture Kafka, sink Delta, `graphframes_analysis.py` (syntaxe vérifiée seulement), scripts d'offsets. À tester en premier : `docker compose up --build`.
- `scripts/profile_data.py` : profilage pandas indépendant (doublons, retards, wait_minutes erronés, scénarios cachés).
- Hors Docker : `source scripts/local_env.sh`.


## Jalon 1 (Parties 1 à 3) — exécution pas à pas

```bash
docker compose up -d --build          # Master UI : http://localhost:8080 (2 Workers)
bash scripts/init_lake.sh             # bucket lake + historique en Bronze (sous Windows : Git Bash avec MSYS_NO_PATHCONV=1)
docker exec -it jupyter python3 /workspace/src/part1_cluster_check.py
docker exec -it jupyter python3 /workspace/src/part2_rdd/rdd_batch.py
docker exec -it jupyter python3 /workspace/src/part3_sql/sql_batch.py
```

`KEEP_ALIVE=1` (`docker exec -it -e KEEP_ALIVE=1 ...`) garde l'application ouverte pour capturer la Spark UI (port 4040). Les sorties sont dans `outputs/`, le rapport dans `report/rapport_jalon1.pdf`, les captures dans `report/captures/`.
Versions : Spark 3.5.3 (Scala 2.12, Java 17, Python 3.10), Kafka 3.8.0 (KRaft), MinIO bitnamilegacy/minio, Delta 3.2.1, hadoop-aws 3.3.4.
