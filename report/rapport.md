---
title: "UrgenceNet.ma — Pipeline Big Data pour les urgences hospitalières"
subtitle: "Projet Écosystème Big Data 2 — 5ème année EMSI — 2026–2027"
---

**Binôme :** *(à compléter)*  **Dépôt Git :** *(lien à insérer)*

> **Lecture du rapport.** Les chiffres ci-dessous viennent d'une exécution de validation en `local[2]` sur l'historique de 50 000 événements (graine 42). Les cadres « Capture » sont à remplir avec les captures du cluster Docker (liste dans le README, section « Preuves à capturer »).

# 1. Partie 1 — Cluster et positionnement

**Déploiement.** `docker compose up -d --build` lance Kafka (KRaft, topic `urgences`, 3 partitions), Spark 3.5.3 (1 Master, 2 Workers de 2 cœurs), MinIO (bucket `lake`) et Jupyter/PySpark. Une image unique sert au Master, aux Workers et au driver : mêmes versions de Python et de jars partout.

**Rôles.** Le *driver* (conteneur Jupyter) exécute le programme PySpark, construit le DAG et planifie les tâches. Le *SparkContext* est son point d'entrée vers le cluster. Le *Cluster Manager* (Master standalone, `spark://spark-master:7077`) alloue les cœurs des deux Workers à l'application. Les *Executors*, lancés par les Workers, exécutent les tâches et gardent en mémoire les données mises en cache et les états du streaming.

**Deux limites de MapReduce corrigées par Spark.** (1) MapReduce écrit sur disque entre chaque étape : notre chaîne « filtrer → agréger par ville → moyenne » est un seul DAG en mémoire, avec un seul shuffle par agrégation. (2) MapReduce est limité au batch : Structured Streaming réutilise le même moteur et les mêmes DataFrames pour traiter le flux Kafka en micro-batchs.

> **Capture 1 :** Spark Master UI avec 2 Workers actifs. **Capture 2 :** console MinIO avec le bucket `lake`.

# 2. Partie 2 — SparkCore (RDD)

Chargement `sc.textFile` + `json.loads`, `filter` sur `CARE_STARTED`, `reduceByKey` et `aggregateByKey` (somme et effectif en un passage).

| Ville | Prises en charge (brut) | Attente moy. (min) | Prises en charge (dédoublonné) |
|---|---|---|---|
| Casablanca | 4 612 | 44,10 | 4 524 |
| Marrakech | 2 936 | 45,56 | 2 882 |
| Rabat | 2 642 | 47,45 | 2 585 |
| Tanger | 2 190 | 43,82 | 2 154 |

Passages par priorité (TRIAGED) : P1 = 450, P2 = 1 529, P3 = 4 446, P4 = 4 349, P5 = 1 977. Top 5 des établissements : F-015 (993), F-001 (827), F-032 (680), F-024 (552), F-012 (512).

**Transformations et actions.** `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey` et `mapValues` sont des transformations paresseuses : elles construisent le lineage sans rien exécuter. `count`, `collect` et `takeOrdered` sont des actions qui déclenchent un job.

**Shuffle.** `reduceByKey` regroupe les valeurs par clé : les données sont d'abord combinées dans chaque partition (combiner), écrites en fichiers de shuffle, puis lues par le stage suivant. Cela coupe le DAG en deux stages. Sur l'ensemble de l'exécution, la Spark UI indique 15 jobs, 27 stages terminés, environ 2,6 Mo écrits et 5,1 Mo lus en shuffle.

**Tolérance aux pannes.** Le lineage (`toDebugString`) décrit comment chaque partition dérive de la précédente. Si un Executor tombe, Spark recalcule seulement les partitions perdues à partir du fichier source, sans réplication des données.

**Constat.** 989 doublons (1,98 %) gonflent les comptages : on dédoublonne par `(visit_id, status)` avant toute interprétation.

> **Capture 3 :** DAG et stages dans la Spark UI (Partie 2).

# 3. Partie 3 — Spark SQL et DataFrames

Schémas `StructType` explicites, sans inférence. Les versions DataFrame et SQL donnent des résultats identiques (assertion dans le code). La jointure avec le référentiel donne les prises en charge et l'attente moyenne par type et par ville ; par exemple, le CHU de Casablanca a 827 prises en charge et 51,5 min d'attente, contre 28,8 min pour ses cliniques.

**Qualité des données.** Dédoublonnage `dropDuplicates(['visit_id','status'])` : 50 000 → 49 011 (989 doublons supprimés). L'auto-jointure `ARRIVED` × `CARE_STARTED` détecte **30 `wait_minutes` incohérents sur 12 145** (0,25 %). Ils suivent tous le motif « heures × 100 + minutes » (1 h 03 saisi 103, 3 h 21 saisi 321). Le Silver stocke la valeur recalculée et conserve `wait_minutes_raw`. La moyenne passe de 45,05 à 44,93 min : faible effet, mais des valeurs aberrantes de 300 min et plus disparaissent. Avec la correction, l'attente moyenne par ville devient : Casablanca 43,98, Marrakech 45,34, Rabat 47,26, Tanger 43,59.

**UDF.** Sur 1,24 M de lignes, `wait_band` en UDF Python prend 1,05 s contre 0,33 s avec `when/otherwise`. L'UDF est opaque pour Catalyst : chaque ligne est sérialisée vers un processus Python, sans optimisation possible. L'expression native est compilée dans le code JVM généré (Tungsten) et peut être poussée dans le plan.

**explain(True).** Le plan logique contient `Join` + `Filter` ; Catalyst pousse le filtre `status = CARE_STARTED` vers le scan (`PushedFilters`) et élague les colonnes (`ReadSchema` à 3 champs). Le référentiel de 40 lignes est inférieur au seuil de 10 Mo : **BroadcastHashJoin**. Avec `autoBroadcastJoinThreshold = -1`, on obtient un **SortMergeJoin**, qui ajoute deux `Exchange` et un tri.

**RDD, DataFrame, Dataset.** Pipeline complet « prises en charge + moyenne par ville » : 1,07 s en RDD contre 0,51 s en DataFrame (relecture du fichier incluse, mesure locale à 2 cœurs). Le RDD n'est pas optimisé (lambdas Python opaques, objets Python) ; le DataFrame profite de Catalyst et de Tungsten. Le Dataset typé n'existe qu'en Scala/Java : il ajoute la sécurité de typage à la compilation, avec l'optimiseur de Catalyst.

> **Captures 4-5 :** DAG/stages (Partie 3) et sortie de `explain(True)` (fichier `outputs/part3_explain.txt`).

# 4. Partie 4 — Structured Streaming depuis Kafka

Le flux est lu avec `readStream.format("kafka")`, puis `value` est converti avec `from_json` et le schéma de la Partie 3. Quatre requêtes tournent en parallèle, chacune avec son checkpoint : console brute (`append`), écriture JSON en Bronze avec la provenance Kafka (partition, offset), comptage par ville et priorité (`complete`), et fenêtre de 10 min avec watermark (`update`).

**Modèle.** Le flux est une *table infinie* : chaque micro-batch ajoute des lignes, et la requête met à jour un résultat incrémental. En `append`, seules les nouvelles lignes sont émises ; en `update`, les lignes modifiées ; en `complete`, le résultat entier (pas de purge d'état : adapté aux petites agrégations, comme ville × priorité). `trigger(processingTime=…)` déclenche un micro-batch à intervalle fixe (latence de l'ordre de la seconde) ; `trigger(continuous=…)` est expérimental, traite chaque enregistrement (≈ 1 ms), n'accepte que des opérations simples et ne garantit qu'*at-least-once*.

**Watermark de 10 minutes.** `watermark = max(event_time vu) − 10 min`. La démonstration déterministe `watermark_demo.py` envoie A (12:20) → watermark 12:10 ; B (12:05, 15 min de retard) < 12:10 est **ignoré** ; C (12:15, 5 min de retard) ≥ 12:10 est **accepté**. Le producteur génère 5 % de retards jusqu'à 15 min. Dans le rejeu de validation, le Gold perd 0,10 % des ARRIVED et 0,25 % des CARE_STARTED à cause du watermark.

> **Captures 6-7 :** console avec plusieurs micro-batchs ; fichiers JSON dans `bronze/urgences_raw/` ; log de la démo watermark.

# 5. Partie 5 — Pipeline de production

**Silver.** `withWatermark` + `dropDuplicatesWithinWatermark(["visit_id","status"])`, puis jointure stream-static avec `facilities` (diffusée) et `wait_band` sans UDF ; écriture Parquet partitionnée par `city` et `event_date`. Le dédoublonnage avec `dropDuplicates(['visit_id','status'])` seul ferait grossir l'état sans limite, car `event_time` ne fait pas partie de la clé ; la variante *WithinWatermark* (Spark 3.5) purge l'état, et les doublons du producteur arrivent au plus 90 s après l'original.

**Gold.** Trois requêtes lisent Silver en flux : fenêtre *tumbling* de 10 min par établissement (passages et attente moyenne) en **Delta** `gold/kpi_facility_10min` (`MERGE` idempotent sur `(facility_id, window_start)`) ; fenêtre *sliding* 10/5 min (taux de priorité 1-2) ; `session_window` de 5 min par `desk_id`. L'historique de la table s'obtient avec `DESCRIBE HISTORY`.

**Validation sans broker** (`tests/replay_test.py`, vrai code du pipeline, source fichiers) : 50 000 événements rejoués → Silver 49 011 lignes, 49 011 clés distinctes, **0 doublon et 0 perte** par rapport à la référence pandas ; Gold : 22 758 lignes fenêtre × établissement.

**Reprise et offsets.** `offsets_proof.sh` affiche les offsets du checkpoint (`checkpoints/silver_clean/offsets/N`), les fins de log Kafka et `kafka-consumer-groups.sh --describe`. Spark ne valide pas ses offsets dans Kafka : la source de vérité est le checkpoint, et le groupe Kafka de Spark n'affiche pas d'offset engagé. `verify_exactly_once.py` compare avant/après redémarrage : aucun offset dupliqué (pas de doublon), offsets contigus par partition (pas de perte), aucune clé dupliquée dans Silver.

**Exactly-once.** Elle repose sur trois éléments : une source rejouable (Kafka, offsets), un checkpoint (offsets planifiés avant le calcul, commit après), et un sink idempotent ou transactionnel (le log `_spark_metadata` du sink fichier ; les transactions Delta ; le `MERGE` du Gold). Le sink console n'écrit nulle part de manière durable ni ne déduplique un batch rejoué : il offre au mieux *at-least-once*.

> **Captures 8-10 :** `mc ls --recursive local/lake/` ; `DESCRIBE HISTORY` ; `kafka-consumer-groups.sh --describe` ; comptages avant/après redémarrage.

# 6. Partie 6 — GraphX et GraphFrames

**Modèle.** Sommets : `PATIENT` (`P-`), `FACILITY` (`F-`), `SERVICE` (`D-<GROUPE>-<SERVICE>`), avec `id`, `type` et `hospital_group` ; le préfixe exclut toute collision (vérifiée par assertion). Un service existe par groupe, pour que chaque sommet appartienne à une seule frontière d'analyse. Arêtes : `ADMITTED_AT`, `TREATED_IN`, `HAS_DEPARTMENT`, `TRANSFERRED_TO` (avec `visit_id`, `patient_id`, `event_time`). Total : 7 422 sommets (7 358 patients, 40 établissements, 24 services) et 25 387 arêtes.

**Contrôles.** 55 transferts inter-groupes, dont 45 vers un CHU. Sur les 10 vers un non-CHU, 8 viennent de F-026 vers F-013 ; les 2 autres (F-015→F-010 et F-015→F-014) sont des *retours à l'établissement d'origine* après un avis au CHU : cas légitime que la règle brute signale à tort. Cohérence : 3 auto-transferts et 4 destinations inconnues (F-042, F-045, F-046), écartés du graphe et rangés dans `dq_transfers`.

**GraphFrames (PySpark).** `find()` pour les chaînes A→B→C, les boucles A→B→A et les patients multi-établissements ; `inDegrees`/`outDegrees` ; `connectedComponents` par groupe (avec `setCheckpointDir`). **GraphX (Scala)** : `VertexId` Long par `zipWithIndex` sur les ids triés ; `degrees`, `connectedComponents` et PageRank *pondéré* par le nombre de transferts, par groupe (le PageRank intégré ignore les poids : version pondérée écrite avec `aggregateMessages`, comparée au PageRank standard). Les degrés GraphX ont été recalculés indépendamment en pandas : **0 écart**. Temps GraphX (local) : degrés 0,1-0,3 s, composantes 0,6-0,9 s, PageRank pondéré 2,9-6,9 s pour 20 itérations. API : GraphFrames travaille en DataFrames (Catalyst, motifs déclaratifs), GraphX en RDD Scala (algorithmes itératifs, `aggregateMessages`). Les centralités décrivent la structure du réseau : un CHU central est attendu, pas fautif.

![Sous-graphe GHT-Nord : taille = PageRank pondéré, épaisseur = nombre de transferts.](figures/graph_GHT-Nord.png){width=58%}

**Anomalies : règles, seuils et évaluation.** L'évaluation compare les règles aux scénarios cachés du générateur (graine 42), utilisés uniquement pour noter les règles.

| Règle (seuil) | Signalés | Réels | Commentaire |
|---|---|---|---|
| R1 ≥ 4 transferts par patient | 3 | 2 | P-17645 (4 transferts, mais deux aller-retour espacés) : faux positif ; une fenêtre temporelle sur la chaîne l'écarterait |
| R2 boucle A→B→A sans CHU (< 48 h) | 1 paire (F-005↔F-014) | 1 | 34 boucles au total, 24 sont des retours via un CHU (normaux) |
| R3 non-CHU recevant ≥ 25 % du groupe | 1 (F-027) | 1 | clinique de 60 lits sur-sollicitée |
| R4 inter-groupe vers non-CHU | 3 couples | 1 | 2 faux positifs = retours à l'origine |
| R5 ≥ 3 établissements et ≥ 8 passages spontanés | 2 | 1 | règle naïve (≥ 4 établissements) : 165 signalés ; P-05364 reste un gros consommateur légitime |
| R6 cohérence des données | 7 | 7 | 3 auto-transferts, 4 destinations inconnues |

Les trois groupes sont stockés séparément (`partitionBy hospital_group`) dans `gold/graph_analysis/`.

**Versions et lancement.** Spark 3.5.3, Scala 2.12.18, Java 17, `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (jar dans l'image ; sinon `--packages`), Delta 3.2.1, hadoop-aws 3.3.4. GraphX : `docker exec -it jupyter bash /workspace/scripts/run_graphx.sh` (compile avec le `scalac` de `$SPARK_HOME/jars`, puis `spark-submit`).

**Limites.** Sept jours de données synthétiques ; petits effectifs par groupe ; seuils fixés à la main ; vérité terrain issue du générateur (inexistante en réel) ; PageRank sensible aux sommets sans sortie.

> **Captures 11-14 :** modèle du graphe ; motif GraphFrames ; résultat GraphX ; contrôle inter-groupes et comparaison des degrés.
