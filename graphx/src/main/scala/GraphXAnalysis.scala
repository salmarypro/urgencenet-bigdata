import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Partie 6 - Analyse GraphX (API Scala / RDD) du réseau de transferts UrgenceNet.ma.
 *
 * Entrées  : <lake>/gold/graph_analysis/graph_input/{vertices,edges}  (Parquet, écrits par prepare_graph.py)
 * Sorties  : <lake>/gold/graph_analysis/graphx_metrics    (par établissement, partitionné par hospital_group)
 *            <lake>/gold/graph_analysis/graphx_intergroup (transferts entre groupes)
 *            <lake>/gold/graph_analysis/graphx_idmap      (id texte -> VertexId Long)
 *            <lake>/gold/graph_analysis/graphx_run_info   (temps d'exécution)
 *
 * Lancement : voir scripts/run_graphx.sh
 */
object GraphXAnalysis {

  type VAttr = (String, String, String, String) // (id, type, hospital_group, facility_type)

  /** PageRank PONDÉRÉ par le nombre de transferts (le PageRank intégré de GraphX ignore les poids). */
  def weightedPageRank(g: Graph[VAttr, Double], numIter: Int, resetProb: Double = 0.15): Graph[Double, Double] = {
    val n = g.numVertices.toDouble
    val outW: VertexRDD[Double] = g.aggregateMessages[Double](t => t.sendToSrc(t.attr), _ + _, TripletFields.EdgeOnly)
    var gr: Graph[(Double, Double), Double] = g.outerJoinVertices(outW)((_, _, w) => (1.0 / n, w.getOrElse(0.0)))
    var i = 0
    while (i < numIter) {
      val contrib: VertexRDD[Double] = gr.aggregateMessages[Double](
        t => if (t.srcAttr._2 > 0.0) t.sendToDst(t.srcAttr._1 * t.attr / t.srcAttr._2), _ + _)
      gr = gr.outerJoinVertices(contrib)((_, a, c) => (resetProb / n + (1.0 - resetProb) * c.getOrElse(0.0), a._2)).cache()
      gr.vertices.count()
      // Lignée : chaque itération dépend de la précédente. On NE dé-persiste PAS le graphe précédent (mesuré : le
      // temps par itération explose, car la lignée est alors recalculée) ; on la tronque par un checkpoint régulier.
      if (i % 5 == 4) { gr.checkpoint(); gr.vertices.count(); gr.edges.count() }
      i += 1
    }
    val total = gr.vertices.map(_._2._1).sum()                // les sommets sans sortie perdent de la masse : on renormalise
    gr.mapVertices((_, a) => a._1 / total)
  }

  def timed[T](label: String, info: scala.collection.mutable.LinkedHashMap[String, Double])(f: => T): T = {
    val t0 = System.nanoTime()
    val r = f
    val s = (System.nanoTime() - t0) / 1e9
    info(label) = s
    println(f"[temps GraphX] $label%-40s $s%.2f s")
    r
  }

  def main(args: Array[String]): Unit = {
    val lake = if (args.nonEmpty) args(0) else sys.env.getOrElse("LAKE_BASE", "s3a://lake")
    val spark = SparkSession.builder.appName("UrgenceNet-Part6-GraphX").getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    val base = s"$lake/gold/graph_analysis"
    spark.sparkContext.setCheckpointDir(s"$lake/checkpoints/graphx")   // lignée des algorithmes itératifs
    val info = scala.collection.mutable.LinkedHashMap[String, Double]()

    val vdf = spark.read.parquet(s"$base/graph_input/vertices")
    val edf = spark.read.parquet(s"$base/graph_input/edges")

    // ---- 1. VertexId numérique unique (Long) pour chaque sommet ------------------------------------
    val idDf: DataFrame = vdf.select("id").distinct().orderBy("id").rdd.map(_.getString(0)).zipWithIndex()
      .toDF("id", "vid").cache()
    idDf.write.mode("overwrite").parquet(s"$base/graphx_idmap")
    println(s"sommets : ${idDf.count()}")

    // ---- 2. Graphe complet : patients, établissements, services ------------------------------------
    val vertices: RDD[(VertexId, VAttr)] = vdf.join(idDf, "id")
      .select("vid", "id", "type", "hospital_group", "facility_type").rdd
      .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3), r.getString(4))))
    val sId = idDf.withColumnRenamed("id", "src").withColumnRenamed("vid", "svid")
    val dId = idDf.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dvid")
    val edgesDf = edf.join(sId, "src").join(dId, "dst")
    val edges: RDD[Edge[String]] = edgesDf.select("svid", "dvid", "relationship").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))
    val full: Graph[VAttr, String] = Graph(vertices, edges).cache()
    println(s"graphe complet : ${full.numVertices} sommets, ${full.numEdges} arêtes")

    val fullDeg = timed("degrees (graphe complet)", info) {
      full.degrees.join(full.vertices).map { case (vid, (d, a)) => (a._1, a._2, a._3, d) }.collect()
    }
    fullDeg.groupBy(_._2).foreach { case (t, xs) =>
      println(f"  type $t%-9s : ${xs.length}%5d sommets, degré moyen ${xs.map(_._4).sum.toDouble / xs.length}%.2f, max ${xs.map(_._4).max}")
    }

    // ---- 3. Contrôle des transferts entre groupes (triplets du graphe complet) ----------------------
    val cross = full.triplets.filter(t => t.attr == "TRANSFERRED_TO" && t.srcAttr._3 != t.dstAttr._3)
      .map(t => (t.srcAttr._3, t.dstAttr._3, t.dstAttr._4)).countByValue().toSeq
    val interDf = cross.map { case ((sg, dg, dt), n) => (sg, dg, dt, n) }.toDF("src_group", "dst_group", "dst_type", "n")
    interDf.write.mode("overwrite").parquet(s"$base/graphx_intergroup")
    println("transferts inter-groupes (GraphX) :")
    interDf.orderBy("src_group", "dst_group").show(false)
    val nCross = cross.map(_._2).sum
    val nNonChu = cross.filter(_._1._3 != "CHU").map(_._2).sum
    println(s"  total = $nCross dont vers un non-CHU = $nNonChu")

    // ---- 4. Graphe pondéré établissement -> établissement, un sous-graphe par groupe -----------------
    val facEdges = edf.filter($"relationship" === "TRANSFERRED_TO")
      .groupBy("src", "dst", "src_group", "dst_group").agg(count(lit(1)).as("w"))
    val groups = vdf.filter($"type" === "FACILITY").select("hospital_group").distinct().collect().map(_.getString(0)).sorted
    val idLookup = idDf.rdd.map(r => (r.getLong(1), r.getString(0))).collectAsMap()
    val rows = scala.collection.mutable.ArrayBuffer[(String, String, String, Long, Long, Long, Double, Double, String, Double, Double)]()

    for (grp <- groups) {
      // sous-graphe minuscule (≤ 16 sommets) : 2 partitions suffisent, et limitent le coût de planification
      // de chaque itération de PageRank (un job par superstep)
      val v = full.vertices.filter { case (_, a) => a._2 == "FACILITY" && a._3 == grp }.repartition(2)
      val e = facEdges.filter($"src_group" === grp && $"dst_group" === grp)
        .join(sId, "src").join(dId, "dst").select("svid", "dvid", "w").rdd
        .map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2).toDouble)).repartition(2)
      val sub: Graph[VAttr, Double] = Graph(v, e).cache()
      println(s"\n=== $grp : ${sub.numVertices} établissements, ${sub.numEdges} liens orientés distincts ===")

      val inDeg = timed(s"$grp inDegrees/outDegrees", info) { (sub.inDegrees.collectAsMap(), sub.outDegrees.collectAsMap()) }
      val inW = sub.aggregateMessages[Double](t => t.sendToDst(t.attr), _ + _, TripletFields.EdgeOnly).collectAsMap()
      val outW = sub.aggregateMessages[Double](t => t.sendToSrc(t.attr), _ + _, TripletFields.EdgeOnly).collectAsMap()
      val cc = timed(s"$grp connectedComponents", info) { sub.connectedComponents().vertices.collectAsMap() }
      val pr = timed(s"$grp pageRank pondéré (20 it.)", info) { weightedPageRank(sub, 20).vertices.collectAsMap() }
      val prStd = timed(s"$grp pageRank GraphX standard (20 it.)", info) {
        sub.staticPageRank(20).vertices.collectAsMap()
      }
      val totStd = prStd.values.sum
      val compRep = cc.groupBy(_._2).map { case (label, xs) => label -> xs.keys.map(idLookup).min }

      sub.vertices.collect().foreach { case (vid, a) =>
        rows += ((grp, a._1, a._4, inDeg._1.getOrElse(vid, 0).toLong, inDeg._2.getOrElse(vid, 0).toLong,
          0L, inW.getOrElse(vid, 0.0), outW.getOrElse(vid, 0.0), compRep(cc(vid)), pr(vid), prStd(vid) / totStd))
      }
      sub.unpersist(false)
    }

    val metrics = rows.map { case (g, id, ft, di, dout, _, wi, wo, comp, pr, prs) =>
      (g, id, ft, di, dout, di + dout, wi, wo, comp, pr, prs)
    }.toDF("hospital_group", "facility_id", "facility_type", "in_degree", "out_degree", "degree",
      "in_weight", "out_weight", "component", "pagerank_weighted", "pagerank_standard")
    metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(s"$base/graphx_metrics")

    println("\n=== Top 5 par PageRank pondéré, pour chaque groupe ===")
    metrics.withColumn("rk", row_number().over(org.apache.spark.sql.expressions.Window
        .partitionBy("hospital_group").orderBy(desc("pagerank_weighted"))))
      .filter($"rk" <= 5).select("hospital_group", "facility_id", "facility_type", "in_degree", "out_degree",
        "in_weight", "out_weight", "component", "pagerank_weighted").orderBy($"hospital_group", $"rk").show(30, false)

    info.toSeq.toDF("operation", "seconds").write.mode("overwrite").parquet(s"$base/graphx_run_info")
    spark.stop()
  }
}
