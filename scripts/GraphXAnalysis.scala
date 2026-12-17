import org.apache.spark.graphx.{Edge, Graph, VertexId, VertexRDD}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col

object GraphXAnalysis {
  def weightedPageRank(graph: Graph[String, Long], iterations: Int): VertexRDD[Double] = {
    val size = graph.numVertices.toDouble
    val outgoing = graph.aggregateMessages[Long](ctx => ctx.sendToSrc(ctx.attr), _ + _)
    val transition = graph.outerJoinVertices(outgoing) { (_, _, weight) => weight.getOrElse(0L) }
      .mapTriplets(triplet => triplet.attr.toDouble / triplet.srcAttr)
      .cache()
    var ranks = transition.vertices.mapValues(_ => 1.0 / size).cache()
    for (_ <- 1 to iterations) {
      val dangling = transition.vertices.innerJoin(ranks) { (_, weight, rank) =>
        if (weight == 0L) rank else 0.0
      }.map(_._2).sum()
      val messages = transition.outerJoinVertices(ranks) { (_, _, value) => value.getOrElse(0.0) }
        .aggregateMessages[Double](ctx => ctx.sendToDst(ctx.srcAttr * ctx.attr), _ + _)
      val next = ranks.leftJoin(messages) { (_, _, incoming) =>
        (0.15 + 0.85 * dangling) / size + 0.85 * incoming.getOrElse(0.0)
      }.cache()
      next.count()
      ranks.unpersist(false)
      ranks = next
    }
    transition.unpersist(false)
    ranks
  }

  def main(args: Array[String]): Unit = {
    val root = args.headOption.getOrElse("s3a://lake/gold/graph_analysis").stripSuffix("/")
    val iterations = args.lift(1).map(_.toInt).getOrElse(20)
    require(iterations > 0, "Le PageRank requiert au moins une itération")
    val builder = SparkSession.builder().appName("UrgenceNet-06-GraphX")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
    if (root.startsWith("s3a://")) {
      builder.config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", sys.env("MINIO_ROOT_USER"))
        .config("spark.hadoop.fs.s3a.secret.key", sys.env("MINIO_ROOT_PASSWORD"))
    }
    val spark = builder.getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    try {
      val facilities = spark.read.parquet(s"$root/vertices").where(col("vertex_type") === "FACILITY").cache()
      val weights = spark.read.parquet(s"$root/weighted_edges").cache()
      val groups = facilities.select("hospital_group").distinct().as[String].collect().sorted
      val result = groups.map { group =>
        val nodes = facilities.where(col("hospital_group") === group)
          .select("vertex_id", "id").as[(Long, String)]
        val ids = nodes.collect().map { case (numeric, id) => id -> numeric }.toMap
        val vertexRDD: RDD[(VertexId, String)] = nodes.rdd
        val edgeRDD = weights.where(col("hospital_group") === group).select("src", "dst", "weight")
          .as[(String, String, Long)].rdd.map { case (src, dst, weight) => Edge(ids(src), ids(dst), weight) }
        val graph = Graph(vertexRDD, edgeRDD, "").cache()
        graph.vertices.count()
        graph.edges.count()
        val started = System.nanoTime()
        val degrees = graph.degrees.collectAsMap()
        val incoming = graph.inDegrees.collectAsMap()
        val outgoing = graph.outDegrees.collectAsMap()
        val elapsed = (System.nanoTime() - started) / 1e9
        val components = graph.connectedComponents().vertices.collectAsMap()
        val rank = weightedPageRank(graph, iterations)
        val ranks = rank.collectAsMap()
        rank.unpersist(false)
        graph.unpersist(false)
        println(f"GraphX $group degrés en $elapsed%.3f s")
        ids.toSeq.sortBy(_._1).map { case (id, numeric) =>
          (group, id, degrees.getOrElse(numeric, 0), incoming.getOrElse(numeric, 0),
            outgoing.getOrElse(numeric, 0), components(numeric), ranks(numeric), elapsed)
        }
      }.flatten
      val output = result.toSeq.toDF("hospital_group", "id", "degree", "inDegree", "outDegree", "component", "pagerank", "degree_seconds")
      output.write.mode("overwrite").partitionBy("hospital_group").parquet(s"$root/graphx_metrics")
      output.orderBy(col("hospital_group"), col("pagerank").desc).show(40, truncate = false)
    } finally {
      spark.stop()
    }
  }
}
