// Partie 6 - GraphX (Scala) sur le cluster standalone (Master + 2 Workers).
// Lancement :
//   docker exec spark-master /opt/spark/bin/spark-shell --master spark://spark-master:7077 \
//     --executor-memory 512m --driver-memory 512m -i /opt/spark/graphx/PedaliGraphX.scala
import java.nio.file.{Files, Paths}
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

// Serializable : le code des lambdas est envoye du Driver vers les Executors des Workers
object PedaliGraphX extends Serializable {
  case class Station(id: String, city: String, zone: String, capacity: Int, inGF: Int, outGF: Int, prGF: Double)
  val lake = "/opt/spark/data/lake"

  def timed[T](name: String)(f: => T): (T, Double) = {
    val t = System.nanoTime; val r = f; val s = (System.nanoTime - t) / 1e9
    println(f"  $name%-22s $s%.2f s"); (r, s)
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    println(s"Spark ${spark.version} | master ${sc.master} | coeurs ${sc.defaultParallelism}")

    // Graph(verticesRDD, edgesRDD) avec un VertexId Long par station
    val verticesRDD: RDD[(VertexId, Station)] = spark.read.parquet(s"file://$lake/graph/vertices")
      .select($"vertex_id", $"id", $"city", $"zone_type", $"capacity", $"inDegree".cast("int"), $"outDegree".cast("int"), $"pagerank_gf")
      .rdd.map(r => (r.getLong(0), Station(r.getString(1), r.getString(2), r.getString(3), r.getInt(4), r.getInt(5), r.getInt(6), r.getDouble(7))))
    val edgesRDD: RDD[Edge[Long]] = spark.read.parquet(s"file://$lake/graph/edges")
      .select("src_id", "dst_id", "nb_trajets").rdd.map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2)))
    val graph = Graph(verticesRDD, edgesRDD).cache()
    println(s"Sommets ${graph.numVertices} | Aretes ${graph.numEdges}")

    println("Temps d'execution :")
    val (deg, _) = timed("degrees") { val d = graph.degrees.cache(); d.count(); d }
    val (pr, tPr) = timed("pageRank (20 iter.)") { val p = graph.staticPageRank(20, 0.15).vertices.cache(); p.count(); p }
    val (cc, _) = timed("connectedComponents") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }

    // Gare principale de chaque ville = la gare de plus grande capacite
    val gares = verticesRDD.filter(_._2.zone == "gare").map { case (v, s) => (s.city, (s.capacity, s.id, v)) }
      .reduceByKey((a, b) => if (a._1 > b._1 || (a._1 == b._1 && a._2 < b._2)) a else b).collect().sortBy(_._1)
    val (sp, _) = timed("ShortestPaths") { val p = ShortestPaths.run(graph, gares.map(_._2._3)).vertices.cache(); p.count(); p }

    val res = verticesRDD.leftOuterJoin(graph.inDegrees).leftOuterJoin(graph.outDegrees).leftOuterJoin(deg)
      .join(pr).join(cc).join(sp).map { case (v, ((((((s, i), o), d), p), c), dist)) =>
        val gare = gares.find(_._1 == s.city).get._2
        (v, s.id, s.city, s.zone, i.getOrElse(0), o.getOrElse(0), d.getOrElse(0), p, c, gare._2,
          dist.get(gare._3).map(_.toInt).getOrElse(-1), s.inGF, s.outGF, s.prGF)
      }.toDF("vertex_id", "id", "city", "zone_type", "in_degree", "out_degree", "degree", "pagerank", "composante",
        "gare_principale", "sauts_vers_gare", "in_gf", "out_gf", "pagerank_gf").cache()

    println("\nTop 10 PageRank (GraphX) :")
    res.select("id", "city", "zone_type", "degree", "pagerank").orderBy(desc("pagerank")).show(10, false)
    println("Composantes connexes :")
    val comp = res.groupBy("composante").agg(count("*").as("stations"), concat_ws(", ", collect_set("city")).as("villes")).orderBy(desc("stations"))
    comp.show(false)
    println("Plus courts chemins vers la gare principale (en nombre de trajets) :")
    val chemins = res.filter("sauts_vers_gare >= 0").groupBy("city", "gare_principale")
      .agg(round(avg("sauts_vers_gare"), 2).as("sauts_moyens"), max("sauts_vers_gare").as("sauts_max")).orderBy("city")
    chemins.show(false)

    println("Comparaison GraphX / GraphFrames :")
    val cmp = res.agg(max(abs($"in_degree" - $"in_gf")).as("ecart_max_in"), max(abs($"out_degree" - $"out_gf")).as("ecart_max_out"),
      max(abs($"pagerank" - $"pagerank_gf")).as("ecart_max_pagerank"))
    cmp.show(false)

    res.coalesce(1).write.mode("overwrite").partitionBy("city").parquet(s"file://$lake/gold/graphx_metrics")

    // Resume pour le tableau de bord
    val top = res.select("id", "city", "zone_type", "degree", "pagerank").orderBy(desc("pagerank")).limit(10).toJSON.collect().mkString("[", ",", "]")
    val json = s"""{"top":$top,"composantes":${comp.toJSON.collect().mkString("[", ",", "]")},""" +
      s""""chemins":${chemins.toJSON.collect().mkString("[", ",", "]")},"comparaison":${cmp.toJSON.first()},""" +
      s""""t_pagerank":${math.round(tPr * 10) / 10.0},"master":"${sc.master}","coeurs":${sc.defaultParallelism}}"""
    Files.write(Paths.get(s"$lake/live/graphx.json"), json.getBytes("UTF-8"))
    println("GraphX termine.")
  }
}

try { PedaliGraphX.run(spark) } catch { case e: Throwable => e.printStackTrace(); System.exit(1) }
System.exit(0)
