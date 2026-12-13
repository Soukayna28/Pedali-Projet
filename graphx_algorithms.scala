import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.sql.functions._
import spark.implicits._

// ==========================================
// 1. PAGERANK
// ==========================================

val prStart = System.nanoTime()

// PageRank avec 10 iterations et resetProbability = 0.15
val pageRankGraph = graph.staticPageRank(10, 0.15)

val pageRankGX = (
  pageRankGraph.vertices
    .toDF("vertexId", "pagerank")
    .join(vertexMapping, Seq("vertexId"))
    .join(
      verticesDF.select("id", "city", "name", "zone_type"),
      Seq("id")
    )
    .select("id", "city", "name", "zone_type", "pagerank")
    .cache()
)

val prCount = pageRankGX.count()
val prTime = (System.nanoTime() - prStart) / 1e9

println("\n===== GRAPHX : PAGERANK =====")

pageRankGX.orderBy(desc("pagerank")).show(10, false)

println("Nombre de stations analysees : " + prCount)
println("Temps PageRank : " + prTime + " s")

pageRankGX.write.mode("overwrite").parquet("s3a://lake/silver/graph/graphx_pagerank/")

// ==========================================
// 2. CONNECTED COMPONENTS
// ==========================================

val ccStart = System.nanoTime()

val componentsGraph = graph.connectedComponents()

val componentsGX = (
  componentsGraph.vertices
    .toDF("vertexId", "component")
    .join(vertexMapping, Seq("vertexId"))
    .join(verticesDF.select("id", "city"), Seq("id"))
    .select("id", "city", "component")
    .cache()
)

val ccCount = componentsGX.count()
val ccTime = (System.nanoTime() - ccStart) / 1e9

println("\n===== GRAPHX : CONNECTED COMPONENTS =====")

println("Nombre de composantes connexes : " +
  componentsGX.select("component").distinct().count())

componentsGX.groupBy("component", "city").count().orderBy("component", "city").show(20, false)

println("Temps Connected Components : " + ccTime + " s")

componentsGX.write.mode("overwrite").parquet("s3a://lake/silver/graph/graphx_components/")

// ==========================================
// 3. SHORTEST PATHS
// ==========================================

// Deux stations de reference :
// Gare principale de Casablanca et de Rabat

val referenceStations = Seq("S-CAS-001", "S-RAB-001")

val landmarksDF = (
  vertexMapping
    .filter(col("id").isin(referenceStations: _*))
    .cache()
)

val landmarks = landmarksDF.select("vertexId").as[Long].collect().toSeq

require(landmarks.size == 2, "Stations de reference introuvables")

println("\n===== STATIONS DE REFERENCE =====")

verticesDF.filter(col("id").isin(referenceStations: _*)).select("id", "name", "city", "zone_type").show(false)

val spStart = System.nanoTime()

val shortestGraph = ShortestPaths.run(graph, landmarks)

val shortestGX = (
  shortestGraph.vertices
    .flatMap { case (vertexId, distances) =>
      distances.toSeq.map { case (landmarkId, distance) =>
        (vertexId, landmarkId, distance)
      }
    }
    .toDF("vertexId", "landmarkId", "distance")
    .join(vertexMapping, Seq("vertexId"))
    .join(
      vertexMapping.select(
        col("vertexId").as("landmarkId"),
        col("id").as("reference_station")
      ),
      Seq("landmarkId")
    )
    .join(verticesDF.select("id", "city"), Seq("id"))
    .select("id", "city", "reference_station", "distance")
    .cache()
)

val spCount = shortestGX.count()
val spTime = (System.nanoTime() - spStart) / 1e9

println("\n===== GRAPHX : SHORTEST PATHS =====")

shortestGX.orderBy("reference_station", "distance", "id").show(20, false)

println("\n===== ACCESSIBILITE DES GARES =====")

shortestGX.groupBy("reference_station", "city").agg(
  count("*").as("stations_accessibles"),
  round(avg("distance"), 2).as("distance_moyenne"),
  max("distance").as("distance_maximale")
).show(false)

println("Temps Shortest Paths : " + spTime + " s")

shortestGX.write.mode("overwrite").parquet("s3a://lake/silver/graph/graphx_shortest_paths/")

println("\n===== ANALYSE GRAPHX TERMINEE =====")