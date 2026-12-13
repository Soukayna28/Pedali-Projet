import org.apache.spark.graphx._
import org.apache.spark.sql.functions._
import spark.implicits._

// Chargement des donnees communes
val graphPath = "s3a://lake/silver/graph/"

val verticesDF = spark.read.parquet(graphPath + "vertices/")
val edgesDF = spark.read.parquet(graphPath + "edges/")

// Correspondance entre identifiants String et Long
val vertexMapping = (
  verticesDF
    .select("id")
    .distinct()
    .orderBy("id")
    .as[String]
    .rdd
    .zipWithIndex()
    .toDF("id", "vertexId")
    .cache()
)

// Construction du RDD des sommets
val verticesRDD = (
  verticesDF
    .join(vertexMapping, Seq("id"))
    .select("vertexId", "id", "city", "zone_type", "capacity")
    .rdd
    .map(row => (
      row.getAs[Long]("vertexId"),
      (
        row.getAs[String]("id"),
        row.getAs[String]("city"),
        row.getAs[String]("zone_type"),
        row.getAs[Long]("capacity")
      )
    ))
)

// Correspondance des sources
val srcMapping = vertexMapping.select(
  col("id").as("src"),
  col("vertexId").as("srcId")
)

// Correspondance des destinations
val dstMapping = vertexMapping.select(
  col("id").as("dst"),
  col("vertexId").as("dstId")
)

// Construction du RDD des aretes
val edgesRDD = (
  edgesDF
    .join(srcMapping, Seq("src"))
    .join(dstMapping, Seq("dst"))
    .select("srcId", "dstId", "nb_trajets")
    .rdd
    .map(row => Edge(
      row.getAs[Long]("srcId"),
      row.getAs[Long]("dstId"),
      row.getAs[Long]("nb_trajets")
    ))
)

// Construction du graphe GraphX
val graph = Graph(verticesRDD, edgesRDD).cache()

println("\n===== CONSTRUCTION DU GRAPHE GRAPHX =====")
println("Nombre de sommets : " + graph.numVertices)
println("Nombre d'aretes : " + graph.numEdges)
println("Nombre de trajets representes : " + graph.edges.map(_.attr).fold(0L)(_ + _))

// Correspondance des identifiants
println("\n===== CORRESPONDANCE DES IDENTIFIANTS =====")

vertexMapping.orderBy("vertexId").show(10, false)

// Calcul des degres
val degreesStart = System.nanoTime()

val degreesGX = (
  graph.degrees
    .map { case (vertexId, degree) => (vertexId, degree) }
    .toDF("vertexId", "degree")
    .join(vertexMapping, Seq("vertexId"))
    .join(verticesDF.select("id", "city", "name"), Seq("id"))
    .select("id", "city", "name", "degree")
    .cache()
)

val degreesCount = degreesGX.count()

val degreesTime = (System.nanoTime() - degreesStart) / 1e9

println("\n===== GRAPHX : TOP 10 DES DEGRES =====")

degreesGX.orderBy(desc("degree")).show(10, false)

println("Nombre de stations analysees : " + degreesCount)
println("Temps de calcul des degres : " + degreesTime + " s")

// Export des resultats
degreesGX.write.mode("overwrite").parquet("s3a://lake/silver/graph/graphx_degrees/")

println("Export des degres GraphX termine")