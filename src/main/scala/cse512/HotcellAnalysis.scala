package cse512

import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.functions._

object HotcellAnalysis {
  Logger.getLogger("org.spark_project").setLevel(Level.WARN)
  Logger.getLogger("org.apache").setLevel(Level.WARN)
  Logger.getLogger("akka").setLevel(Level.WARN)
  Logger.getLogger("com").setLevel(Level.WARN)

def runHotcellAnalysis(spark: SparkSession, pointPath: String): DataFrame =
{
  // Load the original data from a data source
  var pickupInfo = spark.read.format("com.databricks.spark.csv").option("delimiter",";").option("header","false").load(pointPath);
  pickupInfo.createOrReplaceTempView("nyctaxitrips")
  pickupInfo.show()

  // Assign cell coordinates based on pickup points
  spark.udf.register("CalculateX",(pickupPoint: String)=>((
    HotcellUtils.CalculateCoordinate(pickupPoint, 0)
    )))
  spark.udf.register("CalculateY",(pickupPoint: String)=>((
    HotcellUtils.CalculateCoordinate(pickupPoint, 1)
    )))
  spark.udf.register("CalculateZ",(pickupTime: String)=>((
    HotcellUtils.CalculateCoordinate(pickupTime, 2)
    )))
  pickupInfo = spark.sql("select CalculateX(nyctaxitrips._c5),CalculateY(nyctaxitrips._c5), CalculateZ(nyctaxitrips._c1) from nyctaxitrips")
  var newCoordinateName = Seq("x", "y", "z")
  pickupInfo = pickupInfo.toDF(newCoordinateName:_*)
  pickupInfo.show()

  // Define the min and max of x, y, z
  val minX = -74.50/HotcellUtils.coordinateStep
  val maxX = -73.70/HotcellUtils.coordinateStep
  val minY = 40.50/HotcellUtils.coordinateStep
  val maxY = 40.90/HotcellUtils.coordinateStep
  val minZ = 1
  val maxZ = 31
  val numCells = (maxX - minX + 1)*(maxY - minY + 1)*(maxZ - minZ + 1)


  val minXInt = minX.toInt
  val maxXInt = maxX.toInt
  val minYInt = minY.toInt
  val maxYInt = maxY.toInt
  val minZInt = minZ
  val maxZInt = maxZ

  val cellCountDf = pickupInfo
    .groupBy("x", "y", "z")
    .count()
    .withColumnRenamed("count", "pickupCount")

  val xDf = spark.range(minXInt, maxXInt + 1).toDF("x")
  val yDf = spark.range(minYInt, maxYInt + 1).toDF("y")
  val zDf = spark.range(minZInt, maxZInt + 1).toDF("z")

  val allCellsDf = xDf.crossJoin(yDf).crossJoin(zDf)

  val allCellCountDf = allCellsDf
    .join(cellCountDf, Seq("x", "y", "z"), "left")
    .na.fill(0, Seq("pickupCount"))

  val stats = allCellCountDf
    .agg(
      sum(col("pickupCount")).alias("sumX"),
      sum(pow(col("pickupCount"), 2)).alias("sumX2")
    )
    .collect()(0)

  val sumX = stats.getAs[Number]("sumX").doubleValue()
  val sumX2 = stats.getAs[Number]("sumX2").doubleValue()

  val n = numCells.toDouble
  val mean = sumX / n
  val std = math.sqrt((sumX2 / n) - (mean * mean))

  val neighborCountUdf = udf((x: Long, y: Long, z: Long) =>
    HotcellUtils.CalculateNeighborCount(
      x.toInt, y.toInt, z.toInt,
      minXInt, maxXInt,
      minYInt, maxYInt,
      minZInt, maxZInt
    )
  )

  val a = allCellCountDf.alias("a")
  val b = allCellCountDf.alias("b")

  val neighborSumDf = a.join(
      b,
      abs(col("a.x") - col("b.x")) <= 1 &&
        abs(col("a.y") - col("b.y")) <= 1 &&
        abs(col("a.z") - col("b.z")) <= 1
    )
    .groupBy(col("a.x").alias("x"), col("a.y").alias("y"), col("a.z").alias("z"))
    .agg(sum(col("b.pickupCount")).alias("neighborSum"))

  val resultDf = neighborSumDf
    .withColumn("neighborCount", neighborCountUdf(col("x"), col("y"), col("z")))
    .withColumn(
      "gScore",
      (col("neighborSum") - lit(mean) * col("neighborCount")) /
        (lit(std) * sqrt((lit(n) * col("neighborCount") - pow(col("neighborCount"), 2)) / lit(n - 1)))
    )
    .orderBy(col("gScore").desc)
    .select("x", "y", "z")

  return resultDf
}
}
