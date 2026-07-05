package cse512

object HotzoneUtils {

  def ST_Contains(queryRectangle: String, pointString: String ): Boolean = {

    val rectangle = queryRectangle.split(",").map(_.trim.toDouble)
    val point = pointString.split(",").map(_.trim.toDouble)

    val x1 = rectangle(0)
    val y1 = rectangle(1)
    val x2 = rectangle(2)
    val y2 = rectangle(3)

    val x = point(0)
    val y = point(1)

    val minX = math.min(x1, x2)
    val maxX = math.max(x1, x2)
    val minY = math.min(y1, y2)
    val maxY = math.max(y1, y2)

    return x >= minX && x <= maxX && y >= minY && y <= maxY
  }

}
