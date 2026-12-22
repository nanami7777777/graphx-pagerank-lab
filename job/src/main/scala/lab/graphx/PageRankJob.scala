package lab.graphx

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.graphx.GraphLoader
import org.apache.spark.graphx.lib.PageRank

object PageRankJob {
  private val ResetProbability = 0.15
  private val ResultLimit = 100

  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Usage: PageRankJob <input> <output> <iterations>")
    val Array(input, output, passes) = args
    val iterations = passes.toInt
    require(iterations >= 1 && iterations <= 50, "Iterations must be in [1, 50]")

    val sc = new SparkContext(new SparkConf().setAppName(s"GraphX PageRank ($iterations iterations)"))
    try {
      val graph = GraphLoader.edgeListFile(sc, input, numEdgePartitions = 4)
      val vertexCount = graph.numVertices
      val edgeCount = graph.numEdges
      require(edgeCount > 0, "The input must contain at least one edge")

      val ranks = PageRank.run(graph, iterations, resetProb = ResetProbability).vertices
      val rankOrder = Ordering.by[(Long, Double), (Double, Long)] {
        case (vertex, score) => (-score, vertex)
      }
      val top = ranks.takeOrdered(ResultLimit)(rankOrder)
      val metadata = Seq(
        s"graph\t$vertexCount\t$edgeCount",
        s"config\t$iterations\t$ResetProbability"
      )
      val rows = top.map { case (vertex, score) => s"rank\t$vertex\t$score" }
      sc.parallelize(metadata ++ rows, 1).saveAsTextFile(output)
    } finally {
      sc.stop()
    }
  }
}
