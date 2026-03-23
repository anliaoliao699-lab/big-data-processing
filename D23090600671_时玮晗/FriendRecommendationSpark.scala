/**
 * ===========================================================================
 * Spark 好友推荐算法 (Friend Recommendation) - 优化版
 * ===========================================================================
 * 
 * 【算法原理】
 * 基于"共同好友"原理实现社交网络好友推荐。
 * 若两个用户不是直接好友但拥有较多共同好友，则推荐他们建立好友关系。
 * 
 * 【与MapReduce版本的对应关系】
 * - flatMap 阶段：对应 MapReduce 的 Map 阶段，生成 (潜在推荐对, 共同好友)
 * - reduceByKey 阶段：对应 MapReduce 的 Combiner，在 Shuffle 前进行 Map 端预聚合
 * - groupByKey + mapValues：对应 MapReduce 的 Reduce 阶段，聚合排序输出 Top-N
 * 
 * 【优化特性】
 * 1. 广播变量：将好友图广播到各节点，避免重复传输
 * 2. 集合运算：利用 Scala 集合的 intersect 高效计算共同好友
 * 3. 内存计算：相比 MapReduce 避免了频繁的磁盘 I/O
 * 4. 输入验证：过滤无效数据，增强健壮性
 * 
 * 【使用方法】
 * 在 Spark Shell 中执行：:load FriendRecommendationSpark.scala
 * 或提交作业：spark-submit --class FriendRecommendation FriendRecommendation.jar
 * 
 * @author shiweihan, zhaoyuxi
 * @date 2025
 * @version 1.0
 */

import org.apache.spark.broadcast.Broadcast
import scala.collection.Map

// ===========================================================================
// 配置参数区域
// ===========================================================================
val fileName = "data_10k.txt"    // 数据文件名
                                  // 可选: "data_10k.txt", "data_50k.txt", 
                                  //       "data_100k.txt", "data_500k.txt"
val inputPath = s"/input/scalability_test/$fileName"
val outputPath = s"/output/spark_result_$fileName"
val topN = 10                     // 每个用户的最大推荐数量

// ===========================================================================
// 辅助函数
// ===========================================================================

/**
 * 解析输入行，提取用户ID和好友集合
 * @param line 输入行，格式: "userID\tfriend1,friend2,..."
 * @return Option[(用户ID, 好友集合)]，解析失败返回 None
 */
def parseLine(line: String): Option[(Long, Set[Long])] = {
  try {
    val parts = line.trim.split("\t")
    if (parts.isEmpty || parts(0).isEmpty) return None
    
    val user = parts(0).toLong
    val friends = if (parts.length > 1 && parts(1).nonEmpty) {
      parts(1).split(",")
        .map(_.trim)
        .filter(_.nonEmpty)
        .map(_.toLong)
        .toSet
    } else {
      Set.empty[Long]
    }
    Some((user, friends))
  } catch {
    case _: NumberFormatException => None
    case _: Exception => None
  }
}

/**
 * 格式化推荐结果输出
 * @param recommendations 推荐列表 (候选用户ID, 共同好友数, 共同好友集合)
 * @return 格式化字符串
 */
def formatOutput(recommendations: List[(Long, Int, Set[Long])]): String = {
  recommendations.map { case (candidate, count, mutuals) =>
    val mutualList = mutuals.toList.sorted.mkString(", ")
    s"$candidate ($count: [$mutualList])"
  }.mkString(",")
}

// ===========================================================================
// 主程序
// ===========================================================================

println("=" * 60)
println(s"Spark 好友推荐算法 - 开始处理: $fileName")
println("=" * 60)

val startTime = System.nanoTime()

// ---------------------------------------------------------------------------
// 步骤1: 读取数据并构建好友关系图
// ---------------------------------------------------------------------------
val friendData = sc.textFile(inputPath)

// 解析数据并过滤无效记录
val parsedData = friendData.flatMap(line => parseLine(line))

// 构建好友关系图并广播
val friendGraph: Map[Long, Set[Long]] = parsedData.collectAsMap()
val broadcastGraph: Broadcast[Map[Long, Set[Long]]] = sc.broadcast(friendGraph)

println(s"[信息] 加载用户数: ${friendGraph.size}")

// ---------------------------------------------------------------------------
// 步骤2: 生成推荐候选（对应 MapReduce 的 Map 阶段）
// ---------------------------------------------------------------------------
val candidatePairs = parsedData.flatMap { case (user, friends) =>
  val graph = broadcastGraph.value
  
  // 跳过没有好友的用户
  if (friends.isEmpty) {
    Iterator.empty
  } else {
    // 获取二度好友（好友的好友）作为推荐候选
    val candidates = friends
      .flatMap(friend => graph.getOrElse(friend, Set.empty[Long]))
      .diff(friends)  // 排除已有好友
      .diff(Set(user)) // 排除自己
    
    // 为每个候选计算共同好友
    candidates.iterator.map { candidate =>
      val candidateFriends = graph.getOrElse(candidate, Set.empty[Long])
      val mutualFriends = friends.intersect(candidateFriends)
      ((user, candidate), mutualFriends)
    }
  }
}

// ---------------------------------------------------------------------------
// 步骤3: 聚合共同好友（对应 MapReduce 的 Combiner + Reduce 阶段）
// ---------------------------------------------------------------------------
val recommendations = candidatePairs
  // reduceByKey: Map 端预聚合，合并相同用户对的共同好友集合
  // 效果等同于 MapReduce 的 Combiner
  .reduceByKey(_ ++ _)
  
  // 转换为 (用户, (候选, 共同好友数, 共同好友集合))
  .map { case ((user, candidate), mutuals) =>
    (user, (candidate, mutuals.size, mutuals))
  }
  
  // 按用户分组
  .groupByKey()
  
  // 排序并取 Top-N（对应 Reduce 阶段的排序输出）
  .mapValues { iter =>
    iter.toList
      .sortBy { case (_, count, _) => -count }  // 按共同好友数降序
      .take(topN)
  }
  
  // 格式化输出（与 MapReduce 版本输出格式一致）
  .mapValues(formatOutput)
  .map { case (user, recs) => s"$user\t$recs" }

// ---------------------------------------------------------------------------
// 步骤4: 保存结果
// ---------------------------------------------------------------------------
// 清理旧输出目录
val fs = org.apache.hadoop.fs.FileSystem.get(sc.hadoopConfiguration)
val pathToDelete = new org.apache.hadoop.fs.Path(outputPath)
if (fs.exists(pathToDelete)) {
  fs.delete(pathToDelete, true)
  println(s"[信息] 已删除旧输出目录: $outputPath")
}

// 保存结果
recommendations.saveAsTextFile(outputPath)

// ---------------------------------------------------------------------------
// 输出统计信息
// ---------------------------------------------------------------------------
val endTime = System.nanoTime()
val duration = (endTime - startTime) / 1e9d

println("=" * 60)
println(s"Spark 好友推荐算法 - 处理完成")
println("=" * 60)
println(s"输入文件:     $fileName")
println(s"用户数量:     ${friendGraph.size}")
println(s"执行时间:     %.2f 秒".format(duration))
println(s"输出路径:     $outputPath")
println("=" * 60)
