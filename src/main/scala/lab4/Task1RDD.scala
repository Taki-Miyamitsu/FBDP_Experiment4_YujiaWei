package lab4

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

/**
 * 任务1：Spark RDD 编程
 *
 * 用法：spark-submit --class lab4.Task1RDD lab4.jar <profile.csv> <finance.csv> <输出目录>
 * 输出：<输出目录>/result1_1, result1_2, result1_3（Spark 输出目录，各含一个 part 文件）
 */
object Task1RDD {

  /** 合并后新文件的 21 个字段（CUST_ID + profile 9 列 + finance 11 列） */
  val MergedHeader: Array[String] = Array(
    "CUST_ID", "OPEN_ORG_NUM", "IDF_TYP_CD", "GENDER", "bad_good", "CUST_ACCOUNT_CNT",
    "CUST_PRODUCT_CNT", "CUST_TENURE_MONTHS", "CUST_ACCOUNT_OPEN_CNT", "CUST_ACCOUNT_LOST_CNT",
    "CUST_AUM", "CUST_ASSET_AMT", "CUST_DEBT_AMT", "CUST_SAVING_AMT", "CUST_FINA_AMT",
    "CUST_FOND_AMT", "CUST_NADEBT_AMT", "DR_AMT", "DR_CNT", "CR_AMT", "CR_CNT")
  private val idx: Map[String, Int] = MergedHeader.zipWithIndex.toMap

  /** 读取 CSV 为 (CUST_ID, 其余字段) 的 PairRDD；去掉 UTF-8 BOM 与表头 */
  def readKeyed(sc: SparkContext, path: String): RDD[(String, Array[String])] =
    sc.textFile(path)
      .map(_.replace("\uFEFF", "").trim)
      .filter(line => line.nonEmpty && !line.startsWith("CUST_ID"))
      .map { line =>
        val f = line.split(",", -1).map(_.trim)
        (f(0), f.drop(1))
      }

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "usage: Task1RDD <profile.csv> <finance.csv> <outDir>")
    val Array(profilePath, financePath, outDir) = args.take(3)

    val sc = new SparkContext(new SparkConf().setAppName("Lab4-Task1-RDD"))

    // ---------------- 1.1 文件合并：按 CUST_ID 做 RDD join ----------------
    val profile = readKeyed(sc, profilePath) // 9 列
    val finance = readKeyed(sc, financePath) // 11 列
    val merged: RDD[Array[String]] = profile.join(finance)
      .map { case (id, (p, f)) => (id +: p) ++ f }   // 1 + 9 + 11 = 21 列
      .sortBy(_(0))
      .cache()

    merged.map(_.mkString("\t")).coalesce(1).saveAsTextFile(s"$outDir/result1_1")

    // 后续子任务“根据新文件中的数据”统计：直接重新读入 1.1 的输出
    val rows: RDD[Array[String]] = sc.textFile(s"$outDir/result1_1").map(_.split("\t", -1)).cache()
    // 闭包中只捕获局部的列下标数组，避免序列化外层 object
    val ix = idx
    val col: (Array[String], String) => String = (r, name) => r(ix(name))

    // ---------------- 1.2 各开户机构客户数、总资产、总负债、逾期客户数 ----------------
    // 金额用 BigDecimal 累加，避免 Double 精度误差
    val orgStat = rows.map { r =>
      val bad = if (col(r, "bad_good") == "1") 1L else 0L
      (col(r, "OPEN_ORG_NUM"),
        (1L, BigDecimal(col(r, "CUST_ASSET_AMT")), BigDecimal(col(r, "CUST_DEBT_AMT")), bad))
    }.reduceByKey((x, y) => (x._1 + y._1, x._2 + y._2, x._3 + y._3, x._4 + y._4))

    orgStat.sortByKey()
      .map { case (org, (cnt, asset, debt, bad)) =>
        s"$org\t$cnt,${asset.setScale(2, BigDecimal.RoundingMode.HALF_UP)}," +
          s"${debt.setScale(2, BigDecimal.RoundingMode.HALF_UP)},$bad"
      }
      .coalesce(1).saveAsTextFile(s"$outDir/result1_2")

    // ---------------- 1.3 活跃客户分析 ----------------
    // 活跃：DR_CNT + CR_CNT >= 1 且 CUST_PRODUCT_CNT >= 2
    val orgActive = rows.map { r =>
      val txn = col(r, "DR_CNT").toLong + col(r, "CR_CNT").toLong
      val active = if (txn >= 1 && col(r, "CUST_PRODUCT_CNT").toInt >= 2) 1L else 0L
      (col(r, "OPEN_ORG_NUM"), (active, 1L))
    }.reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))

    orgActive
      .map { case (org, (act, total)) => (org, act, total, act.toDouble / total) }
      // 按活跃占比降序；占比相同时按活跃数降序、机构号升序，保证结果确定
      .sortBy({ case (org, act, _, ratio) => (-ratio, -act, org) }, ascending = true, numPartitions = 1)
      .map { case (org, act, total, ratio) => f"$org\t$act\t$total\t${ratio * 100}%.2f%%" }
      .saveAsTextFile(s"$outDir/result1_3")

    println(s"[Task1] merged rows = ${merged.count()}, columns = ${merged.first().length}")
    println(s"[Task1] orgs = ${orgStat.count()}")
    sc.stop()
  }
}
