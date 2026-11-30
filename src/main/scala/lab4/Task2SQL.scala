package lab4

import org.apache.spark.sql.SparkSession

/**
 * 任务2：Spark SQL 编程
 *
 * 用法：spark-submit --class lab4.Task2SQL lab4.jar <profile.csv> <finance.csv> <输出目录>
 */
object Task2SQL {

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "usage: Task2SQL <profile.csv> <finance.csv> <outDir>")
    val Array(profilePath, financePath, outDir) = args.take(3)

    val spark = SparkSession.builder().appName("Lab4-Task2-SQL").getOrCreate()

    Common.readCsv(spark, profilePath, Common.profileSchema).createOrReplaceTempView("profile")
    Common.readCsv(spark, financePath, Common.financeSchema).createOrReplaceTempView("finance")

    spark.sql(
      """CREATE OR REPLACE TEMP VIEW customer AS
        |SELECT p.*, f.CUST_AUM, f.CUST_ASSET_AMT, f.CUST_DEBT_AMT, f.CUST_SAVING_AMT, f.CUST_FINA_AMT,
        |       f.CUST_FOND_AMT, f.CUST_NADEBT_AMT, f.DR_AMT, f.DR_CNT, f.CR_AMT, f.CR_CNT
        |FROM profile p JOIN finance f ON p.CUST_ID = f.CUST_ID""".stripMargin)
    spark.table("customer").cache()

    // ---------------- 2.1 各机构户均资产排名（客户数 >= 100，Top 10） ----------------
    val r21 = spark.sql(
      """SELECT OPEN_ORG_NUM,
        |       COUNT(*)                          AS cust_cnt,
        |       CAST(ROUND(AVG(CUST_AUM), 2) AS DECIMAL(20,2)) AS avg_aum
        |FROM customer
        |GROUP BY OPEN_ORG_NUM
        |HAVING COUNT(*) >= 100
        |ORDER BY avg_aum DESC, OPEN_ORG_NUM
        |LIMIT 10""".stripMargin)
    Common.writeTsv(r21, s"$outDir/result2_1")

    // ---------------- 2.2 每类证件类型资产前 3 名客户 ----------------
    // ROW_NUMBER 保证每类严格取 3 条；AUM 相同按客户号升序打破平局
    val r22 = spark.sql(
      """SELECT IDF_TYP_CD, CUST_ID, CUST_AUM
        |FROM (
        |  SELECT IDF_TYP_CD, CUST_ID, CUST_AUM,
        |         ROW_NUMBER() OVER (PARTITION BY IDF_TYP_CD ORDER BY CUST_AUM DESC, CUST_ID) AS rn
        |  FROM customer
        |) t
        |WHERE rn <= 3
        |ORDER BY IDF_TYP_CD, rn""".stripMargin)
    Common.writeTsv(r22, s"$outDir/result2_2")

    // ---------------- 2.3 产品持有档位与客户质量画像 ----------------
    val r23 = spark.sql(
      """WITH tiered AS (
        |  SELECT CASE
        |           WHEN CUST_PRODUCT_CNT BETWEEN 0 AND 1 THEN '0-1'
        |           WHEN CUST_PRODUCT_CNT BETWEEN 2 AND 3 THEN '2-3'
        |           WHEN CUST_PRODUCT_CNT BETWEEN 4 AND 5 THEN '4-5'
        |           WHEN CUST_PRODUCT_CNT BETWEEN 6 AND 8 THEN '6-8'
        |           WHEN CUST_PRODUCT_CNT BETWEEN 9 AND 16 THEN '9-16'
        |         END AS tier,
        |         bad_good, CUST_AUM,
        |         CASE WHEN CUST_ACCOUNT_OPEN_CNT = 0 THEN 0.0
        |              ELSE CAST(CUST_ACCOUNT_LOST_CNT AS DOUBLE) / CUST_ACCOUNT_OPEN_CNT END AS lost_rate
        |  FROM customer
        |)
        |SELECT tier,
        |       COUNT(*)                                        AS cust_cnt,
        |       CONCAT(FORMAT_STRING('%.2f', AVG(bad_good) * 100), '%') AS bad_rate,
        |       CAST(ROUND(AVG(CUST_AUM), 2) AS DECIMAL(20,2))  AS avg_aum,
        |       CONCAT(FORMAT_STRING('%.2f', AVG(lost_rate) * 100), '%') AS avg_lost_rate
        |FROM tiered
        |WHERE tier IS NOT NULL
        |GROUP BY tier
        |ORDER BY tier""".stripMargin)
    Common.writeTsv(r23, s"$outDir/result2_3")

    r21.show(false); r22.show(60, false); r23.show(false)
    spark.stop()
  }
}
