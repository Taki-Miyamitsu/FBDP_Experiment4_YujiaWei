package lab4

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types._

/** Spark SQL / ML 共用的数据加载 */
object Common {

  val profileSchema: StructType = StructType(Seq(
    StructField("CUST_ID", StringType),
    StructField("OPEN_ORG_NUM", StringType), // 机构号有前导 0，必须按字符串读
    StructField("IDF_TYP_CD", StringType),
    StructField("GENDER", StringType),
    StructField("bad_good", IntegerType),
    StructField("CUST_ACCOUNT_CNT", IntegerType),
    StructField("CUST_PRODUCT_CNT", IntegerType),
    StructField("CUST_TENURE_MONTHS", IntegerType),
    StructField("CUST_ACCOUNT_OPEN_CNT", IntegerType),
    StructField("CUST_ACCOUNT_LOST_CNT", IntegerType)))

  private val money = DecimalType(20, 2)
  val financeSchema: StructType = StructType(Seq(
    StructField("CUST_ID", StringType),
    StructField("CUST_AUM", money),
    StructField("CUST_ASSET_AMT", money),
    StructField("CUST_DEBT_AMT", money),
    StructField("CUST_SAVING_AMT", money),
    StructField("CUST_FINA_AMT", money),
    StructField("CUST_FOND_AMT", money),
    StructField("CUST_NADEBT_AMT", money),
    StructField("DR_AMT", money),
    StructField("DR_CNT", IntegerType),
    StructField("CR_AMT", money),
    StructField("CR_CNT", IntegerType)))

  /** 使用显式 schema 读取：表头行（含 BOM）被 header=true 直接跳过 */
  def readCsv(spark: SparkSession, path: String, schema: StructType): DataFrame =
    spark.read.option("header", "true").option("mode", "FAILFAST").schema(schema).csv(path)

  /** 把 DataFrame 每行以 \t 拼接后写成单个文本文件目录 */
  def writeTsv(df: DataFrame, path: String): Unit =
    df.select(org.apache.spark.sql.functions.concat_ws("\t", df.columns.map(c => df.col(c).cast("string")): _*).as("line"))
      .coalesce(1).write.mode("overwrite").text(path)
}
