package lab4

import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification.{GBTClassificationModel, GBTClassifier, LogisticRegression}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 任务3：Spark ML 编程 —— 以 bad_good 为标签的二分类风险初筛模型
 *
 * 用法：spark-submit --class lab4.Task3ML lab4.jar <profile.csv> <finance.csv> <输出目录> [seed]
 * 输出：result3（客户号 预测结果 实际结果）、metrics3（评估指标）、roc3 / pr3（曲线点，用于画图）
 */
object Task3ML {

  val Seed: Long = 2025L

  /** 金额类原始列（CUST_ASSET_AMT 与 CUST_AUM 完全重复，只保留 CUST_AUM） */
  val moneyCols: Seq[String] = Seq("CUST_AUM", "CUST_DEBT_AMT", "CUST_SAVING_AMT", "CUST_FINA_AMT",
    "CUST_FOND_AMT", "CUST_NADEBT_AMT", "DR_AMT", "CR_AMT")
  val countCols: Seq[String] = Seq("CUST_ACCOUNT_CNT", "CUST_PRODUCT_CNT", "CUST_ACCOUNT_OPEN_CNT",
    "CUST_ACCOUNT_LOST_CNT", "DR_CNT", "CR_CNT")
  val derivedCols: Seq[String] = Seq("lost_rate", "debt_ratio", "txn_cnt", "net_flow_log",
    "has_debt", "saving_share", "prod_per_acct", "org_bad_rate", "org_size_log")

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "usage: Task3ML <profile.csv> <finance.csv> <outDir> [seed]")
    val Array(profilePath, financePath, outDir) = args.take(3)
    val seed = if (args.length > 3) args(3).toLong else Seed

    val spark = SparkSession.builder().appName("Lab4-Task3-ML").getOrCreate()
    import spark.implicits._

    // ---------------- 1. 读取、关联、清洗 ----------------
    val profile = Common.readCsv(spark, profilePath, Common.profileSchema)
    val finance = Common.readCsv(spark, financePath, Common.financeSchema)
    val raw = profile.join(finance, "CUST_ID")
      .drop("CUST_TENURE_MONTHS", "CUST_ASSET_AMT")          // 常量列 & 冗余列
      .na.drop(Seq("CUST_ID", "bad_good"))                    // 无标签样本不可用
      .dropDuplicates("CUST_ID")

    // 金额转 double，负值截断为 0；GENDER 中的 'X' 作为独立类别保留
    val cleaned = (moneyCols ++ countCols).foldLeft(raw) { (df, c) =>
      df.withColumn(c, greatest(coalesce(col(c).cast("double"), lit(0.0)), lit(0.0)))
    }.withColumn("label", col("bad_good").cast("double"))

    // ---------------- 2. 特征工程（与标签无关的行内派生特征） ----------------
    val logged = moneyCols.foldLeft(cleaned)((df, c) => df.withColumn(s"${c}_log", log1p(col(c))))
    val featured = logged
      .withColumn("lost_rate", when(col("CUST_ACCOUNT_OPEN_CNT") === 0, 0.0)
        .otherwise(col("CUST_ACCOUNT_LOST_CNT") / col("CUST_ACCOUNT_OPEN_CNT")))
      .withColumn("debt_ratio", col("CUST_DEBT_AMT") / (col("CUST_AUM") + 1.0))
      .withColumn("txn_cnt", col("DR_CNT") + col("CR_CNT"))
      .withColumn("net_flow_log", signum(col("CR_AMT") - col("DR_AMT")) * log1p(abs(col("CR_AMT") - col("DR_AMT"))))
      .withColumn("has_debt", when(col("CUST_DEBT_AMT") > 0, 1.0).otherwise(0.0))
      .withColumn("saving_share", when(col("CUST_AUM") > 0, col("CUST_SAVING_AMT") / col("CUST_AUM")).otherwise(0.0))
      .withColumn("prod_per_acct", col("CUST_PRODUCT_CNT") / (col("CUST_ACCOUNT_CNT") + 1.0))

    // ---------------- 3. 7:3 划分（固定 seed） ----------------
    // randomSplit 的结果依赖分区划分；orderBy 的范围分区边界由采样决定、每次运行可能不同，
    // 因此先收敛到单分区并按客户号排序，使输入完全确定，保证同一 seed 下划分结果可复现。
    val Array(split0, split1) = featured.repartition(1).sortWithinPartitions("CUST_ID")
      .randomSplit(Array(0.7, 0.3), seed)
    val train0 = split0.repartition(8).cache()
    val test0 = split1.repartition(8).cache()

    // 机构号有 687 个取值，不宜 one-hot：仅用训练集做平滑目标编码（防止测试集标签泄漏）
    val prior = train0.agg(avg("label")).first().getDouble(0)
    val m = 50.0
    val orgEnc = train0.groupBy("OPEN_ORG_NUM")
      .agg(sum("label").as("org_bad"), count(lit(1)).as("org_n"))
      .select(col("OPEN_ORG_NUM"),
        ((col("org_bad") + lit(m * prior)) / (col("org_n") + lit(m))).as("org_bad_rate"),
        log1p(col("org_n")).as("org_size_log"))
    def encode(df: DataFrame): DataFrame = df.join(broadcast(orgEnc), Seq("OPEN_ORG_NUM"), "left")
      .na.fill(Map("org_bad_rate" -> prior, "org_size_log" -> 0.0))

    // 类别不均衡（坏客户约 1.7%）：按类别频率反比设置样本权重
    val nPos = train0.filter($"label" === 1.0).count().toDouble
    val nAll = train0.count().toDouble
    val wPos = nAll / (2 * nPos)
    val wNeg = nAll / (2 * (nAll - nPos))
    val train = encode(train0).withColumn("weight", when($"label" === 1.0, wPos).otherwise(wNeg)).cache()
    val test = encode(test0).cache()
    println(f"[Task3] seed=$seed train=${train.count()} test=${test.count()} pos=$nPos%.0f wPos=$wPos%.3f wNeg=$wNeg%.3f")

    // ---------------- 4. Pipeline：类别编码 + 特征组装 + 模型 ----------------
    val idx = new StringIndexer().setInputCols(Array("IDF_TYP_CD", "GENDER"))
      .setOutputCols(Array("idf_idx", "gender_idx")).setHandleInvalid("keep")
    val ohe = new OneHotEncoder().setInputCols(Array("idf_idx", "gender_idx"))
      .setOutputCols(Array("idf_vec", "gender_vec")).setHandleInvalid("keep")
    val numeric = moneyCols.map(c => s"${c}_log") ++ countCols ++ derivedCols
    val assembler = new VectorAssembler()
      .setInputCols((numeric ++ Seq("idf_vec", "gender_vec")).toArray).setOutputCol("rawFeatures")

    // 基线：加权逻辑回归（需标准化）
    val scaler = new StandardScaler().setInputCol("rawFeatures").setOutputCol("features")
    val lr = new LogisticRegression().setLabelCol("label").setFeaturesCol("features").setWeightCol("weight")
      .setMaxIter(200).setRegParam(0.001).setElasticNetParam(0.0)
    // 主模型：加权梯度提升树
    val gbt = new GBTClassifier().setLabelCol("label").setFeaturesCol("rawFeatures").setWeightCol("weight")
      .setMaxIter(120).setMaxDepth(5).setStepSize(0.1).setSubsamplingRate(0.8)
      .setFeatureSubsetStrategy("sqrt").setMinInstancesPerNode(20).setSeed(seed)

    def fit(stages: PipelineStage*): PipelineModel = new Pipeline().setStages(stages.toArray).fit(train)
    val lrModel = fit(idx, ohe, assembler, scaler, lr)
    val gbtModel = fit(idx, ohe, assembler, gbt)

    // ---------------- 5. 评估 ----------------
    val rocEval = new BinaryClassificationEvaluator().setLabelCol("label")
      .setRawPredictionCol("rawPrediction").setMetricName("areaUnderROC")
    val prEval = new BinaryClassificationEvaluator().setLabelCol("label")
      .setRawPredictionCol("rawPrediction").setMetricName("areaUnderPR")

    def evaluate(name: String, model: PipelineModel): (DataFrame, Seq[String]) = {
      val pred = model.transform(test)
        .withColumn("p1", vector_to_array(col("probability")).getItem(1)).cache()
      val auc = rocEval.evaluate(pred)
      val aupr = prEval.evaluate(pred)
      val cm = pred.groupBy("label", "prediction").count().collect()
        .map(r => (r.getDouble(0), r.getDouble(1)) -> r.getLong(2)).toMap.withDefaultValue(0L)
      val tp = cm((1.0, 1.0)); val tn = cm((0.0, 0.0)); val fp = cm((0.0, 1.0)); val fn = cm((1.0, 0.0))
      val precision = if (tp + fp == 0) 0.0 else tp.toDouble / (tp + fp)
      val recall = if (tp + fn == 0) 0.0 else tp.toDouble / (tp + fn)
      val f1 = if (precision + recall == 0) 0.0 else 2 * precision * recall / (precision + recall)
      val acc = (tp + tn).toDouble / (tp + tn + fp + fn)
      val lines = Seq(
        s"model=$name", f"ROC_AUC=$auc%.6f", f"PR_AUC=$aupr%.6f",
        s"TP=$tp", s"TN=$tn", s"FP=$fp", s"FN=$fn",
        f"Precision=$precision%.6f", f"Recall=$recall%.6f", f"F1=$f1%.6f", f"Accuracy=$acc%.6f")
      println(lines.mkString("[Task3] ", " ", ""))
      (pred, lines)
    }

    val (_, lrLines) = evaluate("LogisticRegression", lrModel)
    val (gbtPred, gbtLines) = evaluate("GBTClassifier", gbtModel)

    // 测试集预测结果：<客户号> <预测结果> <实际结果>
    Common.writeTsv(gbtPred.orderBy("CUST_ID")
      .select($"CUST_ID", $"prediction".cast("int"), $"label".cast("int")), s"$outDir/result3")

    // 不同阈值下的 Precision / Recall（风险初筛可按业务容量选择阈值）
    val thresholdLines = Seq(0.3, 0.5, 0.7, 0.8, 0.9).map { t =>
      val r = gbtPred.agg(
        sum(when($"p1" >= t && $"label" === 1.0, 1).otherwise(0)).as("tp"),
        sum(when($"p1" >= t && $"label" === 0.0, 1).otherwise(0)).as("fp"),
        sum(when($"p1" < t && $"label" === 1.0, 1).otherwise(0)).as("fn")).first()
      val (tp, fp, fn) = (r.getLong(0), r.getLong(1), r.getLong(2))
      f"threshold=$t%.1f TP=$tp FP=$fp FN=$fn Precision=${if (tp + fp == 0) 0.0 else tp.toDouble / (tp + fp)}%.4f Recall=${tp.toDouble / (tp + fn)}%.4f"
    }

    // GBT 特征重要性
    val gbtM = gbtModel.stages.last.asInstanceOf[GBTClassificationModel]
    val attrs = org.apache.spark.ml.attribute.AttributeGroup
      .fromStructField(gbtModel.transform(test.limit(1)).schema("rawFeatures")).attributes.get
      .map(a => a.name.getOrElse("?"))
    val importance = gbtM.featureImportances.toArray.zip(attrs).sortBy(-_._1).take(15)
      .map { case (v, n) => f"importance $n=$v%.4f" }.toSeq

    val metrics = Seq(s"seed=$seed", s"split=0.7/0.3", s"train=${train.count()}", s"test=${test.count()}") ++
      gbtLines ++ Seq("") ++ lrLines ++ Seq("") ++ thresholdLines ++ Seq("") ++ importance
    spark.sparkContext.parallelize(metrics, 1).saveAsTextFile(s"$outDir/metrics3")

    // ROC / PR 曲线点（mllib BinaryClassificationMetrics，仍属 Spark MLlib）
    val scoreAndLabels = gbtPred.select("p1", "label").as[(Double, Double)].rdd
    val bcm = new BinaryClassificationMetrics(scoreAndLabels, 500)
    bcm.roc().map { case (fpr, tpr) => s"$fpr\t$tpr" }.coalesce(1).saveAsTextFile(s"$outDir/roc3")
    bcm.pr().map { case (r, p) => s"$r\t$p" }.coalesce(1).saveAsTextFile(s"$outDir/pr3")
    val lrScores = lrModel.transform(test).select(vector_to_array(col("probability")).getItem(1), col("label"))
      .as[(Double, Double)].rdd
    new BinaryClassificationMetrics(lrScores, 500).roc().map { case (a, b) => s"$a\t$b" }
      .coalesce(1).saveAsTextFile(s"$outDir/roc3_lr")

    metrics.foreach(println)
    spark.stop()
  }
}
