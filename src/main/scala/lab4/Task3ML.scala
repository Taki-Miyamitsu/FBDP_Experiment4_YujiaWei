package lab4

import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.attribute.AttributeGroup
import org.apache.spark.ml.classification.{GBTClassificationModel, GBTClassifier, LogisticRegression}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 任务3：Spark ML 编程 —— 以 bad_good 为标签的二分类风险初筛模型
 *
 * 用法：spark-submit --class lab4.Task3ML lab4.jar <profile.csv> <finance.csv> <输出目录> [seed]
 * 输出：result3（客户号 预测结果 实际结果）、metrics3（评估指标）、roc3 / roc3_lr / pr3（曲线点，用于画图）
 */
object Task3ML {

  private val DefaultSeed = 2025L
  /** 机构目标编码的平滑强度：相当于给每个机构加入 50 个“平均客户” */
  private val OrgSmoothing = 50.0
  private val Thresholds = Seq(0.3, 0.5, 0.7, 0.8, 0.9)
  /** ROC / PR 曲线的分箱数 */
  private val CurveBins = 500

  /** 金额类原始列（CUST_ASSET_AMT 与 CUST_AUM 完全重复，只保留 CUST_AUM） */
  private val moneyCols = Seq("CUST_AUM", "CUST_DEBT_AMT", "CUST_SAVING_AMT", "CUST_FINA_AMT",
    "CUST_FOND_AMT", "CUST_NADEBT_AMT", "DR_AMT", "CR_AMT")
  private val countCols = Seq("CUST_ACCOUNT_CNT", "CUST_PRODUCT_CNT", "CUST_ACCOUNT_OPEN_CNT",
    "CUST_ACCOUNT_LOST_CNT", "DR_CNT", "CR_CNT")
  private val derivedCols = Seq("lost_rate", "debt_ratio", "txn_cnt", "net_flow_log",
    "has_debt", "saving_share", "prod_per_acct", "org_bad_rate", "org_size_log")

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "usage: Task3ML <profile.csv> <finance.csv> <outDir> [seed]")
    val Array(profilePath, financePath, outDir) = args.take(3)
    val seed = if (args.length > 3) args(3).toLong else DefaultSeed

    val spark = SparkSession.builder().appName("Lab4-Task3-ML").getOrCreate()
    val sc = spark.sparkContext

    // 1. 清洗 → 特征 → 7:3 划分 → 机构编码与样本权重
    val featured = addFeatures(loadCleaned(spark, profilePath, financePath))
    val (rawTrain, rawTest) = split(featured, seed)
    val (train, test) = encodeOrgAndWeight(rawTrain, rawTest)
    val (trainCnt, testCnt) = (train.count(), test.count())
    println(s"[Task3] seed=$seed train=$trainCnt test=$testCnt")

    // 2. 训练：逻辑回归为基线，GBT 为提交模型
    val lrPred = predict(new Pipeline().setStages(lrStages).fit(train), test)
    val gbtModel = new Pipeline().setStages(gbtStages(seed)).fit(train)
    val gbtPred = predict(gbtModel, test)

    // 3. 输出测试集预测结果：<客户号> <预测结果> <实际结果>
    Common.writeTsv(gbtPred.orderBy("CUST_ID")
      .select(col("CUST_ID"), col("prediction").cast("int"), col("label").cast("int")), s"$outDir/result3")

    // 4. 输出评估指标与曲线点
    val report = Seq(
      Seq(s"seed=$seed", "split=0.7/0.3", s"train=$trainCnt", s"test=$testCnt") ++
        evaluate("GBTClassifier", gbtPred),
      evaluate("LogisticRegression", lrPred),
      thresholdTable(gbtPred),
      topFeatures(gbtModel, gbtPred, 15))
    val metrics = report.reduce((a, b) => (a :+ "") ++ b)
    Common.writeLines(sc.parallelize(metrics, 1), s"$outDir/metrics3")

    val gbtCurve = curves(gbtPred)
    Common.writeLines(gbtCurve.roc().map(tabbed), s"$outDir/roc3")
    Common.writeLines(gbtCurve.pr().map(tabbed), s"$outDir/pr3")
    Common.writeLines(curves(lrPred).roc().map(tabbed), s"$outDir/roc3_lr")

    metrics.foreach(println)
    spark.stop()
  }

  /** 两表关联并清洗：去掉常量列和冗余列，数值列转 double、缺失填 0、负值截断为 0 */
  private def loadCleaned(spark: SparkSession, profilePath: String, financePath: String): DataFrame = {
    val profile = Common.readCsv(spark, profilePath, Common.profileSchema)
    val finance = Common.readCsv(spark, financePath, Common.financeSchema)
    val joined = profile.join(finance, "CUST_ID")
      .drop("CUST_TENURE_MONTHS", "CUST_ASSET_AMT")
      .na.drop(Seq("CUST_ID", "bad_good")) // 无标签样本不可用
      .dropDuplicates("CUST_ID")
    // GENDER 中的 'X' 作为独立类别保留，不做处理
    (moneyCols ++ countCols).foldLeft(joined) { (df, c) =>
      df.withColumn(c, greatest(coalesce(col(c).cast("double"), lit(0.0)), lit(0.0)))
    }.withColumn("label", col("bad_good").cast("double"))
  }

  /** 行内特征：只用到客户自身的字段，与标签和其他样本无关，可以在划分前计算 */
  private def addFeatures(cleaned: DataFrame): DataFrame = {
    val netFlow = col("CR_AMT") - col("DR_AMT")
    moneyCols.foldLeft(cleaned)((df, c) => df.withColumn(s"${c}_log", log1p(col(c))))
      .withColumn("lost_rate", when(col("CUST_ACCOUNT_OPEN_CNT") === 0, 0.0)
        .otherwise(col("CUST_ACCOUNT_LOST_CNT") / col("CUST_ACCOUNT_OPEN_CNT")))
      .withColumn("debt_ratio", col("CUST_DEBT_AMT") / (col("CUST_AUM") + 1.0))
      .withColumn("txn_cnt", col("DR_CNT") + col("CR_CNT"))
      .withColumn("net_flow_log", signum(netFlow) * log1p(abs(netFlow)))
      .withColumn("has_debt", when(col("CUST_DEBT_AMT") > 0, 1.0).otherwise(0.0))
      .withColumn("saving_share",
        when(col("CUST_AUM") > 0, col("CUST_SAVING_AMT") / col("CUST_AUM")).otherwise(0.0))
      .withColumn("prod_per_acct", col("CUST_PRODUCT_CNT") / (col("CUST_ACCOUNT_CNT") + 1.0))
  }

  /**
   * 7:3 划分。randomSplit 的结果依赖分区划分；orderBy 的范围分区边界由采样决定、每次运行可能不同，
   * 因此先收敛到单分区并按客户号排序，使输入完全确定，保证同一 seed 下划分结果可复现。
   */
  private def split(df: DataFrame, seed: Long): (DataFrame, DataFrame) = {
    val Array(train, test) = df.repartition(1).sortWithinPartitions("CUST_ID")
      .randomSplit(Array(0.7, 0.3), seed)
    (train.repartition(8).cache(), test.repartition(8).cache())
  }

  /**
   * 机构号有 687 个取值，不宜 one-hot，改为平滑目标编码；编码只用训练集统计，防止测试集标签泄漏。
   * 训练集另按类别频率的反比设置样本权重，应对类别不均衡（坏客户约 1.7%）。
   */
  private def encodeOrgAndWeight(train: DataFrame, test: DataFrame): (DataFrame, DataFrame) = {
    val prior = train.agg(avg("label")).first().getDouble(0)
    val orgStats = train.groupBy("OPEN_ORG_NUM")
      .agg(sum("label").as("org_bad"), count(lit(1)).as("org_n"))
      .select(col("OPEN_ORG_NUM"),
        ((col("org_bad") + lit(OrgSmoothing * prior)) / (col("org_n") + lit(OrgSmoothing))).as("org_bad_rate"),
        log1p(col("org_n")).as("org_size_log"))

    def encode(df: DataFrame): DataFrame =
      df.join(broadcast(orgStats), Seq("OPEN_ORG_NUM"), "left")
        .na.fill(Map("org_bad_rate" -> prior, "org_size_log" -> 0.0))

    val total = train.count().toDouble
    val positives = train.filter(col("label") === 1.0).count().toDouble
    val posWeight = total / (2 * positives)
    val negWeight = total / (2 * (total - positives))
    println(f"[Task3] positives=$positives%.0f posWeight=$posWeight%.3f negWeight=$negWeight%.3f")

    val weighted = encode(train)
      .withColumn("weight", when(col("label") === 1.0, posWeight).otherwise(negWeight))
    (weighted.cache(), encode(test).cache())
  }

  /** 两个模型共用的特征阶段：类别列编码 + 特征拼接，输出 rawFeatures */
  private def featureStages: Array[PipelineStage] = {
    val indexer = new StringIndexer().setInputCols(Array("IDF_TYP_CD", "GENDER"))
      .setOutputCols(Array("idf_idx", "gender_idx")).setHandleInvalid("keep")
    val oneHot = new OneHotEncoder().setInputCols(Array("idf_idx", "gender_idx"))
      .setOutputCols(Array("idf_vec", "gender_vec")).setHandleInvalid("keep")
    val numeric = moneyCols.map(c => s"${c}_log") ++ countCols ++ derivedCols
    val assembler = new VectorAssembler()
      .setInputCols((numeric ++ Seq("idf_vec", "gender_vec")).toArray).setOutputCol("rawFeatures")
    Array(indexer, oneHot, assembler)
  }

  /** 基线：加权逻辑回归（需要标准化） */
  private def lrStages: Array[PipelineStage] = {
    val scaler = new StandardScaler().setInputCol("rawFeatures").setOutputCol("features")
    val lr = new LogisticRegression()
      .setLabelCol("label").setFeaturesCol("features").setWeightCol("weight")
      .setMaxIter(200).setRegParam(0.001).setElasticNetParam(0.0)
    featureStages ++ Array[PipelineStage](scaler, lr)
  }

  /** 提交模型：加权梯度提升树 */
  private def gbtStages(seed: Long): Array[PipelineStage] = {
    val gbt = new GBTClassifier()
      .setLabelCol("label").setFeaturesCol("rawFeatures").setWeightCol("weight")
      .setMaxIter(120).setMaxDepth(5).setStepSize(0.1).setSubsamplingRate(0.8)
      .setFeatureSubsetStrategy("sqrt").setMinInstancesPerNode(20).setSeed(seed)
    featureStages :+ gbt
  }

  /** 对测试集打分，p1 为预测成坏客户的概率 */
  private def predict(model: PipelineModel, test: DataFrame): DataFrame =
    model.transform(test).withColumn("p1", vector_to_array(col("probability")).getItem(1)).cache()

  /** 默认阈值 0.5 下的 ROC-AUC、PR-AUC、混淆矩阵及其派生指标 */
  private def evaluate(name: String, pred: DataFrame): Seq[String] = {
    // 默认按约 1000 个分箱近似计算，箱边界随分区变化；numBins=0 表示不分箱，AUC 精确且可复现
    val evaluator = new BinaryClassificationEvaluator()
      .setLabelCol("label").setRawPredictionCol("rawPrediction").setNumBins(0)
    val rocAuc = evaluator.setMetricName("areaUnderROC").evaluate(pred)
    val prAuc = evaluator.setMetricName("areaUnderPR").evaluate(pred)

    val confusion = pred.groupBy("label", "prediction").count().collect()
      .map(r => (r.getDouble(0), r.getDouble(1)) -> r.getLong(2)).toMap.withDefaultValue(0L)
    val (tp, tn) = (confusion((1.0, 1.0)), confusion((0.0, 0.0)))
    val (fp, fn) = (confusion((0.0, 1.0)), confusion((1.0, 0.0)))
    val precision = ratio(tp, tp + fp)
    val recall = ratio(tp, tp + fn)
    val f1 = if (precision + recall == 0) 0.0 else 2 * precision * recall / (precision + recall)
    val accuracy = ratio(tp + tn, tp + tn + fp + fn)

    Seq(s"model=$name", f"ROC_AUC=$rocAuc%.6f", f"PR_AUC=$prAuc%.6f",
      s"TP=$tp", s"TN=$tn", s"FP=$fp", s"FN=$fn",
      f"Precision=$precision%.6f", f"Recall=$recall%.6f", f"F1=$f1%.6f", f"Accuracy=$accuracy%.6f")
  }

  /** 不同阈值下的 Precision / Recall（风险初筛可按审核人力选择阈值） */
  private def thresholdTable(pred: DataFrame): Seq[String] = Thresholds.map { t =>
    def countIf(cond: Column): Column = sum(when(cond, 1).otherwise(0))
    val (flagged, bad) = (col("p1") >= t, col("label") === 1.0)
    val r = pred.agg(countIf(flagged && bad), countIf(flagged && !bad), countIf(!flagged && bad)).first()
    val (tp, fp, fn) = (r.getLong(0), r.getLong(1), r.getLong(2))
    f"threshold=$t%.1f TP=$tp FP=$fp FN=$fn Precision=${ratio(tp, tp + fp)}%.4f Recall=${ratio(tp, tp + fn)}%.4f"
  }

  /** GBT 特征重要性前 n 名，特征名取自 rawFeatures 列的元数据 */
  private def topFeatures(model: PipelineModel, pred: DataFrame, n: Int): Seq[String] = {
    val gbt = model.stages.last.asInstanceOf[GBTClassificationModel]
    val names = AttributeGroup.fromStructField(pred.schema("rawFeatures")).attributes.get
      .map(_.name.getOrElse("?"))
    gbt.featureImportances.toArray.zip(names).sortBy(-_._1).take(n)
      .map { case (v, name) => f"importance $name=$v%.4f" }.toSeq
  }

  /** ROC / PR 曲线点（mllib 的 BinaryClassificationMetrics，仍属 Spark MLlib） */
  private def curves(pred: DataFrame): BinaryClassificationMetrics = {
    val scoreAndLabels = pred.select("p1", "label").rdd.map(r => (r.getDouble(0), r.getDouble(1)))
    new BinaryClassificationMetrics(scoreAndLabels, CurveBins)
  }

  private def tabbed(point: (Double, Double)): String = s"${point._1}\t${point._2}"

  private def ratio(part: Long, whole: Long): Double = if (whole == 0) 0.0 else part.toDouble / whole
}
