# 实验4：Spark 编程

## 一、实验环境

| 项目 | 版本 / 配置 |
| --- | --- |
| 操作系统 | macOS (Apple Silicon) |
| JDK | OpenJDK 17.0.20 |
| Spark | 4.0.5（spark-4.0.5-bin-hadoop3，Scala 2.13.16） |
| 构建工具 | Maven 3.9.16 + scala-maven-plugin 4.9.2 |
| 运行模式 | Spark Standalone 集群：1 Master + 1 Worker（4 核 / 6 GB），client 模式提交 |
| 监控 | Master Web UI（8080）+ History Server（18080，开启 event log） |

数据集与实验3相同：`customer_profile.csv`（10 列）与 `customer_finance.csv`（12 列），各 285,285 条记录，无缺失值，CUST_ID 一一对应。

## 二、仓库结构与运行方式

```
lab4/
├── src/main/scala/lab4/
│   ├── Common.scala        # 共用：表结构、显式 schema 读 CSV、结果写出
│   ├── Task1RDD.scala      # 任务1：RDD 编程
│   ├── Task2SQL.scala      # 任务2：Spark SQL 编程
│   └── Task3ML.scala       # 任务3：Spark ML 编程
├── target/lab4.jar         # 打包好的 jar（target 下只保留 jar）
├── output/                 # 运行结果：result1_1 … result3（Spark 输出目录）
│   └── metrics3, roc3, roc3_lr, pr3   # 任务3 的评估指标与曲线点
├── scripts/
│   ├── start_cluster.sh / stop_cluster.sh   # 启停 Standalone 集群与 History Server
│   ├── run_all.sh          # spark-submit 依次提交三个任务并整理输出
│   ├── plot_curves.py      # 绘制 ROC / PR 曲线
│   └── make_report_pdf.py  # 由 README.md 生成 PDF 报告
├── docs/screenshots/       # Web UI 截图
├── docs/figures/           # ROC / PR 曲线图
├── pom.xml
├── README.md               # 本实验报告
└── 实验4_实验报告.pdf
```

```bash
mvn package                                # 生成 target/lab4.jar
./scripts/start_cluster.sh                 # 启动 Master / Worker / History Server
DATA_DIR=/path/to/csv ./scripts/run_all.sh # 默认读取仓库上级目录中的两个 CSV
pip install matplotlib reportlab pillow    # 画图与生成 PDF 所需
python3 scripts/plot_curves.py             # 生成 docs/figures/roc_pr.png
python3 scripts/make_report_pdf.py         # 生成 PDF 报告（使用 macOS 自带字体）
```

每个任务的提交命令形如：

```bash
spark-submit --master spark://localhost:7077 --class lab4.Task1RDD \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://$PWD/spark-events \
  target/lab4.jar file:///.../customer_profile.csv file:///.../customer_finance.csv file:///.../work
```

## 三、任务1：Spark RDD 编程

### 3.1 文件合并（result1_1）

**设计思路：** 两个文件分别用 `textFile` 读入，去除 UTF-8 BOM（文件首行带有 `\uFEFF`）和表头，再 `map` 成 `(CUST_ID, 其余字段数组)` 的 PairRDD。之后用 `profile.join(finance)` 按 CUST_ID 做内连接，并把 `CUST_ID + profile 9 列 + finance 11 列` 拼成 21 个字段，按客户号排序后以制表符分隔写出。

字段顺序：`CUST_ID OPEN_ORG_NUM IDF_TYP_CD GENDER bad_good CUST_ACCOUNT_CNT CUST_PRODUCT_CNT CUST_TENURE_MONTHS CUST_ACCOUNT_OPEN_CNT CUST_ACCOUNT_LOST_CNT CUST_AUM CUST_ASSET_AMT CUST_DEBT_AMT CUST_SAVING_AMT CUST_FINA_AMT CUST_FOND_AMT CUST_NADEBT_AMT DR_AMT DR_CNT CR_AMT CR_CNT`

**运行结果：** 共 285,285 行，每行 21 个字段。前 3 行如下（文件中每个客户占一行、以制表符分隔，这里为便于阅读把资金类字段折到第二行）：

```
1000000024  1101  ZR01  2  0  34   8  0  36   2
    1940264.01  1940264.01  220403.03  1940264.01          0         0  0  725613.35   6  605444.87   4
1000000515  0602  ZR01  1  0   5   5  0   5   0
     318911.09   318911.09          0    70177.28  248733.81         0  0          0   0  311426.85   1
1000003231  0602  ZR01  2  1  16  14  0  42  26
     258547.65   258547.65          0    188565.1          0  69982.55  0   917332.1  10  895896.22  10
```

### 3.2 各开户机构客户数量以及资产统计（result1_2）

**设计思路：** 按题意“根据新文件中的数据”统计，程序重新读入 result1_1。每行映射为 `(OPEN_ORG_NUM, (1, 资产, 负债, 是否逾期))`，用 `reduceByKey` 逐分量累加。金额用 `BigDecimal` 累加，避免 Double 求和产生误差，最后保留两位小数，按机构号排序输出。总资产取 `CUST_ASSET_AMT`，它与 `CUST_AUM` 完全相同。

输出格式：`<开户机构编号>\t<客户数量>,<总资产>,<总负债>,<个贷逾期客户数>`，共 687 个机构，前 5 行：

```
0101	1241,293699077.32,131735191.75,54
0102	1291,145005184.42,86872554.62,60
0103	1359,344489868.10,159727200.50,67
0104	496,79841481.26,91719003.86,35
0105	1249,246585519.65,210368927.71,38
```

### 3.3 活跃客户分析（result1_3）

**设计思路：** 对每个客户判断 `DR_CNT + CR_CNT >= 1 且 CUST_PRODUCT_CNT >= 2` 是否成立，映射为 `(机构, (是否活跃, 1))`，再 `reduceByKey` 汇总出活跃数和总数并计算占比。排序键为 `(-占比, -活跃数, 机构号)`：占比相同时按活跃数、机构号依次比较，保证输出顺序确定。

前 10 行：

| 开户机构 | 活跃客户数 | 客户总数 | 活跃占比 |
| --- | --- | --- | --- |
| 1836 | 1 | 1 | 100.00% |
| 0335 | 225 | 327 | 68.81% |
| 0334 | 99 | 178 | 55.62% |
| 0337 | 36 | 73 | 49.32% |
| 4602 | 179 | 378 | 47.35% |
| 2612 | 124 | 265 | 46.79% |
| 0338 | 86 | 184 | 46.74% |
| 0336 | 64 | 138 | 46.38% |
| 2614 | 14 | 31 | 45.16% |
| 0331 | 97 | 216 | 44.91% |

机构 1836 只有 1 个客户，所以占比为 100%。这说明占比排序同样会受小样本影响，2.1 中“客户数不少于 100”的过滤正是为了解决这类问题。

## 四、任务2：Spark SQL 编程

**设计思路：** 用显式 `StructType` 读取 CSV。`OPEN_ORG_NUM` 按字符串读，以保留前导 0；金额列用 `DECIMAL(20,2)`，保证求和、求平均精确；`header=true` 会跳过带 BOM 的表头。两表注册为临时视图后，通过 SQL `JOIN` 得到视图 `customer` 并缓存，三个查询都复用它。

### 4.1 各机构户均资产排名（result2_1）

```sql
SELECT OPEN_ORG_NUM, COUNT(*) AS cust_cnt, CAST(ROUND(AVG(CUST_AUM), 2) AS DECIMAL(20,2)) AS avg_aum
FROM customer GROUP BY OPEN_ORG_NUM
HAVING COUNT(*) >= 100
ORDER BY avg_aum DESC, OPEN_ORG_NUM LIMIT 10
```

| 开户机构 | 客户数 | 户均 AUM |
| --- | --- | --- |
| 6701 | 127 | 909804.03 |
| 5301 | 263 | 891565.50 |
| 5901 | 113 | 805487.84 |
| 4701 | 266 | 790580.88 |
| 2606 | 310 | 722807.57 |
| 0719 | 155 | 716498.57 |
| 1514 | 150 | 702887.46 |
| 2906 | 183 | 619976.79 |
| 2108 | 326 | 568770.44 |
| 2707 | 106 | 549226.14 |

### 4.2 每类证件类型的资产前 3 名客户（result2_2）

```sql
SELECT IDF_TYP_CD, CUST_ID, CUST_AUM FROM (
  SELECT IDF_TYP_CD, CUST_ID, CUST_AUM,
         ROW_NUMBER() OVER (PARTITION BY IDF_TYP_CD ORDER BY CUST_AUM DESC, CUST_ID) AS rn
  FROM customer) t
WHERE rn <= 3 ORDER BY IDF_TYP_CD, rn
```

这里用 `ROW_NUMBER` 而不用 `RANK`，以保证每类最多 3 条；AUM 相同时按客户号打破平局。18 种证件类型全部输出，共 51 行。其中 **ZR12 只有 2 名客户、ZR14 只有 1 名客户**，这两类按实际人数输出（16×3 + 2 + 1 = 51）。

部分结果：

| 证件类型 | 客户号 | AUM |
| --- | --- | --- |
| ZR01 | 1242394632 | 146378364.69 |
| ZR01 | 1290208581 | 146155039.83 |
| ZR01 | 1084103448 | 135430560.39 |
| ZR02 | 1346889960 | 339200.24 |
| ZR02 | 1500189060 | 295387.49 |
| ZR02 | 1340420227 | 132082.66 |
| ZR11 | 1175131573 | 35132833.28 |
| ZR12 | 1353789763 | 132957.22 |
| ZR12 | 1335347705 | 452.79 |
| ZR14 | 1112399225 | 7927.29 |
| ZR21 | 1115491014 | 49992017.96 |
| … | … | （完整 51 行见 output/result2_2） |

### 4.3 产品持有档位与客户质量画像（result2_3）

用 `CASE WHEN` 把 `CUST_PRODUCT_CNT` 分为 5 档。单个客户的流失率为 `CASE WHEN CUST_ACCOUNT_OPEN_CNT = 0 THEN 0 ELSE LOST/OPEN END`；坏客户率为 `AVG(bad_good)`；户均流失率是先算每个客户的流失率、再取平均。

| 档位 | 客户数 | 坏客户率 | 户均 AUM | 户均流失率 |
| --- | --- | --- | --- | --- |
| 0-1 | 90912 | 3.06% | 35730.06 | 15.50% |
| 2-3 | 82121 | 0.95% | 75606.77 | 13.03% |
| 4-5 | 60910 | 0.91% | 156080.64 | 17.69% |
| 6-8 | 43820 | 1.21% | 408060.88 | 33.74% |
| 9-16 | 7522 | 3.04% | 776314.22 | 48.27% |

**分析：** 户均 AUM 随产品数单调上升。坏客户率则呈 **U 形**：持有 0～1 个产品的客户（与银行关系浅）和持有 9～16 个产品的客户（账户频繁开销、流失率高达 48%）坏客户率都在 3% 左右，约为中间档的 3 倍。这表明产品数是一个非线性的风险信号，树模型更容易刻画这种关系（见任务3的特征重要性）。

## 五、任务3：Spark ML 编程

### 5.1 数据清洗

1. 两表按 `CUST_ID` 内连接，丢弃无标签样本并按客户号去重（本数据集中两项实际均为 0 条）。
2. 删除 `CUST_TENURE_MONTHS`（全为 0 的常量列），删除 `CUST_ASSET_AMT`（与 `CUST_AUM` 完全相同，只保留 `CUST_AUM`）。
3. 金额、次数类字段统一转为 double，缺失值填 0，负值截断为 0。
4. `GENDER` 中的 `X`（1,113 条）作为独立类别保留，不作删除处理。

### 5.2 特征工程

| 类别 | 特征 |
| --- | --- |
| 金额（对数化 log1p） | CUST_AUM、CUST_DEBT_AMT、CUST_SAVING_AMT、CUST_FINA_AMT、CUST_FOND_AMT、CUST_NADEBT_AMT、DR_AMT、CR_AMT |
| 计数 | CUST_ACCOUNT_CNT、CUST_PRODUCT_CNT、CUST_ACCOUNT_OPEN_CNT、CUST_ACCOUNT_LOST_CNT、DR_CNT、CR_CNT |
| 派生 | 流失率 lost_rate、负债/资产比 debt_ratio、交易次数 txn_cnt、净流入 net_flow_log、是否有负债 has_debt、储蓄占比 saving_share、户均产品数 prod_per_acct |
| 类别 | IDF_TYP_CD、GENDER：StringIndexer + OneHotEncoder（handleInvalid=keep） |
| 机构 | OPEN_ORG_NUM 有 687 个取值，不宜 one-hot。改为**只用训练集**计算平滑目标编码 `(坏客户数 + 50·先验) / (客户数 + 50)` 和机构规模 `log1p(客户数)`；测试集中没出现过的机构用先验坏客户率填充，避免标签泄漏 |

### 5.3 模型与训练

* **数据划分：** `randomSplit(Array(0.7, 0.3), seed = 2025)`，**randomSeed = 2025**。得到训练集 199,830 条（坏客户 3,425），测试集 85,455 条（坏客户 1,459）。
* **可复现性处理：** `randomSplit` 的结果依赖上游分区。调试时发现，直接 `orderBy` 后再划分，两次运行的训练集大小不同（199,873 和 199,837），原因是范围分区的边界由采样决定。现在先 `repartition(1).sortWithinPartitions("CUST_ID")` 固定输入，再做划分。验证结果：local 模式与 Standalone 集群分别运行，划分、预测结果和全部指标完全一致。
* **类别不均衡：** 坏客户只占约 1.7%，因此用 `weightCol` 按类别频率的反比加权：正例权重 29.17，负例权重 0.509。
* **主模型：** `GBTClassifier`（maxIter=120, maxDepth=5, stepSize=0.1, subsamplingRate=0.8, featureSubsetStrategy=sqrt, minInstancesPerNode=20, seed=2025）。
* **基线模型：** `LogisticRegression`（StandardScaler 标准化，regParam=0.001）。
* 两个模型都封装成 `Pipeline`（StringIndexer → OneHotEncoder → VectorAssembler → [StandardScaler] → 模型），只在训练集上 fit。

### 5.4 测试集结果（result3）

result3 的格式为 `<客户号>\t<预测结果>\t<实际结果>`，共 85,455 行，由 GBT 模型在默认阈值 0.5 下给出。前 5 行如下：

```
1000003231	1	1
1000004314	1	0
1000031501	1	0
1000040320	1	0
1000099871	1	0
```

测试集上的评估指标：

| 指标 | GBT（提交模型） | 逻辑回归（基线） |
| --- | --- | --- |
| ROC-AUC | **0.8210** | 0.7908 |
| PR-AUC | **0.0945** | 0.0602 |
| TP | 1059 | 1042 |
| TN | 64437 | 61772 |
| FP | 19559 | 22224 |
| FN | 400 | 417 |
| Precision | 0.0514 | 0.0448 |
| Recall | **0.7258** | 0.7142 |
| F1 | 0.0959 | 0.0843 |
| Accuracy | 0.7664 | 0.7351 |

ROC-AUC 与 PR-AUC 由 `BinaryClassificationEvaluator` 计算，混淆矩阵由预测结果分组计数得到，均使用 Spark 完成。该评估器默认把得分合并成约 1000 个分箱近似计算，箱边界还会随分区变化：GBT 的 PR-AUC 近似值为 0.0915，精确值为 0.0945。因此这里设 `numBins=0`，不分箱，直接求精确值。

![图 1　测试集上的 ROC 与 PR 曲线](docs/figures/roc_pr.png)

**不同阈值下的 GBT 表现**（可按审核人力调整阈值）：

| 阈值 | TP | FP | FN | Precision | Recall |
| --- | --- | --- | --- | --- | --- |
| 0.3 | 1250 | 33123 | 209 | 0.0364 | 0.8568 |
| 0.5 | 1059 | 19559 | 400 | 0.0514 | 0.7258 |
| 0.7 | 738 | 9291 | 721 | 0.0736 | 0.5058 |
| 0.8 | 486 | 4135 | 973 | 0.1052 | 0.3331 |
| 0.9 | 140 | 723 | 1319 | 0.1622 | 0.0960 |

**特征重要性前 8：** org_bad_rate 0.228、CUST_PRODUCT_CNT 0.091、org_size_log 0.071、prod_per_acct 0.070、CUST_AUM_log 0.065、CUST_SAVING_AMT_log 0.060、CUST_ACCOUNT_CNT 0.041、CUST_ACCOUNT_LOST_CNT 0.041。

**结果分析：**
* GBT 的 ROC-AUC 为 0.82，排序能力明显好于逻辑回归。PR-AUC 为 0.094，约为随机基线（正例占比 0.0171）的 5.5 倍。
* 正负样本约 1:57，所以 Precision 普遍偏低。作为“风险初筛”模型，默认阈值下召回了 72.6% 的坏客户，同时排除了约 77% 的好客户，适合作为人工复核前的第一道过滤。如果审核资源有限，可以把阈值提高到 0.8～0.9，换取约 2～3 倍的精确率。
* 机构维度的历史坏账率是最重要的特征，其次是产品持有数，这与任务 2.3 中 U 形的坏客户率分布一致。

## 六、Web 页面截图

截图取自 2026-11-29 的 Standalone 集群运行。之后整理过代码结构，用新代码在集群上重跑，全部 result 文件的内容与该次运行一致。

**Spark Master UI：** 1 个 Worker 存活，3 个应用全部 FINISHED。

![图 2　Spark Master 页面](docs/screenshots/01_master_ui.png)

**History Server：** 三个应用的运行记录。

![图 3　History Server 页面](docs/screenshots/02_history_server.png)

**任务1（RDD）的 Jobs 页面与 Job 详情：**

![图 4　任务1 的 Jobs 页面](docs/screenshots/03_task1_jobs.png)

![图 5　任务1 文件合并 Job 的 DAG 与 Stage](docs/screenshots/04_task1_dag.png)

**任务2（SQL）的 Jobs 与 SQL 页面：**

![图 6　任务2 的 Jobs 页面（部分）](docs/screenshots/05_task2_jobs.png)

![图 7　任务2 的 SQL 页面](docs/screenshots/06_task2_sql.png)

**任务3（ML）的 Jobs 与 Executors 页面：**

![图 8　任务3 的 Jobs 页面（部分）](docs/screenshots/07_task3_jobs.png)

![图 9　任务3 的 Executors 页面](docs/screenshots/08_task3_executors.png)

## 七、不足与改进

1. **性能：**
   * 任务1在写出 result1_1 后又重新读入，这是为了满足“根据新文件统计”的要求。如果只追求效率，可以直接复用缓存的 `merged` RDD，省掉一次磁盘读写。
   * RDD 的 `join` 会对两表各做一次 shuffle。本实验只 join 一次，事先用 `HashPartitioner` 分区同样要 shuffle，并不会更快；如果之后还要按 CUST_ID 多次 join，可以先 `partitionBy` 并缓存，让后续的 join 变成窄依赖。
   * 任务1、2目前用 `coalesce(1)` 写出单个文件，方便查看；数据量很大时应保留多分区并行写出。
   * 任务3为保证可复现，在划分前把数据收敛到单分区。几十万行时代价很小，但在大数据量下会成为瓶颈，可以改为基于 `hash(CUST_ID, seed)` 的确定性划分。
2. **扩展性：**
   * 目前读的是本地文件（`file://`），且只有单机单 Worker。迁移到 HDFS 或 YARN 时只需修改路径和 `--master`，代码不用改。
   * 机构目标编码使用 broadcast join，机构数增长到很大时需要改为普通 join。
3. **模型：**
   * 目前没有做超参数搜索。可以在训练集内用 `CrossValidator` 或 `TrainValidationSplit`，以 PR-AUC 为指标调优 maxDepth、maxIter 等参数。
   * 可以尝试 `RandomForestClassifier`、`FMClassifier`，或用欠采样、集成方法处理不均衡。
   * 目标编码只在训练集上整体计算，用 K 折 out-of-fold 编码能进一步降低过拟合。
   * 换用 seed=1 和 42 重跑，GBT 的 ROC-AUC 分别为 0.816 和 0.824，PR-AUC 分别为 0.100 和 0.106；seed=2025 时为 0.821 和 0.094。评估结果受划分影响，最好用交叉验证给出均值和方差。
