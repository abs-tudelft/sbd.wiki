# Introduction
We aim to process the whole GDELT dataset, scaling the application using AWS (Amazon Web Services) EMR with the implementation created in the first laboratory. In that laboratory, we have used both the RDD and the Dataset APIs. However, for this second lab, we have chosen to use the Dataset implementation, as it proved to be faster for larger amounts of data.

The AWS suggested optimizations, which can be found [here](https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/), proved to be very useful.

In this report, we had to use the performance metric defined in the previous lab, in which _t_ is the execution time, in seconds, and _r_ is the max amount of RAM used, in gigabytes:

![Performance model](https://i.imgur.com/nM7wcgW.png)

# Configurations and results

To get to know if our application was able to run in cluster mode, we decided to benchmark it using 1 c4.8xlarge master node and **3 c4.8xlarge core nodes**. The results are in the following table:

| # Segments | RDD execution time (s) | Dataset execution time (s) |
|------------|------------------------|----------------------------|
| 1000       | 59.2                   | 68.6                       |
| 5000       | 204.8                  | 196.8                      |

Assuming that the execution time scales linearly with the number of segments, using the Dataset implementation it would take 80 minutes to process the entire dataset.

The next step was to analyze how the application behaved with 10000 and 50000 segments.

For **10000 segments**, we run **10 c5.4xlarge** core nodes in **262 seconds**, or 4 minutes and 22 seconds.

However, when we tried to process **50000 segments** the cluster would crash in every attempt.

![Method collect() failing due to the driver not having enough memory](https://i.imgur.com/x3Oasq6.png)
In some cases we would also get the following error: *Container [pid=14060,containerID=container_1570453815069_0001_02_000001] is running beyond physical memory limits. Current usage: 1.4 GB of 1.4 GB physical memory used; 3.6 GB of 6.9 GB virtual memory used. Killing container.*

After analyzing the logs, we saw that the problem was that the driver was running out of memory. Thus, we **increased the driver memory to 4GB** and we were able to parse the **50000** segments in **853** seconds using **19 c4.8xlarge core nodes**.

Next, we decided to have a try with the whole dataset:
The following results were obtained using a cluster with 1 c4.8xlarge master node and 19 c4.8xlarge ($0.512 spot price) core nodes:
- **342 seconds**, optimizations: replace .collect() by .first(), spark.driver.memory: 6000MB, spark.driver.memoryOverhead: 1000MB, spark.executor.cores: 5, use G1GC as the garbage collector, spark.executor.instances: 132, spark.default.parallelism: 1320, spark.executor.memory: 6000MB, yarn.nodemanager.vmem-check-enabled: false, yarn.nodemanager.pmem-check-enabled: false;
- **341 seconds**, optimizations: Same as before, but added "spark.serializer": "org.apache.spark.serializer.KryoSerializer"

Therefore, we have not measured any significant impact on the overall execution time by using the kryo serializer.

The following graphs represent the CPU and Memory utilization when processing the entire dataset using all the optimizations mentioned above.
![CPU utilization processing the entire dataset](https://i.imgur.com/eZRnLCa.png)
![Memory utilization processing the entire dataset](https://i.imgur.com/QoK09Gq.png)

**Performance** = `p = 3.6*10^5 / (341 * ln(800)) = 157.93`

As we can see, the CPU reached a peak of 83% utilization, but we are only peaking at 800GB out of 1200GB of memory. Thus, we increased the driver and executor's memory and measured the performance.

Increasing the executor and driver **memory from 6000MB to 7000MB** resulted in execution time of 361 seconds, thus 20 seconds **slower** than before.
The CPU Utilization peaked at 73% (10% lower than before)
![CPU utilization](https://i.imgur.com/vDmi4Fx.png)

The RAM utilization peaked at 600 GB (110GB lower than before)
![RAM utilization](https://i.imgur.com/ZxHHuAe.png)

**Performance** = `p = 3.6*10^5 / (361 * ln(600)) = 155.9`

We think that that the application runs slower because there was effectively not enough physical memory to fulfill the requested memory per executor.

Out of curiosity, we decided to parse the dataset using a lower amount of memory: 5000MB per executor and driver.

**Results**:
- Execution time: 345 seconds
- Peak CPU: 81.6%
- Peak RAM: 730GB

**Performance** = `p = 3.6*10^5 / (345 * ln(730)) = 158.26`

Consequently, the last configuration of memory (5000MB per executor), although not the fastest, performs the best according to our performance model.


We also benchmarked this job using the latest c5 (compute-optimized), m5 (general purpose) and r5 (memory-optimized) nodes which are all substantially cheaper than the c4.8xlarge ($0.512 spot price).
Using the AWS suggested spark configurations, we have calculated:

For **19 c5.4xlarge** (16vCore, 32GB RAM, $0.266 spot price):
* Number of executors per instance = (16 - 1)/ 5 = 3
* spark.executors.cores = 5 (vCPU)
* spark.driver.cores = 5
* spark.executors.memory =  9
* spark.executor.memoryOverhead = 1
* spark.driver.memory = 9
* spark.executor.instances = 56
* spark.default.parallelism = 560

**Results**:
* Exec time: 700s
* CPU peak: 52.7%
* Memory peak: 312GB out of 608GB

**Performance** = `p = 3.6*10^5 / (700 * ln(312)) = 89.55`

![c5.4xlarge CPU utilization](https://i.imgur.com/GFwxekq.png)
![c5.4xlarge RAM utilization](https://i.imgur.com/vuMdnik.png)

For **19 m5.4xlarge** (16vCore, 64GB RAM, $0.287 spot price):
* Number of executors per instance = (16 - 1)/ 5 = 3
* spark.executors.cores = 5 (vCPU)
* spark.driver.cores = 5
* spark.executors.memory =  0.9 * 64/3 = 19
* spark.executor.memoryOverhead = 0.1 * 64/3 = 2
* spark.driver.memory = 19
* spark.executor.instances = 56
* spark.default.parallelism = 560

**Results**:
* Exec time: 748s
* CPU peak: 54.3%
* Memory peak: 300GB out of 1200GB

**Performance** = `p = 3.6*10^5 / (748 * ln(300)) = 84.38`

![m5.4xlarge CPU utilization](https://i.imgur.com/51yZBQY.png)
![m5.4xlarge RAM utilization](https://i.imgur.com/962cNPf.png)

For **19 r5.4xlarge** (16vCore, 128GB RAM, $0.350 spot price):
* Number of executors per instance = (16 - 1)/ 5 = 3
* spark.executors.cores = 5 (vCPU)
* spark.driver.cores = 5
* spark.executors.memory =  0.9 * 128/3 = 38
* spark.executor.memoryOverhead = 4
* spark.driver.memory = 38
* spark.executor.instances = 56
* spark.default.parallelism = 560

**Results**:
We were not able to run due to AWS not being able to provide us a cluster with 19 r5 instances.

### Other optimizations
#### Optimize Kryo Serialization
We experimented with setting the initial Kryo serialization buffer size to 1M and the max size to 1024M, but this increased the execution time to 362s. Therefore, we decided to revert these changes and keep the default values.

#### RDD.Compress
The next step was to set the spark.rdd.compress flag to false. We expect a performance increase since compression takes CPU time and we only have 1 wide dependency, so there is not much data being transferred over the nodes network.
**Results**:
- Execution time: 367s
- CPU peak: 73.2%
- RAM peak: 668 GB

**Performance** = `p = 3.6*10^5 / (367 * ln(668)) = 150.81`

![CPU utilization with spark.rdd.compress set to false](https://i.imgur.com/Elovips.png)
![RAM utilization with spark.rdd.compress set to false](https://i.imgur.com/UZuDXBk.png)

So, disabling compression of the RDDs harms the performance of our application.

#### Printing the results
However, as we said before, the results obtained do not include collecting and printing all the data. Therefore, we decided to rerun the application using `collect().foreach(println)`.

**Results**:
- Execution Time: 19min (1140s)
- Peak CPU: 87.4%
- Peak RAM: 1040G

**Performance** = `p = 3.6*10^5 / (1140 * ln(1040)) = 45.46`

![Collect CPU Peak](https://i.imgur.com/sW6rwgf.png)
![Collect RAM Peak](https://i.imgur.com/NPm8USr.png)
![Collect Stages](https://i.imgur.com/0ynNv3E.png)
In the image above, we can see that the processing time is still around 5 minutes, but the collect stage took 13 minutes to execute.

Looking for more improvements, we decided to try using `.foreachPartition` instead of `.collect`.

**Results**:
- Execution Time: 16.9min (1015s)
- Peak CPU: 85.6%
- Peak RAM: 1052G

**Performance** = `p = 3.6*10^5 / (1015 * ln(1052)) = 50.97`

![foreach partition CPU](https://i.imgur.com/rQFJHb8.png)
![ForeachPartition RAM](https://i.imgur.com/K3p6qH2.png)
![ForeachPartition Stages](https://i.imgur.com/UcsHew1.png)

We cut 2 min just by replacing `.collect` by `.foreachPartition`.

# Conclusions
- The best performance achieved printing only the first element of the result was 158.26;
- The best performance achieved printing all the results was 50.97;
- Merging the results together and printing them can take a lot more time than the real processing of the data;
- Spark can easily be optimized to run a lot faster just by setting some default configurations;
- Kryo serialization does not have a significant impact on the processing stage, probably because our dataset implementation had only 1 wide dependency.
- Do not use ``.collect`` with large datasets. Use `.foreachPartition` instead.
- Our performance model would have been better if it considered the cluster price.

## Final AWS Cluster Configuration for 19 c4.8xlarge core nodes
```javascript
[
    {
        "classification": "yarn-site",
        "properties": {
            "yarn.nodemanager.pmem-check-enabled": "false",
            "yarn.nodemanager.vmem-check-enabled": "false"
        }
    },
    {
        "classification": "spark",
        "properties": {
            "maximizeResourceAllocation": "false"
        }
    },
    {
        "classification": "spark-defaults",
        "properties": {
            "spark.executor.memory": "6000M",
            "spark.driver.memory": "6000M",
            "spark.yarn.scheduler.reporterThread.maxFailures": "5",
            "spark.driver.memoryOverhead": "1000M",
            "spark.executor.heartbeatInterval": "60s",
            "spark.rdd.compress": "true",
            "spark.network.timeout": "800s",
            "spark.executor.cores": "5",
            "spark.memory.storageFraction": "0.30",
            "spark.shuffle.spill.compress": "true",
            "spark.shuffle.compress": "true",
            "spark.storage.level": "MEMORY_AND_DISK_SER",
            "spark.default.parallelism": "1320",
            "spark.memory.fraction": "0.80",
            "spark.executor.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent\u003d35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError\u003d\u0027kill -9 %p\u0027",
            "spark.executor.instances": "132",
            "spark.executor.memoryOverhead": "1000M",
            "spark.dynamicAllocation.enabled": "false",
            "spark.driver.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent\u003d35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError\u003d\u0027kill -9 %p\u0027",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer"
        }
    },
    {
        "classification": "mapred-site",
        "properties": {
            "mapreduce.map.output.compress": "true"
        }
    }
]
```
## Final Dataset Code (excluding case class definitions):
```scala
    val sparkMaster: Option[String] = Option(System.getProperty("spark.master"))
    val spark = SparkSession.builder()
        .master(sparkMaster.getOrElse("yarn"))
        .appName(getClass.getSimpleName)
        .getOrCreate()
        
    import spark.implicits._

    val sc = spark.sparkContext

    val ds: Dataset[GDELTData] = spark.read
      .format("csv")
      .schema(schema)
      .option("timestampFormat", "yyyyMMddhhmmss")
      .option("delimiter", "\t")
      .csv("s3://gdelt-open-data/v2/gkg/*.gkg.csv")
      .as[GDELTData]

    // Remove all rows that do not have allNames
    val dsValidRows: Dataset[GDELTData] = ds.filter(line => line.allNames match {
      case Some(s) => s.nonEmpty
      case None => false
    })

    // Convert each row to  {date: date, allNames: [(topic1, 1), (topic2, 1)] and remove names that contain "Parent Category"
    val dsDateToWords: Dataset[GDELT] = dsValidRows.map(row => GDELT(new Date(row.date.get.getTime),  row.allNames.get.split(";")
      .map(allName => (allName.split(",")(0), 1))
        .filter(tuple => !tuple._1.contains("ParentCategory"))
    ))
    
    // Group all topics of the same date in the same row
    val dsGroupedByDate = dsDateToWords.groupBy('date).agg(flatten(collect_list('allNames)))
      .map(row => Output(row(0).asInstanceOf[Date], row(1).asInstanceOf[mutable.WrappedArray[Row]]
      .map(nameCount => Result(nameCount.get(0).asInstanceOf[String], nameCount.get(1).asInstanceOf[Int])).toList ))

    
    // For each row/date, group the topics and sum their values.
    // {(date, [(topic1,5), (topic2,3), (topic3,10)]
    val dsDateWithWordCount: Dataset[(Date, List[(String, Int)])] =
      dsGroupedByDate.map(e => (e.date, e.result.groupBy(_.topic).mapValues(_.map(_.count).sum ).toList))

    // Map each row to the Output format
    val dsDateWithResult: Dataset[Output] = dsDateWithWordCount.map(row => Output(row._1, row._2.map(e => Result(e._1, e._2))))

    // Sort each result in descending order and save only the first 10
    // {date: date, result: [{topic: x, count: 10},{topic: y, count: 8}, ...]
    val dsCountOrdered: Dataset[Output] = dsDateWithResult.map(row => Output(row.date, row.result.sortBy(- _.count).take(10)))

    val collected = dsCountOrdered.foreachPartition(partition => {
      val array = partition.toArray
      array.foreach(println)
    })

    val t1 = System.nanoTime()
    println("Elapsed time " + (t1 - t0)/1000000 + "ms")
    
    spark.stop()
```
