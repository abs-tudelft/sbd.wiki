
# Group 15 - GDELT Data Processing
> **ET4310 Supercomputing for Big Data (2019), TU Delft**
> - Brian Planje (4599438)
> - Kanya Paramita Koesoemo (5035597)

## Dataset Implementation 1

From the previous lab, two implementations are available: Dataset and RDD. Both use the same idea for the pipeline.

The general idea for this pipeline is to first collect all the words for a date in a single row, and then reduce the words to a top 10 count list. This reduction is done using Scala list functions. In more detail:

1. **Filtering** the data from defect rows.
3. **Grouping** the rows by date, resulting in a ```Dataset(Date, List(GDeltRow))```.
4. Mapping/parsing the group ```List(GDeltRow)```: retrieving all AllNames attributes and **parsing** these to a single ```List(String)``` containing all the words occurring in that day. Resulting in ```Dataset(Date, List(String))```.
5. Mapping the ```List(String)``` for every row and performing the **aggregation** on it to count the words, resulting in ```List(Date, List((String, Int))```.
6. Mapping to **sort** the word count list and taking the first 10 entries.
7. Mapping to **parse** the rows to the proper ```DateResult``` scala case classes.

```scala
    val blockList = List("Type ParentCategory")
    val result = data
      // Filter bad/null rows.
      .filter(row => row.AllNames != null && row.DATE != null)
      // Group by DATE.
      .groupByKey(row => row.DATE)
      // Map every List[Row] to a List[String].
      .mapGroups { case (date: Date, rows: Iterator[GDeltRow]) =>
        (date, rows
          .flatMap(row => row.AllNames
              .split(";")
              .map(rawName => rawName.substring(0, rawName.lastIndexOf(","))))
          // Filter the values we don't want.
          .filter(!blockList.contains(_))
          .toList
        )
      }
      // Do the actual aggregation a.k.a. sum the count words and make tuples out of it.
      .map { case (date: Date, wordList: List[String]) =>
        val y = wordList
          .groupBy(x => x)
          .mapValues(x => x.size)
          .toList
          .map { case (v, k) => (v, k) }
        (date, y)
      }
      // Sort & take first 10.
      .map{ case (date, tuples) => (date, tuples.sortBy(-_._2).take(10))}
      // Parse to DateResult.
      .map{ case (date, tuples) => DateResult(date, tuples)}
```
> Dataset Implementation 1

The weakness of this pipeline which we have identified prior to by discussing with the TA's is the lack of parallelization: the aggregation (4) and parsing (3) calculations are done on standard Scala Lists, since all the words of a day are collected in a single row. Multiple problems arise:
- The row will can become very large: it is not known prior to how many words occur in a day, so potentially this could be bigger than the memory of a single worker even.
- Lack of parallelization: Spark thrives in conditions where it can run code on small pieces of data (rows) in a parallel fashion; our implementation is the opposite  of that.


### Metric Introduction
Throughout this lab exercise, we also try to an additional performance metric that considers all components in the process which are: segment count, running time, and running cost. Thus the performance metric formula would be:

> *Performance Metric = Segment Percentage (%) / (Running Time (minutes) \* Running Cost ($))*

In creating the clusters, we didn't use on-demand purchasing option as it has a risk for getting a high amount of bill in our AWS account. We created the `c4.8xlarge` clusters and set the maximum prices per instance/hr to 0.31$. This constant will also be used to calculate the running cost: $0.31 * amount of clusters * time spent (h) (for `c4.8xlarge` clusters).

### Dataset over RDD
The choice between dataset and RDD was based on performance metrics from lab 1 and new metrics from benchmarks on AWS. The metrics clearly show that dataset is quicker, which is due to the optimizations it can apply using the in-memory structure created using the schema.

![](https://i.imgur.com/5hjHKKi.png)
> Benchmark Lab 1 - Using a Dell XPS 13
> 

We also tried running both dataset and RDD implementation on smaller AWS  clusters and from the result we get further confirmation that the dataset performs better than the RDD.

| run |implementation | #m4.large | #segments | start-time|   time (m) | estimated time whole dataset (m) |
| --- |-------- | -------- | -------- | --| ------- | ---- |
| 1 |RDD | 2 | 954 | 18:53 |27 | 4454 |
| 2 |Dataset 1 | 2 | 954 | 20:47 | 21 | 3464


### AWS Benchmarks Dataset 1
| run |implementation | #c4.8xlarge | #segments | start-time|   time (m) | estimated time whole dataset (m) |
| --- |-------- | -------- | -------- | --| ------- | ---- |
| 1 |Dataset 1 | 20 | 2968 | 17:35 | 2.6 | 138 |

![](https://i.imgur.com/sDzbDKr.png)
> Ganglia: Dataset 1 using no cluster configuration

From this benchmark, we can conclude that this implementation is too slow. While it only utilizes the shared memory for less than 0.1TB, the process took 2.6 minutes to process only 2,968 segments of data - that means it will take 138 minutes to process the whole dataset (~157,378 segments). The process cost 0.013$.

Following our performance metric, this process would have value: *(2,968/157,378) / (2.60 * 0.282) = **0.025***

## Dataset Implementation 2
The second implementation is based on the use of two groupBy functions which will result in 2 shuffles. First, the dataset is again filtered and then flat-mapped so that each word turns into a single ((Date, String), 1) row. 

Then two subsequent shuffles are done:
1. Grouping all the words that occur on the same day together and reducing them to a word count: ((Date, String), 1) -> ((Date, String), List((Date, String))) and reducing every group which essentially counts the word occurrences.
2. Grouping all the word counts together that occur on the same day and reducing them to a single list: (Date, List((String, Int))).

The last few operations are similar to the previous implementation, where the dataset is mapped and sorted descendingly based on the word count and parsed to the proper case classes.

```scala=
    val blockList = List("Type ParentCategory")
    val result = data
      // Filter bad/null rows.
      .filter(row => row.AllNames != null && row.DATE != null)
      .flatMap(row =>
        row.AllNames
          .split(";")
          .map(rawName => {
            val index = rawName.lastIndexOf(",");
            if (index == -1) {
              val cleanName = rawName
              ((row.DATE, cleanName), 1)
            } else {
              val cleanName = rawName.substring(0, index)
              ((row.DATE, cleanName), 1)
            }
          })
      )
      .filter(row => !blockList.contains(row._1._2))
      // Group into ((Date, String), Int)) pairs and reduce to (Date, (String, Int)) pairs.
      .groupByKey(row => row._1)
      .reduceGroups((v1, v2) => (v1._1, v1._2 + v2._2))
      .map(row => (row._1._1, List((row._2._1._2, row._2._2))))

      // Reduce to a list per date.
      .groupByKey(row => row._1)
      .reduceGroups((v1, v2) => (v1._1, v1._2 ::: v2._2))
      .map(row => row._2)
      // Sort & take first 10.
      .map{ case (date, tuples) => (date, tuples.sortBy(-_._2).take(10))}
      // Parse to DateResult.
      .map{ case (date, tuples) => DateResult(date, tuples)}
```
> Dataset Implementation 2

The improvement in efficiency is due to the large amount of smaller sub-tasks that are created in the first reduction that counts the words for a specific day. Spark can use this to parallelize  the computation and achieve faster performance.

### AWS Benchmarks Dataset 2
| run |implementation | #c4.8xlarge | #segments | start-time|   time (m) | estimated time whole dataset (m) |
| --- |-------- | -------- | -------- | --| ------- | ---- |
| 1 |Dataset 2 | 20 | 2968 | 17:15 |1.6 | 84.8 |
| 2 |Dataset 2 | 20 | 26267 | 17:18 | 4.7 | 28.16

![](https://i.imgur.com/3jPqmzO.png)
![](https://i.imgur.com/CAWqxQ7.png)
![](https://i.imgur.com/D8N0iEE.png)
> Ganglia: Dataset 2 using no configuration

From the benchmarks of the new implementation, we can conclude it should scale well enough the process the entire dataset in under 30 minutes. Run 1 does perform worse, but this can be attributed to the start-up time for such a small segment amount. We also observe a much better-shared memory utilization in run 2 reaching 0.3TB, compared to Dataset 1. 

The running cost for the process in run 2 is 0.146$. Thus, the performance metric for this one would be: *(26,267/157,378) / (4.7 * 0.509) = **0.069*** which is better from the performance metric from the Dataset Implementation 1.

With this information, an attempt will be done processing the whole dataset.

## Benchmark Complete Dataset

### AWS Benchmark Results (no config)
The first benchmark that was done on the whole dataset ended in a failure. The problem that was encountered on the configuration was due to Yarn not assigning the proper amount of physical memory to an executor, making it run out with the following error: 

```
Failing this attempt.Diagnostics: Container [pid=25355,containerID=container_1570813517191_0008_02_000001] is running beyond physical memory limits. Current usage: 1.4 GB of 1.4 GB physical memory used; 3.6 GB of 6.9 GB virtual memory used. Killing container.
```

Setting the option ```maximizeResourceAllocation = true``` for the cluster instructs AWS to calculate the correct amount of physical and virtual memory for an executor and pass it through to Spark. This essentially is an automatic spark configuration provided by AWS for the particular cluster set-up. This solved the issue from occurring further.

```
[
    {
    "Classification": "spark",
        "Properties": {
        "maximizeResourceAllocation": "true"
        }
    }
]
```
> Cluster configuration: automatic set-up using maximizeResourceAllocation=true

### AWS Benchmark Results (automatic config)
| run |implementation | #c4.8xlarge | #segments | start-time|   time (m) | estimated time whole dataset (m) |
| --- |-------- | -------- | -------- | --| ------- | ---- |
| 1 |Dataset 2 | 20 | ~157378 | 17:38 | 50 | - |

![](https://i.imgur.com/p443Lmd.png)
![](https://i.imgur.com/pD0jbFd.png)
![](https://i.imgur.com/Sgyotbx.png)
![](https://i.imgur.com/NOun86I.png)
> Ganglia: dataset 2 using automatic configuration

The run is far too slow clocking in at 50m. We observe irregular patterns from ```17:56``` and onward, this is the exact moment ```Stage 3``` starts which's main operation entails the ```sorting``` of the word count list. The memory usage stays somewhat constant, while there is no network activity. This indicates that the problem is local to the executors.

![](https://i.imgur.com/kQJPzNX.png)
> Spark history-server: information about stage 3 (main operation = sorting)

On further inspection of `Stage 3` in spark-history server, we observe that the garbage collection time takes a very long time for some tasks (30m). This indicates that there is a memory problem, most likely with the sorting operation.

### Manual Cluster Configuration
The ```maximizeResourceAllocation = true``` configuration option provided by AWS is not optimal for our problem. For stage ```3```, the number of executors used is only ```6```. On top of this, the memory is not configured correctly which makes the executors run into GC issues.

![](https://i.imgur.com/TWmQM0T.png)
> Spark history-server: the exector aggregation of Stage 3 (sorting) indicating only 6 executors.

With this information, a manual configuration is made after doing research in regards to manual spark configurations [1][2][3]. We will cover some of the configuration changes we have made.

```
[ 
  {
    "Classification": "spark-defaults",
    "Properties": {
      "spark.dynamicAllocation.enabled": "false",
      "spark.executor.cores": "5",
      "spark.executor.memory": "7000M",
      "spark.yarn.executor.memoryOverhead": "1000M",
      "spark.driver.memory": "7000M",
      "spark.driver.cores": "5",
      "spark.executor.instances": "139",
      "spark.default.parallelism": "1390",
      "spark.executor.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'",
      "spark.driver.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'",
      "spark.memory.fraction": "0.80",
      "spark.memory.storageFraction": "0.30",
      "spark.storage.level": "MEMORY_AND_DISK_SER",
      "spark.rdd.compress": "true",
      "spark.shuffle.compress": "true",
      "spark.shuffle.spill.compress": "true"
    }
  },
      {
    "Classification": "yarn-site",
    "Properties": {
      "yarn.nodemanager.vmem-check-enabled": "false",
      "yarn.nodemanager.pmem-check-enabled": "false"
    }
  }
]
```
> New optimized manual cluster configuration

The most notable changes to the configuration are:
- Number of executors: setting this manually to `139` forces Stage 3 to run with 139 executors, instead of the 5 executors used previously. 
- Specified garbage collection: the garbage collector "G1GC" is now used and set-up so it initiates garbage collection sooner. This particular garbage collector provides lower latency and better performance[3]. 
- Specified executor memory: we calculate the executor memory manually to 7GB. The number of executors per instances is: (36 (number of virtual cores for this cluster type) - 1 ) / 5 = 7. The total executor memory should be: 60 (total RAM per instance) / 7 = 8GB (rounded down). Thus the executor memory will be 90% of the total executor memory which is 7GB (rounded down). This will keep the executors from running out of memory during sorting.

### AWS Benchmark Results (manual configuration)
| run |implementation | #c4.8xlarge | #segments | start-time|   time (m) | estimated time whole dataset (m) |
| --- |-------- | -------- | -------- | --| ------- | ---- |
| 1 |Dataset 2 | 20 | ~157378 | 12:04 | 12 | - |

![](https://i.imgur.com/fnFm3Ue.png)
![](https://i.imgur.com/Ggl6ZwV.png)
![](https://i.imgur.com/wakbk8U.png)
![](https://i.imgur.com/OaBQHj2.png)
> Ganglia: dataset 2 using manual configuration

The performance metric for this run has a value: *(157,378/157,378) / (12 * 1.302) = **0.064*** which is not higher than the run we have when running it using the automatic cluster configuration. This is probably because of the cost factor that does not scale as well for this configuration - we can make choose a cheaper configuration (that should still perform as fast) if we want the performance metric to be the same.

Using the new optimized cluster configuration, the processing is done within time and much faster than using the old configuration. We observe better CPU, memory and cluster load configuration across all stages. There are also no bottlenecks occuring by the CPU/memory load of the cluster. This is all due to the optimized cluster configuration which is giving the executors more memory to work with.

[1] https://spark.apache.org/docs/latest/configuration.html#scheduling

[2] https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/

[3] https://databricks.com/blog/2015/05/28/tuning-java-garbage-collection-for-spark-applications.html
