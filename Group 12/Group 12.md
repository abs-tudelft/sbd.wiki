# Lab 2: Scaling and optimising Spark GDELT Wordcount on AWS

Group 12</br>
Date: 07/10/2019


This blog post describes how we analyzed an optimized our existing local single-machine GDELT Wordcount implementation to run and scale on a cluster of Amazon Elastic Map Reduce nodes.

For this second assignment we chose the Dataset implementation over the RDD one since as concluded in the previous assignment we expect the dataset implementation to scale up much better than its RDD counterpart for a decently big amount of data (± 4.5 TB) to be processed, as is the case for this second assignment.

As for the chosen location of our EMR cluster, just two options were available if one of the goals is maximizing efficiency or performance. With the GDELT S3 dataset residing in the East Coast of the United States, the choice was limited to either Ohio or North Virginia. After analyzing both alternatives we decided to host our cluster in Ohio given the consistently lower prices per instance observed in these datacenters.

In the end, we fulfilled the assignment's requirements by running the code in the specified cluster in 5.4 minutes and 1.02$ as opposed to the limits (30 minutes and 12$). Moreover, we were able to optimize our choice of servers in order to maximize the efficiency or *bang for the buck* of our cluster. The benchmarks showed that our implementation could take advantage of higher network speeds with a smaller number of servers in the cluster.

## Naïve execution

At first we tried to run the code with no changes respecting the submitted implementation of the first assignment. The only alteration of the code was to change the location of the dataset from the internal storage of our machines to the S3 path of the files.

### Initial measurements

In order to get a sense of how our implementation scaled according to the distribution between several machines and the increased amount of data being pumped into it we decided to start the testing with a small cluster comprising  `2x m4.large` core nodes and 1 master node of the same kind, with no further configuration parameters.

In the below table we show the time taken by this cluster to execute the load given a particular amount of input segments. As a reference the local runtime on a MacBook Pro (13-inch, 2017, 2,3 GHz Intel i5, 8 GB Memory) from Lab 1 is also included.


| Segments | EMR Cluster `3x m4.large` (seconds) | MacBook Pro 2017 (seconds) |
| --------:|-----:| ----:|
| 100  	 |    48| 10 |
| 500      |   384| 90 |
| 1000     | `java.lang.OutOfMemoryError` 1200 | 180 |

The cluster was performing worse compared to a single machine with jut two cores. Even though we could have expected an added bottleneck caused by the shuffles now taking place in an actual network instead of a single machine, this result seemed too bad to us. The program took more than 20 minutes to execute a load that the MacBook could complete in just 3, and ran out of HEAP memory after that mark with no apparent reason. Trying to solve this issue we investigated the SQL tab on the Spark History Server Web UI:

<img src="./Group%2012/img/exec_plan.jpeg" alt="image" style="zoom:100%;" />

### Addressing Exchanges

After analyzing the SQL tab on the Spark History Server we reached the conclusion that the performance decrease was indeed due to the huge number of shuffles (or exchanges) now performed through the network instead of on a single machine. These exchanges represent synchronization points where some workers are idle awaiting the exchange to complete. Having 4 exchanges is hindering scalability, and after investigating the code the source of two unnecessary exchanges was found:

Old code

```scala
// Count the occurrences for each topic in a given date
val groupedData = filteredDS
  .groupBy($"_1" as "date", $"_2" as "topic").count()
  .orderBy(desc("count"))
  // Collect a list of topic and number of occurrences per day
  .groupBy("date").agg(collect_list(struct("topic", "count")) as "list").drop("topic", "count")
  .orderBy("date")
  .as[(String, List[(String, BigInt)])]
  .map {
    // Map to the required format and take the top 10 mentioned topics
    case (x, y) => (x, y.take(10))
  }
```



- The `orderBy(desc("count"))` was improperly placed since the [`collect_list`](https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.sql.functions$@collect_list(e:org.apache.spark.sql.Column):org.apache.spark.sql.Column) function performed on the next line does not guarantee to maintain the order of the rows. We should therefore move the ordering further down in the code after the `collect_list` has already been performed, this way, we know that the order of the dataset is going to be untouched, and since the order operation is done after the `groupBy(date)`, all the data will be already clustered in the same node, saving us the need for one exchange.
- The `orderBy("date")` was included in the first assignment as nothing more than a way of presenting the results ordered when printing them to the standard output or a file. When operating in a distributed environment with multiple machines holding different partitions of data, collecting all the data on the same node just so it can be saved in order is not feasible nor is it scalable. In this distributed environment we will save the result in a distributed manner to different files residing in the S3 distributed file system, so no order can be guaranteed there. We can therefore get rid of this line and reduce the number of exchanges in our code to two.

After all these modifications the resulting code looks as follows:

```scala
      .groupBy('date, 'topic).count()
      // Collect a list of topic and number of occurrences per day
      .groupBy('date).agg(collect_list(struct('topic, 'count)) as "list")
	  .drop("topic", "count")
      .as[(String, List[(String, BigInt)])]
      .map {
        // Map to the required format and take the top 10 mentioned topics
        case (x, y) => (x, y.sortWith(_._2 > _._2).take(10))
      }
```

Having corrected the issues we re-run the program with the same EMR cluster on 1000 segments. Just these little improvements made the code run in just over 10 minutes with no memory errors of any kind.

### Addressing coarse-grained parallelism
After reviewing the remaining part of the implementation it was brought to our attention that the use of functions not present in the `spark.sql.functions` API could limit the concurrency of our program and hinder its performance significantly when the volume of the input data increased.

```scala
// Filter out null rows and rows with a allNames field being null
val dsFilter = ds.filter(row => (row != null && row.allNames != null))

// For every name in at a certain date, create a new row with just the date and topic
val formattedData = dsFilter.flatMap(
  row => row.allNames.split(";").map(_.trim).map(stringTuple => {
    stringTuple.split(",") match {
      case Array(topic, offset) => (row.date.substring(0, 10), topic)
    }
  }))

// Filter out topics not fitting the topic criteria
val filteredTopics = List("Type ParentCategory", "Associated Press")
val filteredDS = formattedData.filter(x => !filteredTopics.contains(x._2))
```

Two issues come to mind when looking at our implementation:

1. The `null` filter for rows operates on rows which need to be serialized in order execute.  Lambda operations are not intended to be used alongside the Dataframe API, hence the multiple serialization and deserialization operations present in our physical execution plan.
2. The `flatMap` function is not a member of the SQL API, therefore the operations performed operations inside it are sequential, causing significant slowdown because of the relatively large `allNames` column operated upon. Also we made use of the Scala `split` operator instead of the SQL API function.

To fix both of these issues with the aim of making a more proper usage of the Dataframe API we tweaked the code as follows:

1. Instead of the lambda operation a column filter is applied, more suited to the SQL API and avoiding having to serialize and deserialize each and every row of our dataset into a Scala object to perform the transformations.

2. The `flatMap` was replaced by the SQL API `explode` function in combination with `split` delivering the same functionality albeit a much more optimized approach.

```scala
.filter('allNames.isNotNull && 'allNames != "")
.select(date_format('date, "yyyy-MM-dd").as("date"),
        explode(split('allNames, ";")).as("names"))
.withColumn("topic", element_at(split('names, ","), 1))
.drop('names)
.filter(!('topic isin (filteredTopics: _*)))
```

After addressing these issues and running our code again on the `m4.large` cluster, we were able to shave off an extra minute, with our code running in 9.2 minutes for 1000 segments.

## Scaling up
Before running our now optimized application on the final `20x c4.8xLarge` cluster we decided to test a bigger data input on a slightly more powerful cluster. For this test we chose a `4xc5.4xLarge` since it provided both more computing power and more network performance, similar to what we would expect from the final cluster.

| Segments | Cluster (core nodes) | Time    | Extra settings                         |
| -------- | -------------------- | ------- | -------------------------------------- |
| 1 year   | `4x c5.4xLarge`      | 8.7 min | -                                      |
| 1 year   | `4x c5.4xLarge`      | 8.7 min | `--spark.sql.shuffle.partitions = 200` |
| 1 year   | `4x c5.4xLarge`      | 9.8 min | `--spark.sql.shuffle.partitions = 300` |

The results we obtained were promising, therefore we decided to take the big step and run our code on the final cluster. Our hopes did not last for long though, the execution step file just two minutes into the execution, with an error stating that the execution container was running beyond physical memory limits. We reduced the cause of this error to 3 possible factors:

1. An insufficient number of partitions makes the executed tasks to be too big and therefore our executors run out of memory
2. The driver node runs out of memory when keeping track of tasks and partitions with the increased size of the input data.

We tried to tackle the partition issue first. We manually set the number of partitions using the heuristic of setting it to 2 or 3 times the amount of available cores in our cluster ([partition tuning guidelines](https://jaceklaskowski.gitbooks.io/mastering-apache-spark/spark-rdd-partitions.html)). This fix did not provide the expected result and the program kept crashing just two minutes into the execution. After that, we tried to optimized several parameters such as executor cores, executor memory and number of executors according to [executor tuning guidelines](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html).

After none of these fixes worked, we then eventually bumped up the driver node memory from the default `512MB` to `2GB` in order to compensate for the increase of dataset size. After running the code again with that new parameter the execution completed. This solved the crash and let us run the whole dataset in just 7 minutes and 25 seconds. However accounting for cluster initialization and termination a total time of 7.9 minutes is used in the cost calculation. The earlier adjusted execute parameters were included in this run. A run with only the bumped memory completed in 5.4 minutes (screen captures of this standardized cluster's performance can be found in the Appendix).

| Segments | Cluster (core nodes) | Time | Extra settings |
| -------- | ---------------------------- | ---- | ---------- |
| 1 year | `20x C4.8xLarge` | 1.3 minutes | `spark.sql.shuffle.partitions=2160`|
| 2 years | `20x C4.8xLarge` | 3 minutes | `spark.sql.shuffle.partitions=2160` |
| Full dataset | `20x C4.8xLarge` | 7.9 minutes | `spark.sql.shuffle.partitions=3000 --num-executors=139 --executor-cores=5 --conf spark.driver.memory=2g --executor-memory=8g` |
| Full dataset | `20x C4.8xLarge` | 5.4 minutes | `spark.driver.memory=2g` |

## Additional Optimization Attempts
We experimented with some other options to improve the performance for the same price. All configurations used `spark.driver.memory=2g`. These include:

- Adjusting the implementation to use [Kryo](https://github.com/EsotericSoftware/kryo) for serialization. This has a negligible impact on the runtime.
- Using a UDF on the `allNames` column to remove duplicate topic mentions in a single article (row) with the Scala API. Since once could consider that one topic appearing multiple times in the same article does not make it more relevant than appearing just once. This is debatable but the performance improvement because of having less data in the shuffles could be noticeable (we observed a 40-60% decrease in count of some top topics). This slightly improved the runtime.

| Segments | Cluster (core nodes) | Time | Non-default setup |
| -------- | ---------------------------- | --- | ---- |
| Full dataset | `20x c4.8xLarge` | 5.4 minutes | Kryo serialization |
| Full dataset | `20x c4.8xLarge` | 5.0 minutes | distinct topic mentions in article |

## Finding additional bottlenecks using Apache Ganglia
The Spark History Server depicts the initial `groupBy` shuffle phase as the most time intensive step, taking almost 4.5 minutes out of the total 5.2. This is confirmed by Ganglia showing 100% network utilization in this phase. The network utilization of one `c4.8xLarge` server is shown in the figure below. We can observe that the server is constantly hitting its max transfer speed at 1 GBps.

Since this shuffle stage was making up a huge part of our execution time, we decided to tackle the issue by selecting a cluster with faster network speeds with the aim of getting just a slightly higher price, hopefully compensated by a big reduction in runtime.

![Network Bottleneck](./Group%2012/img/network_bottleneck.png)

Initially, we tried with a cluster comprised of `5x c5n.9xLarge  `  nodes. These nodes offer a network performance speed of 50 Gbps, 5 times as fast as the previously used `c4.8xLarge`  nodes, while having the same vCPU count. As it turns out, even though the network speed was faster, the small amount of nodes in the cluster meant that performance experienced a new bottleneck: CPU power. Checking Ganglia we could see that all of our core servers were experiencing a load higher than 100%, therefore limiting the benefits of the higher transfer speeds.

In the below figure we can see how even though the master node's load is close to 0% during the exchange, the rest of the nodes of the cluster go well over 100% load, causing a severe bottleneck and therefore not making the most out of the improved network speeds.

![Server load with c5n.9xLarge](./Group%2012/img/cpu_bottleneck.PNG)

As a second option, we reached out of Amazon requesting some new type of server. For this second attempt at improving performance and (hopefully) also efficiency, we asked Amazon to provide us with instances of the `c5.18xLarge` server. This server boasts twice as many vCPUs as the `c4.8xLarge`, and 2.5 times faster network speeds. Even though Amazon did not supply us all the servers we asked for, we were still able to run the code on a cluster of 10 `c5.18xLarge`  servers, of which 9 were core nodes.

## Optimizing our parameter from Lab1

Back in Lab1, we decided that a good parameter to optimize would be the cluster's efficiency. We could have decided to optimize performance, however optimizing this parameter could render us credit-less in no time. Cost alone is not a good parameter to optimize since by choosing the worst servers we could maybe pay less but the runtime of the system might be unacceptable. We consider that optimizing for efficiency strikes the balance between these other two approaches and represents a good parameter to maximize.

An important factor we will take into account while trying to maximize efficiency is the additional charges from the EMR instance prices. Even though these prices turned out to be the same for all the instances tested, they are applied on a per-instance basis. That means that we would be paying twice as much for using a 20 server cluster instead of a 10 server one in terms of EMR taxes. This is a clear fact to exploit in order to maximize our optimizing parameter.

After adding the EMR costs in, the resulting formula for calculating the price for running our program on a certain cluster is calculated as detailed in the formula below.

![Pricing formula](./Group%2012/img/price_formula.PNG)

After determining the price, we should check how the cluster behaves according to the parameter we will be optimizing, which is efficiency. By efficiency we refer to what colloquially could be called *bang for the buck* or simply price-performance ratio.  For calculating this parameter we have to relate the cost of our cluster during the run of the program and the time it took for it to complete.

Trying to formalize the way we calculate that we will use the formula below

![efficiency calculation formula](./Group%2012/img/efficiency_formula.PNG)

This way we get a number that, even though is not normalized to one, the bigger this number is, the more efficient in terms of how much performance we get per dollar our cluster is. Another thing to bear in mind is that for these calculations we only used the core nodes of the cluster, since for all of these configurations we could use the same `c4.8xLarge` master node. The results obtained are summarized in the table below.

| Cluster (core nodes) | Time    | Instance Price | EMR price | Tot. price | Efficiency |
| -------------------- | ------- | -------------- | --------- | ---------- | ---------- |
| `20x c4.8xLarge`     | 5.4 min | $0.297/hr      | $0.27/hr  | $1.0206    | 0.1814     |
| `5x c5n.9xLarge`     | 14 min  | $0.634/hr      | $0.27/hr  | $1.0550    | 0.0677     |
| `10x c5n.9xLarge`    | 8.9 min | $0.634/hr      | $0.27/hr  | $1.3409    | 0.0838     |
| `9x c5.18xLarge`     | 4.6 min | $1.550/hr      | $0.27/hr  | $1.2560    | 0.1731     |
| `5x c5n.18xLarge`    | 7.9 min | $1.166/hr      | $0.27/hr  | $0.9454    | 0.1339     |
| `10x c5n.18xLarge`   | 4.3 min | $1.166/hr      | $0.27/hr  | $1.0290    | 0.2260     |
| `12x c5n.18xLarge`   | 4 min   | $1.166/hr      | $0.27/hr  | $1.1488    | 0.2176     |
| `14x c5n.18xLarge`   | 3.7 min | $1.166/hr      | $0.27/hr  | $1.2397    | 0.2180     |

As it turns out, our initial run with `20x c4.8xLarge` servers is not that bad when compared to our final winner in terms of efficiency. Our initial idea of looking for servers with higher overall network speed turned out to be a good one to follow.

We initially tried with the `c5n.9xLarge` servers, offering an advertised 50 Gbps throughput. Even though these speeds are much higher that the original server's, the `c5n.9xLarge` have the same amount of cores and memory as our original servers, hence the poor performance when using less servers to tackle the same load.

Things change however when we take servers with both a higher network bandwidth and core count. The `c5.18xLarge`cluster starts to perform better than our previous efforts, however its high spot price sets it back in terms of efficiency.

Lastly, we tried the top-of-the-line `c5n.18xLarge` servers. Even though the price of these servers is much higher than that of the c4's, these servers have twice as many cores and 10 times faster advertised network speeds. As it turns out, by using half the number of servers (10 as opposed to 20), we are able to pay half the EMR instance tax, and balance for that extra EC2 cost. In the end, the clearly more expensive `10x c5n.18xLarge` cluster ends up being the most efficient of all the clusters tested, as well as providing amazing performance while doing so, shaving off more than 1 minute compared to our benchmark cluster.

Another thing to bear in mind is that due to the lack of these instances in the Ohio datacenters, we had to run the `c5n`clusters at the Virginia datacenter, where the spot prices are on average much higher than the Ohio ones. This means that our final winner would have an even bigger advantage if we chose the Virginia prices for the `c4.8xLarge` cluster.

The results of the most efficient run are shown below.

![Efficient run performance](./Group%2012/img/c5n_10x_18xlarge.PNG)



## Appendix

The results of the benchmark cluster (`20 x c4.8xLarge`) are shown below. Both the runtime and the price are well below the specified max runtime and cost.

|             | Limit  | Accomplished |
| ----------- | ------ | ------------ |
| **Runtime** | 30 min | 5.4 min      |
| **Price**   | $12    | $1.0206      |

![Pricing details](./Group%2012/img/pricing.png)

![Time per step](./Group%2012/img/history_server.png)

Source code of final implementation

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.log4j.Logger
import org.apache.log4j.Level
import java.io.File
import scala.collection.mutable.MutableList


object DatasetImplementation {

  case class GDELT_data(date: String, allNames: String)

  def main(args: Array[String]) {

    val schema =
      StructType(
        Array(
          StructField("gkgRecordID", StringType, nullable = true),
          StructField("date", TimestampType, nullable = true),
          StructField("sourceCollectionIdentifier", IntegerType, nullable = true),
          StructField("sourceCommonName", StringType, nullable = true),
          StructField("documentIdentifier", StringType, nullable = true),
          StructField("counts", StringType, nullable = true),
          StructField("v2Counts", StringType, nullable = true),
          StructField("themes", StringType, nullable = true),
          StructField("v2Themes", StringType, nullable = true),
          StructField("locations", StringType, nullable = true),
          StructField("v2Locations", StringType, nullable = true),
          StructField("persons", StringType, nullable = true),
          StructField("v2Persons", StringType, nullable = true),
          StructField("organizations", StringType, nullable = true),
          StructField("v2Organizations", StringType, nullable = true),
          StructField("v2Tone", StringType, nullable = true),
          StructField("dates", StringType, nullable = true),
          StructField("gcam", StringType, nullable = true),
          StructField("sharingImage", StringType, nullable = true),
          StructField("relatedImages", StringType, nullable = true),
          StructField("socialImageEmbeds", StringType, nullable = true),
          StructField("socialVideoEmbeds", StringType, nullable = true),
          StructField("quotations", StringType, nullable = true),
          StructField("allNames", StringType, nullable = true),
          StructField("amounts", StringType, nullable = true),
          StructField("translationInfo", StringType, nullable = true),
          StructField("extras", StringType, nullable = true)
        )
      )


    val spark = SparkSession.builder
      .appName("Spark Scala Dataset Approach")
      .getOrCreate()

    val sc = spark.sparkContext

    import spark.implicits._

    // Filter out topics not fitting the topic criteria
    val filteredTopics = Seq("Type ParentCategory",
                             "Associated Press",
                             "Audio Described")

    val ds = spark.read
      .schema(schema)
      .option("timestampFormat", "yyyyMMddhhmmss")
      .option("delimiter", "\t")
      .option("mode", "DROPMALFORMED")
      .format("csv")
      .load("s3://gdelt-open-data/v2/gkg/*.gkg.csv")
      .as[GDELT_data]
      .filter('allNames.isNotNull && 'allNames != "")
      .select(date_format('date, "yyyy-MM-dd").as("date"),
              explode(split('allNames, ";")).as("names"))
      .withColumn("topic", element_at(split('names, ","), 1))
      .drop('names)
      .filter(!('topic isin (filteredTopics: _*)))
      .groupBy('date, 'topic).count()
      .groupBy('date).agg(collect_list(struct('topic, 'count)) as "list")
      .drop("topic", "count")
      .as[(String, List[(String, BigInt)])]
      .map {
        case (x, y) => (x, y.sortWith(_._2 > _._2).take(10))
      }

    //Save data in json mode
    ds.write
      .mode(SaveMode.Overwrite)
      .format("json")
      .save("s3://bucket/outp/")

    spark.stop()
  }
}
```
