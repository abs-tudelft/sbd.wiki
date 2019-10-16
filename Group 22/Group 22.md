## Blogpost

## Starting point


We decided to use the Dataset approach for this lab2, because following the measurements of lab 1, it seems to be the more promising approach. Within this lab we try to optimize for execution speed and not for the cheapest solution

Because Spark supports S3 files natively, we barely had to make any change to get it on the EMR cluster running. Only reading the index-file `local_index.txt` with the scala file API, was not working on the EMR cluster, because we stored the index file on a S3 bucket.

To avoid importing an external library we used a small spark job to read the index file `gdeltv2gkg.txt` from the S3 bucket.
```
val files = sc.textFile("s3://sbd.group22.lab2/data/gdeltv2gkg.txt").collect();
```

After the first experiments on the suggested small cluster were promising, we thought let's give it a shot and we went
directly to the big cluster consisting of 20 c4.8xlarge core nodes. For our starting configuration we consulted
the [AWS Big Data Blog](https://aws.amazon.com/de/blogs/big-data/submitting-user-applications-with-spark-submit/)
and this [blogpost](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html).
Following their recommendations we came up with the following Spark submit parameters:
```sh
spark-submit --deploy-mode cluster
    --class nl.delft.tu.eemmcs.et4310.group22.lab1.dataset.DatasetPipeline
    --num-executors 139  # 20*36 cores => 139 executors + 1 driver (5 cores each)
    --executor-cores 5
    --executor-memory 6G # 60 GB split between 7 executors + overhead for yarn, etc.
    --driver-cores 5
    --driver-memory 6G
    --conf spark.dynamicAllocation.enabled=false
```

After starting the job there was nothing left to do besides waiting, praying :pray: and drinking coffee.
20 minutes after the job started we came back from drinking the coffee and the job was still running.
10 minutes later it was clear - we failed :disappointed:.

Finally after 40 minutes the job finished. Obviously we were not yet ready for moving to the big cluster and it was time
to do our homework and **make the job at least 25% faster!**.

## Analyzing the problem - Searching the bottle neck

Checking Ganglia revealed some oddly behaviour:
![Ganglia CPU usage of first ](./Group%2022/img/ganglia.png)

The job started at 16:44 and was running for 40 minutes. Looking at the CPU usage only a peak can be seen for the last 5
minutes. During the rest of the time it seems, that the cluster was idle and was doing nothing. The same oddly behaviour can be seen on the spark history server, which shows a huge gap between the different stages:

![Spark History Server inidcates gap between stages](./Group%2022/img/spark-history.png)

While searching for an explanation, we found people with similar problems e.g  [here (Stackoverflow)](https://stackoverflow.com/questions/36524945/spark-long-delay-between-jobs),
or [here (Stackoverflow)](https://stackoverflow.com/questions/41062705/reading-multiple-files-from-s3-in-parallel-spark-java).
Unfortunately we were not able to figure out the reason behind this - from the discussions on Stackoverflow and our own
observations on Ganglia, it seems that the files are sequentially downloaded by one node (either the driver or the master)
instead of parallelizing the work on all nodes.

This [blogpost](https://tech.kinja.com/how-not-to-pull-from-s3-using-apache-spark-1704509219) suggests to implement the
download manually by
using the [Amazon S3 Java Client](https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/AmazonS3Client.html) to overcome this problem.

## Optimizing the application code

### 1. Load files manually with AWS Client (in parallel)
The first step is to avoid the Spark internal read method, which uses EMRFS. Instead the idea is to apply a `flatMap` operation
and to read the files by using the [Amazon S3 Java Client](https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/AmazonS3Client.html).
```scala
sc.textFile("s3://sbd.group22.lab2/data/gdeltv2gkg.txt", minPartitions = 695) // minPartition should be number of executors
    .flatMap { file =>
        val ob = s3Client.getObject("gdelt-open-data", file.replace("s3://gdelt-open-data/", ""))
        val lines = scala.io.Source.fromInputStream(ob.getObjectContent)(Codec.ISO8859).getLines()
    }
```
By setting the parameter `minPartitions` we make sure that all files are split between the nodes and
all nodes are involved in the process of downloading the CSV segments from the S3 bucket.

Unfortunately with this approach the schema based conversion from a CSV file to Scala objects cannot be used anymore. Instead we are splitting the columns and select the sections we are interested in (RDD approach of Lab1). However after importing the data we convert the RDD to a Dataset, so that the previous pipeline can be used.

### 2. Partition files before downloading by date

Currently the files are downloaded in parallel by all nodes. However so far there is no strategy implemented which helps
splitting the files smartly. But because we know that only entries of the same day are in one file, we can easily put the files of the same day into the same partition. Luckily the GDelt CSV files are are created chronological and the
filename already contains the date of its entries. Therefore is is simple to define a Partitioner which puts files of
the same date in the same partition:

```scala
def partitionByDate(filesRDD: RDD[String]): RDD[String] = {
    val firstDate = dateOfFile(filesRDD.first())

    def daysSinceFirstDay(localDate: LocalDate): Int = ChronoUnit.DAYS.between(firstDate, localDate).toInt

    val lastDate = dateOfFile(filesRDD.collect().last)
    val totalDates = daysSinceFirstDay(lastDate) + 1

    filesRDD.map { f => (daysSinceFirstDay(dateOfFile(f)), f) }
      .partitionBy(SameKeyPartitioner(totalDates))
      .map(_._2)
}
val formatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMdd")

private def dateOfFile(path: String): LocalDate = {
  val filename = path.split('/').last
  LocalDate.parse(filename.take(8), formatter)
}

case class SameKeyPartitioner(override val numPartitions: Int) extends Partitioner {
  override def getPartition(key: Any): Int = key.asInstanceOf[Int]
}
```

### 3. Use S3 Select

In 2018 AWS has released [S3 Select](https://aws.amazon.com/blogs/aws/s3-glacier-select/). This is a new way of accessing
files stored in a S3 bucket, which allows to executing a simple SQL expressions on the data before transfering them.

Because we are only interested in 2 columns, we can use S3 Select to limit the transfared data to thosse columns. This can be done by executing the following query with the [S3 Java Client](https://docs.aws.amazon.com/AmazonS3/latest/dev/SelectObjectContentUsingJava.html).
```sql
SELECT s._2, s._24 FROM S3Object s WHERE s._2 IS NOT NULL AND s._24 <> ''
```

Unfortunately not all CSV entries can be accessed with S3 Select. Some of them have encoding problems or are too long for
S3 Select. To be able to process these files anyway we catch client exceptions and use the previous way (downloading the whole file)as fallback solution.

## Measuring the effects of the optimizations
![Results of Optimization](./Group%2022/img/results-optimization.png)

As the Spark History Server indicates, the optimizations were a great success. The first optimization reduced the execution
from 40 minutes to 5 minutes. So the relative improvement is 87%. This is a strong sign, that the default Spark S3 reading
mechanism is not ideal to read many files from S3.

On top of this the second optimization has reduced the execution time again by 8% so that the pipeline was
now executed within 4.6 minutes.

After already receiving such great results, the S3 Select approach improved it again by 24%! So that we were now able to run the whole pipeline within 3.5 minutes.

|                | EMR Price       | EC2 Spot-Price (approx.) |
| :--------------|---------------- | :------------- |
| **m4.large**   | $0.03 per Hour  | $0.03 per Hour |
| **m4.8xlarge** | $0.27 per Hour  | $0.54 per Hour |

Based on these prices, running a cluster of 1 `m4.large` master node and 20 `m4.8xlarge` core nodes for 3.5 Minutes would
cost $0.95 - **Our optimized pipeline can process the whole GDelt Dataset for less than a dollar!**

![Ganglia CPU and memory usage](./Group%2022/img/ganglia2.png)

After having a look on Ganglia, we can see that the optimizations have also reduced the CPU and memory usage dramatically.
Especially the implementation with S3 select, is only using a fraction of the available resources.

Why is this so? It seems, that we have another bottleneck let's find out if we can optimize it further.

## Adding another layer of parallelization

As we know Spark is distributing the work on executors (different JVMs), which are then [executing multiple tasks in
parallel](http://spark.apache.org/docs/latest/cluster-overview.html) (different Threads). All consecutive narrow transformations
(without a data shuffle in between) are grouped together [into a single stage](https://medium.com/@goyalsaurabh66/spark-basics-rdds-stages-tasks-and-dag-8da0f52f0454).
And then the stage is divided by the partitions and a task basically describes all the work which has to be applied to one partition.

In our Spark pipeline this actually means, that one task is responsible for downloading all files of the same day (96 CSV files),
extract all topics and count the topic appearances per day.

Normally Spark is so configured, that one executor can execute multiple tasks in parallel (`executers-core` property) which
relates to the number of available cores for one executor. However the work of one task is done sequentially. For computation heavy transformations, this fits perfectly but we are downloading files over the network.
After one request is sent to S3, the thread is basically idle while waiting for the response. To reduce this idle time we
decided to additionally parallelize the work done in one task by using `scala.concurrent.Future`. (This approach is inspired
by [this](https://stackoverflow.com/questions/25725539/how-do-you-perform-blocking-io-in-apache-spark-job) Stackoverflow post.)

This is a non-trivial change in the code, but we hope the following (simplified) code snippet gives a basic idea:
```
partitionedFiles
    .map { e => //Instead of downloading the file directly, we do it in a Future which means we do it in the background
        Future(readFileFromBucketWithS3Select("gdelt-open-data", e.replace("s3://gdelt-open-data/", "")))
    }
    .mapPartitions[TraversableOnce[(String, String)]]({ f: Iterator[Future[TraversableOnce[(String, String)]]] =>
        //Now we wait until all futures of the same partion have finished their request. The max duration is jut an upper wating limit
        Await.result(Future.sequence(f), Duration(1, HOURS))
    }, preservesPartitioning = true)
```

The AWS Java client actually is implemented threadsafe, therefore we can use the same client instance for all requests. However we must adapt the `maxAllowedConnections` property so that the client does support our multi thread approach.
Additionally we have to configure a thread pool to control how many JVM threads can be created. Fo now we decided We just have used 200
threads and the same number od allowed connections to see if we can make a difference with this approach. Probably this
parameter can be tuned further for even more performance.

After doing the first experiments on AWS we have seen, that sending S3 requests in a higher frequency has increased the
probability, that one request fails. The problem with Sparks retry mechanism, that he is retrying the whole task. In our
context again this means, when one request fails Spark is downloading again 96 CSV files which is quite time consuming.
Therefore we have implemented a very simple(!) retry mechanism, which retries an individual request as soon as it fails.

After running the pipline again on the well known 20 x c4.x8large cluster we were able to process the whole data set in
1.9 min. Therefore this optimization has actually improved the execution time again by 46%. An incredible results, especially
when keeping in mind that we have done so many other optimizations before.

![CPU and memory usage](./Group%2022/img/ganglia3.png)

As Ganglia indicates, now more of the available resources are used. But it seems that there is still potential to use
the available resources more efficient.

## Further challenges

![Runtime of different stages](./Group%2022/img/history-server-stages.png)
As the Spark History server indicates the stage which is downloading the files is still by far the most time consuming one.
Additionally we can see that this stage is separated into 1519 tasks. The 139 executors with 5 cores each can process 695 tasks
in parallel. This means that on average every executor core has to process 2.2 tasks. Because this value is very small the
task scheduling is not very flexible and at the end of a the stage we easily run at the situation that many executor cores
have to wait until the other tasks are finished.

The following picture describes the situation with simplified numbers. In the situation of the picture 7 tasks are split
between 3 executor (with 1 core).

![Task Scheduling Problem](./Group%2022/img/task-scheduling-problem.png)

To reduce the waiting time the number of partitions must be significantly bigger then the number of
executor cores. So there are basically to approaches either to increase th number of partitions (smaller partitions) or
to reduce the number of executors. Making the parition size small will also introduce new shuffling (basically working
against Optimization 2), therefore experiments must show if there is a more idle size.

Reducing the number of executors obviously will make the whole pipeline slower, but on the other hand this allows to use
the existing resources more efficient and might be an interesting

## Conclusion
As described at the beginning of the report we optimized for execution time and we think, that we reached quite impressive results.
From the 40 minutes we had at the beginning we were able to reduce the execution time to less than 2 minutes! So in total we
have reduced the execution time by 95%!

During the work in this lab it was interesting to learn how bad the Spark default configurations often are for some special
use-cases. We often have reached the point, where we thought we are close to the optimum and further improvements can maximal
improve the pipeline by a few seconds. And then we came up with new ideas. Often the implementations were not
that straight forward as it seems in this blogpost, because corner cases had to be identified and manually handled (e.g.
S3 Select on wrongly encoded files). In any case we are curious to read the other blogposts to figure out which optimization
we have overseen.

Because of the already quite lengthy blogpost we have not included the many experiments we did and which were not leading
to promising results. E.g. we have experimented with different executor sizes but we haven't found clear results. Also because they were hard to reproduce. So it seemed this was a dead end and other factors we can't control had a much
higher impact. Even if it might seem like all this optimizations were obvious and straight forward. They weren't! Coming up
with ideas required a lot of experiements, try and error and a lot of AWS credits.

As already discussed in further challenges the cluster size does not perfectly fit to our problem. Because we mainly focused
on code optimizations it will be interesting to combine our results with results from other groups. Maybe we can apply our
modifications also to the code of another group which has focused on finding a more economic (cheaper) cluster setup. Because
our optimizations mainly try to use the available resources more efficiently we think they should be also applicable in this context.
