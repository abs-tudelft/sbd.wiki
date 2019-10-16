# SC Lab 2: Analyzing the GDELT dataset on an AWS cluster
Daniele Foffano \& Maaike Visser
Group 4


## Introduction
For this lab, our goal was to find the top ten most mentioned topics for each date in the [GDELT dataset](https://www.gdeltproject.org/data.html) in under 30 minutes by running our application on an AWS cluster.

## Approach 1: `sort` and `groupBy`

We started this assignment by simply running one of the applications we created for the first lab exercise and collecting data on its performance. Since the GDELT data is structured, we decided to use our `DataFrame`-based solution such as to leverage the power of Spark's built in optimizers. This decision was supported by the fact that the performance of our `DataFrame`-based implementation was better than that of our `RDD`-based implementation, and scaled better with increasing number of segments.

Generally speaking, our approach was as follows:
1. Associate each topic with the date it was mentioned. We elected to count each topic only once per source.
2. Group the rows by date and topic
3. Count the number of rows for each date-topic pair
5. Group by date and aggregate the topics and their counts into a list
6. Limit the number of entries in each list to the top 10 with our own Scala function


```scala
val ds_nodup_dis = ds_split_dis.withColumn("allNames", explode($"allNames")).distinct
                            .groupBy("date","allNames")
                            .count()
                            .sort(desc("count"))
                            .groupBy("date")
                            .agg(collect_list(struct("allNames", "count")).as("names"))
                            .select($"date", limitSize(10, $"names").as("top10_names"))
```


### Shuffle and data spill consequences

In order to get a feel for running applications on a cluster, we first ran our application on 4 m4.large nodes and around 10000 segments. When this worked, we decided to switch to the faster c4.8xlarge nodes and scale up by doubling both the number of nodes and the number of segments for each experiment. The assumption here was that doubling the data size would not require *much* more than double the processing power, and thus that additional overhead would still "fit". However, when we tried to process the entire GDELT dataset on a 20-node cluster, nodes started failing due to a *TaskMemoryManager* error caused by the data **spilling** (i.e.: being stored on disk due to memory fulfilment).

```
19/10/08 14:22:19 ERROR TaskMemoryManager: error while calling spill() on org.apache.spark.util.collection.unsafe.sort.UnsafeExternalSorter@7102b699
java.io.IOException: No space left on device
    at java.io.FileOutputStream.writeBytes(Native Method)
    at java.io.FileOutputStream.write(FileOutputStream.java:326)
    at ...
```

Normally, disk spills should be handled gracefully by Spark, and should at most cause your performance to degrade. However, due to the way we wrote our application, Spark was creating RDDs that were too large to fit even on disk, prompting the execution to abort all together. The high data spill volume was most likely due to to our call to `.agg(collect_list(struct("allNames", "count")).as("names"))`, which had to collect a very large number of rows (one for each topic mentioned in each article on each date!). Only *after* aggregating, the topics were filtered by count.

It was around this time that we became aware of another issue in our solution: the **non-deterministic** output of the `.collect_list()` function, due to the shuffle resulting from the first call to `.groupBy()`. According to the [PySpark documentation](https://spark.apache.org/docs/latest/api/python/pyspark.sql.html?highlight=collect_list):

>The [collect_list] function is non-deterministic because the order of collected results depends on order of rows which may be non-deterministic after a shuffle.

That is, when collecting all the data into the list the order may not be the correct one since after the shuffle the order is not guaranteed to be the same as before.

## Approach 2: Window
At this point, we had identified two key elements that needed to change:
1. The inefficient use of `.agg()`
2. The non-deterministic `.collect_list()`

We tackled both of these problems at the same time by reworking our application to use Spark's [Window](https://spark.apache.org/docs/2.2.2/api/scala/index.html#org.apache.spark.sql.expressions.Window$) functionality in combination with [`rank()`](https://jaceklaskowski.gitbooks.io/mastering-spark-sql/spark-sql-functions-windows.html#rank) and [`filter()`](https://www.scala-lang.org/api/current/scala/collection/immutable/List.html#filter(p:A=%3EBoolean):List[A])).


Our new approach was as follows:
1. Follow the same approach as before up until we have counted the topics
1. Define a Window to partition by date and sort descending by count
2. Rank the counted topics and filter by top ten ranked
3. Group, aggregate, etc. the same way as before.

```scala
val windowSort = Window.partitionBy("date").orderBy(desc("count"))

val counted = ds_split_dis.withColumn("allNames", explode($"allNames")).distinct
                            .groupBy("date","allNames")
                            .count()
val ds_top_ten = counted.withColumn("rank", rank().over(windowSort))
							.filter(col("rank") <= 10)
							.groupBy("date")
							.agg(collect_list(struct("allNames", "count")).as("names"))
							.select("date","names")
							.orderBy("date")
```

The reason this approach fixes the disk spill is that, instead of aggregating all of the possible rows and only then filtering, we _first_ filter, _then_ aggregate. This greatly limits the amount of data that needs to be kept in memory. The non-determinism is solved because in the Window we explicitely define, through the [*partitionBy()*](https://spark.apache.org/docs/2.2.0/api/java/org/apache/spark/sql/DataFrameWriter.html#partitionBy-java.lang.String...-) function, how to partition our data (in our case, by the "date" column). Since the data are now partitioned by the column we are using for the `.groupBy()`, the `.collect_list()` has become deterministic: it will collect the data as it is sorted in the partition (ig.: there is no risk that the shuffle is going to affect the order of the rows).

### Driver memory
After testing locally we ran our new solution on a couple of clusters, again starting small and scaling up by doubling the number of nodes and segments simultaneously. To our frustration, the application failed for 16 nodes and ~120000 segments. The issue was tracked down to the following error:

> `19/10/09 18:36:18 ERROR Client: Application diagnostics message: Application application_1570645972021_0001 failed 2 times due to AM Container for appattempt_1570645972021_0001_000002 exited with  exitCode: -104`
> `Failing this attempt.Diagnostics: Container [pid=14388,containerID=container_1570645972021_0001_02_000001] is running beyond physical memory limits. Current usage: 1.4 GB of 1.4 GB physical memory used; 3.6 GB of 6.9 GB virtual memory used. Killing container.`

What is happening here? The secret is in this line: `Container [pid=14388,containerID=container_1570645972021_0001_02_000001] is running beyond physical memory limits.` It turns out that the failing container was precisely the one that contained the Spark driver, and it was running out of memory! Luckily, there is an easy solution: just tell Spark to allocate more driver memory. We can do this with by setting the `spark-submit` option `--driver-memory=4g`.

This time when we ran our application, it worked: we processed the entire GDELT dataset in around 7 minutes on 20 c4.8xlarge nodes!

## Performance tuning
Now that we had a working application, we turned our eye to the performance metrics we defined in the first lab: runtime, and cost.

With respect to these metrics, we asked ourselves two questions:

1. Can we decrease the number of nodes we need while keeping the runtime under the specified 30 minutes?
2. Is it cheaper to run for a longer time on fewer nodes? Or to run for a shorter time on more nodes?

Before tackling these questions, we tried making our application a bit more efficient by using the [Kryo](https://github.com/EsotericSoftware/kryo) serializer instead of the standard Java serializer. However, this did not result in a noticable performance increase. This may be because we are mainly operating on `String`s, and not on more complex objects.

### Question 1
Since our application was able to process the entire GDELT dataset on 20 nodes in less than 10 minutes, we suspected that we could decrease the number of cores quite drastically and still stay under the 30 minutes specified in the manual. The thought behind this was that running fewer course could result in a lower total cost. We did some more runs on smaller and smaller clusters to see at which point the execution time would rise above 30 minutes. From our limited experiments, we found that this number was at 9 nodes.

### Question 2
While we found that we could run on fewer nodes and stay under the time limit, this did not tell us whether doing so was actually _cheaper_. To answer this question, we needed to quantify the relationship between number of nodes, runtime, and cost. We ran 24 experiments in total for six different fractions of the total data set, and 4 different numbers of nodes. We cut off tasks that were running for longer than 30 minutes to match the constraints mentioned in the manual. The results are in the table at the end of this blog post.

To get a feel for what the data is telling us, we plot the runtime in minutes versus the number of segments. Since we ran on clusters of four different sizes, we create graphs for each cluster size.

![](./Group%2004/img/gscaling_graphs.png)

***Figure 1**: Runtime plot for different number of cores.*


Looking at the graphs, we observe an increase in execution time as we increase the number of segments, as we might expect. From our limited data, the relationship seems roughly linear.

![](./Group%2004/img/gcores.png)

***Figure 2**: Runtime plot for different number of cores with regression lines.*

Additionally, we see that the slope of the regression line decreases as we increase the number of nodes. This indicates that the fewer cores you have, the larger the impact of increasing your dataset size is. This makes sense: if you have more nodes, the workload can be divided over more workers.

The summary of the linear regression below confirms that both the number of segments and the number of cores significantly influence the runtime. It states that 73.8% of the variation we see in the data is explained by varying our independent variables instead of by errors. Additionally, we can see that both the number of segments and the number of cores is significant with 95% confidence, since the p-values are smaller than 0.05.

![](./Group%2004/img/glinear_regression.jpeg)

***Figure 3**: Linear regression on runtime versus number of segments and cores.*


With the runtime more or less quantified, we can make the translation to actual cost. We work under the assumption that each one of our nodes has an hourly price of around 0.3$ (see [AWS pricing](https://aws.amazon.com/emr/pricing/)), or $0.005/minute. We can now calculate the cost of each job, also found in the table at the end.

The total costs paint an interesting picture: it seems that for larger data sets, it does not matter if we run for a long time on few cores or for a shorter time on many cores - the final cost is roughly the same! If we (or a company) use this application, we may as well run it on more cores and be done more quickly. After all, the sooner we have our processed data, the sooner we can use it to make *more* money! It should be noted that the same does not seem to hold for smaller datasets. There, running for longer times on smaller clusters is indeed cheaper.


We should mention at this point that while the observed differences in runtime (and thus, cost) are statistically significant, the sample size is clearly very small. To know for certain whether the relationships we found hold, more experiments on different cluster configurations and datasets should be performed. For example, it may well be that for larger datasets or clusters the cost/runtime tradeoff is different.



## Conclusion
While we tried our hand at some performance tuning, if time had permitted we would have liked to try out some more ideas:

- Apply more methods from the [Tuning Spark](https://spark.apache.org/docs/latest/tuning.html) guide. We only tried the Kryo serializer, and as mentioned earlier it did not seem to have an impact. Some other suggestions from the guide were for example tuning your garbage collection. While we did throw a cursory glance at the output of our cluster, we did not dive deep enough into the topic of GC to confidently make any changes.
- Another often-mentioned factor is the balance between the number of cores and executors, and the size of the data partitions. It would have been interesting to see how this would have mattered for our workload.
- With respect to cost, it would interesting to see if cost/runtime tradeoffs are different for other machine types.
- In the newest version of our application, we end with a `.select` and a `.orderBy` to get the data in a similar format as in the manual. Without these calls, our application would probably be faster.

In the end, based on this lab, we reached a number of general conclusions.
- Limiting the amount of data as much as possible and as early as possible makes your application faster and more scalable.
- If you're willing to wait a bit longer, you can save on the number of cores to execute your workload. However, this may not actually be cheaper.


## Experimental results
***Table 1:** The runtime in minutes for different numbers of cores and segments, as well as the resulting cost.*

| number of segments | number of cores | runtime (minutes) | cost ($) |
| ------------------ | --------------- | ------------------| -------- |
| 2080               | 4               | 1.3               | 0.026    |
| 9746               | 4               | 2.8               | 0.056    |
| 30107              | 4               | 7.2               | 0.144    |
| 65197              | 4               | >30               | -        |
| 99246              | 4               | >30               | -        |
| 143435             | 4               | >30               | -        |
| 2080               | 8               | 1.1               | 0.044    |
| 9746               | 8               | 1.8               | 0.148    |
| 30107              | 8               | 3.7               | 0.148    |
| 65197              | 8               | 8.4               | 0.336    |
| 99246              | 8               | 14                | 0.56     |
| 143435             | 8               | >30               | -        |
| 2080               | 16              | 1.2               | 0.096    |
| 9746               | 16              | 1.4               | 0.112    |
| 30107              | 16              | 2.4               | 0.192    |
| 65197              | 16              | 4                 | 0.32     |
| 99246              | 16              | 6.4               | 0.512    |
| 143435             | 16              | 8.3               | 0.664    |
| 2080               | 20              | 1.0               | 0.1      |
| 9746               | 20              | 1.5               | 0.15     |
| 30107              | 20              | 2.1               | 0.21     |
| 65197              | 20              | 3.6               | 0.36     |
| 99246              | 20              | 5.5               | 0.55     |
| 143435             | 20              | 7                 | 0.7      |
