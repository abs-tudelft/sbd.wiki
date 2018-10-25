# Super Computing For Big Data: Analyzing the GDELT 2.0 Events Dataset

## Description
In the previous lab assignment, we had developed a Scala application running on [Apache Spark](https://spark.apache.org/) which analysed a small segment of the [GDELT 2.0 Events DataSet](http://data.gdeltproject.org/gdeltv2/masterfilelist.txt) and produced a list of the top 10 topics for each day within the segment.
The aim of this lab assignment however was to scale the application from the previous lab to analyse the entire GDELT DataSet - about 3.7TB (at the time of writing). This analysis was to be done on [Amazon's Elastic Map Reduce (EMR)](https://aws.amazon.com/emr/) platform.

From the previous lab, there had been two major metrics - time to complete the analysis and amount spent completing the analysis. In this lab assignment, in addition to scaling the application to the complete DataSet, it was also required that the application be optimized for either time, cost or some other combination of the two.

## Improving the Code
The first task to complete in scaling the application was the optimization of the code itself. While the code from lab 1 did its job, it would not have scaled to a large cluster - the type which we would be running on EMR. We take a look at some of the potential gotchas from lab 1 and the fixes we implemented

### The fear of groupByKey is not the beginning of wisdom
While working on Lab 1, one of the messages that came across strongly was *Avoid GroupByKey by all means necessary*. This fear was not unfounded as the `groupByKey` operation on an RDD can be very expensive and lead to performance penalties. Also, the nature of the application i.e. top 10 words per date involved a natural groupByKey flow i.e. grouping the words by date.

To avoid this, in the first version of the application, we first collected a list of all the dates in the data set segment, and then used this list to filter on a reduced data set and pick out the top 10 words for that date. This is shown below
```scala
val dateSet: mutable.Set[String] = mutable.Set()
val dateRegex = ".*(\\d{8})(\\d{6}).*.csv$".r
val dateExtractorRegex = "^(\\d{4})(\\d{2})(\\d{2})".r
csvFiles.foreach(dateString => {
	val dateRegex(matchedString, _) = dateString
	if (!matchedString.isEmpty) {
		dateSet += matchedString
	}
})

...
reducedKeyedLines.cache()

dateSet.foreach(currentDate => {
	val dateExtractorRegex(year, month, day) = currentDate
	val formatedDateString = Array(year, month, day).mkString("-")
	val top10 = reducedKeyedLines.filter(item => {
		item._2.dateString == currentDate
	})
	.sortBy(_._2.count, ascending = false)
	.values.map(item => {
		Map(
			"topic" -> item.word,
			"count" -> item.count
		)
	}).take(10)
})
```
There were a number of downsides to this:
1. We had to first run a regex match on every csv file to get the list of dates. Easy when you're dealing with a thousand files, not so easy when you've got 120,000 files. Also, a bug in Hadoop (mentioned later), would not have even made this feasible.
2. Since the `reducedKeyedLines` RDD was filtered multiple times (for as many unique dates in the date set), it was cached for better performance. However, for the entire data set, the reducedKeyedLines RDD was approximately 24GB. Caching that much data would require more memory than the setup would have to use if the cache was not used.
3. The RDD was filtered multiple times. The GDELT data set spans from 2015 to 2018, approximately 3 years (1095 days). This would mean that the RDD would be filtered more than 1000 times. It would most likely be more efficient to do a `groupByKey` than use this method.

#### The Fix
While coming up with a fix, we discovered that we could avoid a groupByKey. The first map operation on the RDD could be designed so the resulting RDD is already grouped by a key i.e the date. Problem solved! The snippet is shown below
```scala

val mappedRdd = filteredRdd.map(line => {
  val datePart = line(1)
  val dateExtractorRegex(year, month, day, _) = datePart
  val dateString = year + month + day
  var parts = line(23).split(";")
  val wordCount: mutable.HashMap[String, Int] = mutable.HashMap()
  parts.foreach(part => {
    val filterRegex = "ParentCategory".r
    val word = part.split(",")(0)
    if (word.length > 0 && filterRegex.findFirstMatchIn(word).isEmpty) {
      if (wordCount.isDefinedAt(word)) {
        wordCount(word) += 1
      } else {
        wordCount(word) = 1
      }
    }
  })
  (dateString, wordCount)
})
```

### Simplifying the Map and Filter Transformations
The next part of the code that was updated were the map and filter transformations. The initial implementation tried to be too fancy and in the end resulted in more expensive operations. For the improvement, the implementation was made as simple was possible. This resulted in fewer lines of code and ultimately less expensive operations. The improved map transformation is shown in the listing above while the previous map transformation is shown below:
```scala
val mappedRdd = filteredRdd.flatMap(line => {
  val dateString = line(1)
  val parts = line(23).split(";")
  val words = parts.map(wordCount => {
    val wordCountSplit = wordCount.split(",")
    var word: String = ""
    if (wordCountSplit.length == 2) {
      word = wordCountSplit(0)
    }
    word
  }).filter(word => {
    word.length > 0
  })
  val wordCount: mutable.HashMap[String, Int] = mutable.HashMap()
  words.foreach(word => {
    if (wordCount.isDefinedAt(word)) {
      wordCount(word) += 1
    } else {
      wordCount(word) = 1
    }
  })
  val items = wordCount.map(wordCountMap => {
    WordCountItem(wordCountMap._1, wordCountMap._2, dateString.slice(0, 8))
  }).toArray
  items
})
```

### Benchmarks
To measure the improvements, the two versions of the application were benchmarked over segments of the data set. The results are shown below:

|No.Segments | Size (MB) | Time to Run (secs) (Old Implementation) | Time to Run (secs) (New Implementation) |
|--------------|--------------------------|--------------------------------|
|        10    | 371  |       7.283      | 4.945
|        20    |   567 |    11.041     | 6.965
|        50    |   1342 |     23.408     | 8.410

As can be seen, there was a notable improvement in the performance, with the new implementation achieving a speed up of almost 3X (in the case of 50 segments).


## Scaling to the Entire GDELT DataSet
The next step was to check if the newer version would actually scale to the complete GDELT data set. To do this, we first tested the application on EMR with 1000 segments (approximately 24GB) and 10,000 segments (approximately 240GB).

We tried testing with 100,000 segments (approximately 2.4TB) but Hadoop has a [*small files problem*](http://blog.cloudera.com/blog/2009/02/the-small-files-problem/) which prevented the test from completing in reasonable time. While testing the scaling behavior, the application processed a file which contained a list of the files to process. It first reads the file, gets all the lines (where each line corresponds to the path or URL of a file), concatenates the lines with a comma and passes that to the RDD generating function e.g. `sparkContext.textFile`. As a result of the small files bug, Hadoop takes a long time processing the input in this concatenated format and for 100,000 files the processing time was simply too long.

We also had to handle the case of missing files. In the GDELT data set, not all the data files exist. A tiny fraction of them return a HTTP 404 response. This causes the analysis to fail. To overcome this, we implemented a custom `TextInputFormat` class which allowed us to override the exception on missing file behavior of the default TextInputFormat class.

### Scaling Run - 1000 Segments
For this run, we picked three different cluster configurations.

#### Configuration 1
* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - m4.large (4 virtual cores) 8 Gb memory) x3
* Num of executor cores (1)
* Num of executors (9)
* Memory per Executor (2GB)

#### Rationale Behind Configuration
As stated above, we used 3 m4.large Elastic compute cloud (EC2) instances as the core nodes. On each node, we reserved 1 core and 2GB of memory for handling Yarn/Hadoop overhead. This leaves 3 cores and 6GB of memory per instance. By setting the number of executor cores to 1 we effectively requested for 3 executors per instance for a total of 9 executors across all 3 instances. These executors would share the available 6GB of memory with each getting 2GB of memory.

#### Results
The analysis of the 1000 files completed in 6 minutes. Memory utilization was under 50% of cluster capacity while CPU utilization was 80% of full capacity.

#### Configuration 2
* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - m4.large (4 virtual cores) 8 Gb memory) x6
* Num of executor cores (1)
* Num of executors (18)
* Memory per Executor (2GB)

For this configuration, the number of core nodes was doubled. Keeping the executor core count and memory the same this had the effect of doubling the number of executors (18 from 9).

#### Results
This time the analysis completed in 3.4 minutes. Memory utilization stayed under  50% while CPU utilization was approximately 90% of cluster capacity.

#### Configuration 3
* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - m4.large (4 virtual cores 8 Gb memory) x6
* Num of executor cores (2)
* Num of executors (9)
* Memory per Executor (3GB)

For this configuration, using the same number of instances as the previous configuration, we increased the number of cores per executor (from 1 to 2) and increased the memory per executor (from 2GB to 3GB). With this the executors were fewer (9 from 18) but with improved CPU and memory resources.

### Results
The results were identical to that of configuration 2, with run time of 3.4 minutes and memory utilization of under 50% and CPU utilization of 90%.

### Scaling Run - 10000 Segments
For this run, the target was to complete the analysis within 3-5 minutes. Since the data had increased ten fold, we estimated that increasing the resources from configuration 2 or 3 (which completed in 3.4minutes) by a factor of 10 would achieve the desired target.

10  m4.2x large EC2 instances were used as core nodes while 1 m4.2x large EC2 instance was used as the master node. The m4.2x large EC2 instance has 16 virtual cores and 32 GB of memory.  One core and  2GB of memory per instance was reserved for YARN/Hadoop overhead. This leaves 15 virtual cores and 30 GB of memory per instance.

The configurations tested are given below

#### Configuration 1
* Master Node - m4.2x.large (16 virtual cores 32 Gb memory) x1
* Core Nodes - m4.2x.large (16 virtual cores 32 Gb memory) x10
* Num of executor cores (1)
* Num of executors (150)
* Memory per Executor (2GB)

#### Configuration 2
* Master Node - m4.2x.large (16 virtual cores 32 Gb memory) x1
* Core Nodes - m4.2x.large (16 virtual cores 32 Gb memory) x10
* Num of executor cores (3)
* Num of executors (50)
* Memory per Executor (6GB)

#### Configuration 3
* Master Node - m4.2x.large (16 virtual cores 32 Gb memory) x1
* Core Nodes - m4.2x.large (16 virtual cores 32 Gb memory) x10
* Num of executor cores (5)
* Num of executors (30)
* Memory per Executor (10GB)


All configurations produced similar results. The analysis completed in 9 minutes, although the actual time reported by the Spark Web UI was 3.9 minutes. We attributed the difference to the time to fetch the files. CPU utilization was between 70-80% of cluster capacity while memory utilization was below 20% of full capacity.

### Concluding the Scaling Test
From the results of the scaling test we were convinced that the application did indeed scale with an increase in resources.

For the full data set which was about 13 times larger than the 10,000 segment, we estimated that a 13 fold increase in compute resources would be able to complete the analysis in similar runtime i.e. 3-5 minutes. This would mean 1560 virtual cores and 3120GB of memory.

However, the requirements for lab2 stated that at a minimum the analysis must be completed with 20 c4.x8 large machines under 30 minutes. The c4.x8 has 36 virtual cores and 60GB of memory (for a total of 720 virtual cores and 1200 GB of memory for 20 instances). While this was wel short of the estimate, the c4.x8 instances are optimized for compute intensive operations when compared to more general purpose m4 instances. This means that a c4 instance would perform better than an equally sized m4 instance. Hence, the 720 cores of c4.x8.large should be able to match the 1560 cores of the m4.x2.large instance. As for the memory gap, the scaling runs showed that the application was more likely to be bottle-necked by CPU resources than by memory (with memory utilization under 20%) hence the difference between the minimum memory requirements (1200GB) and the estimated memory requirement (3120GB) was not cause for alarm.


## Full GDELT Run
With the scaling test completed, we could now run the application on the entire data set. There were still some challenges during the first few runs

### Challenges
In the first few trials, the application crashed immediately it begun the reduceByKey operation. It crashed with an error saying "container XXX killed by yarn for exceeding physical memory limits". This was despite memory utilization being across the cluster being well within the 50% mark. To solve this, the *spark.driver.memory* setting was explicitly added to the spark-defaults runtime configuration and specified as 4g (4GB). This stopped the error.

Also, while writing to S3, it was observed that the process was very slow. Some tasks also failed with an error code from AWS S3 saying  *Please reduce your request rate. (Service: Amazon S3; Status Code: 503; Error Code: SlowDown*. An Internet search showed that this was caused by attempting to write too many files to S3 at a time. To solve this the code was modified to repartition the data to a hundred partitions before writing to S3. This solved the issue and the write to S3 finished in less than 10 seconds

### Configuration and Results
The cluster was configured with 1 m4.large (4 virtual cores and 8GB memory) for the master node and 20 c4.x8.large instances (36 virtual cores and 60GB memory) for the core nodes. The configuration is given below:
* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - c4.8x.large (36 virtual cores 60 Gb memory) x20
* Num of executor cores (5)
* Num of executors (120)
* Memory per Executor (9GB)

#### Results
This cluster configuration completed the data set in 8 minutes. CPU Utilization was approximately 50% of cluster capacity and memory utilization was under 30% of cluster capacity.

### Other Configurations
The following configurations were also tested:

* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - c4.8x.large (36 virtual cores 60 Gb memory) x18
* Num of executor cores (5)
* Num of executors (108)
* Memory per Executor (9GB)

#### Results
This configuration completed the run in 9 minutes with similar CPU and memory utilization.

* Master Node - m4.large (4 virtual cores 8 Gb memory) x1
* Core Nodes - c4.8x.large (36 virtual cores 60 Gb memory) x12
* Num of executor cores (23)
* Num of executors (120)
* Memory per Executor (6GB)

#### Results
This configuration completed the run in 14 minutes with similar CPU and memory utilization.

## Optimizations
We ran the analysis this time using the Kyro Serialiser as opposed to the default Java serialization. While this did not improve the runtime the data being read and written between stages in the spark job.

We also switched to using an integer format of the date as the key during the map. This also reduced the data read/write between stages by a very small fraction.

## Cost Analysis
The cost for using EMR is given as
$$
T_c = t_r (N_{core} \times EC2_{core} + EC2_{master} + EMR)
$$
Where:
$$$T_c = Total\ Cost (\$)$$$
$$$t_r = Runtime(seconds)$$$
$$$N_{core} = Core\ Nodes\ Count $$$
$$$EC2_{core} = Price\ per\ minute\ of\ EC2\ core\ instance (\$) $$$
$$$EC2_{master} = Price\ per\ minute\ of\ EC2\ master\ instance (\$) $$$
$$$EMR = Price\ per\ minute\ of\ EMR (\$) $$$

From the EMR and EC2 pricing page, the following values were obtained.
EMR cost per minute (assuming c4.x8.large machines) = \$ 0.0045
EC2 Spot Pricing per minute for m4.large instance = \$ 0.000335
EC2 Spot Pricing per minute for c4.x8.large instance = \$ 0.00485

The cost analysis for the different full data set configuration is given below.

|Configuration | Master Node | Core Nodes | Runtime(minutes) | Cost ($) |
|--------------|-------------|------------|------------------|-------------|
|        1    | m4.large x1  |       c4.x8.large x20      | 8 | 0.82 |
|        2    |   m4.large x1 |    c4.x8.large x18     | 9 | 0.83 |
|        3    |   m4.large x1 |     c4.x8.large x12     | 14 | 0.88 |

From these results, picking the first configuration would be the most optimal solution as it achieves a better run time with a lower cost.

## Conclusion
One thing we should have done was run the application on a cluster with other (non c4.x8.large) instances. The profile of the application showed that the cluster resources were not fully utilized. Hence, there might a possibility of a smaller cluster configuration which would be able to produce similar results.

#### Note
* We turned of logging in S3. This increased the AWS bill considerably and it was not used beyond the first few runs
* We never got the exact number of requested executors. The actual number of executors was always smaller than requested. We attributed this to an underestimation of Hadoop/Yarn overhead.



