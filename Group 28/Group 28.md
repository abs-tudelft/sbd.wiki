# Analysing GDELT

In this post we will be detailing some of the challenges we faced while building our Spark application for producing the top ten most talked about topics per day.

#### Tuning Spark
Our code from the first lab did not work right of the bat in a cluster. We had to adjust some code to be more efficient when dealing the keys. We implemented a transformation that took the data to a ((date,topic),1) format, which allowed us to easily apply a reduce by key and simply sum the count for each date,topic combination. To group the data by date, however, we need a key consisting of only the date, so we implemented a simple key swap from ((date,topic),count) to (date, (topic,count)). These modifications allowed us to run the code succesfully on a cluster.

This was not the end-all however, because while the cluster sometimes succeeded in running the full dataset, most of the time it would fail because of lost executors. Because our code was apparently good enough to run the 2015 dataset without errors, we thought the problem might lie with the configuration of Spark.

Spark has many variables and configurations to tune. Our biggest problem at the start was that we did not really understand how the various memory and parallelism settings interplayed with each other. In the end we simply configured spark.maxmimizeResourceAllocation to be set to true and the cluster automatically adjusted several parameters based on the available CPUs and memory.

While this did increase many useful parameters, it did not actually help the problem we were having. Executors were still running out of memory, or at least that was what we thought was happening. We did not completely figure this out, but one of two things was happening. Either the executors were running out of memory, or the map operation the cluster was performing that triggered the OutOfMemory errors on several executors created too much garbage collection overhead, so much that it took up 98%+ time of actual compute time. According to several resources on the internet this could be the cause of the specific error we were getting. Looking at the operation, map{case ((a,b),c) => (a,(b,c))}, leads one to believe that it creates a lot of intermediary objects which are discarded a short while later. This would explain why the garbage collector got hung up on this.

In any case, the way we fixed this problem was by increasing the amount of tasks for this map operation (which was set by default to the amount of partitions returned by the reduceByKey operation preceding the map), which meant that each task was smaller, reducing the amount of intermediary objects to be generated and therefore reducing the amount of GC time. This fixed our last problem and our code would run the entire dataset without any problems.

The moral of the story is that just increasing memory does not always fix a problem. Smaller individual tasks can help alleviate exponentially increasing amounts of generated intermediary objects.

#### Creating output
Generating output in a useful format requires some thought in Spark. One option is to use standard Scala/Java to write to a file in the cluster and move it somewhere else afterwards. Another is to use Spark's saveAsTextFile function to directly write to a S3 bucket. The saveAsTextFile function writes one output file per partition in the RDD you call it on. In our case this meant that we would get 1440 (the amount of default partitions set by spark.default.parallelism, which is equal to the number of executors times the number of cores per node times 2) output files, containing either the top ten topics from one date or nothing at all.

There were two solutions for this problem: we could either not use saveAsTextFile and write our own RDD-to-file function or simply make sure the amount of partitions in the RDD was lower. We opted to go with the second one, because once all the mapping and reducing is done, the final RDD contains less than a megabyte of data. Repartioning this RDD to only contain one partition is possible in this case, but this only worked because the final data was very small, of course. 

#### The trouble with groupByKey
As a potential improvement, we looked at the ordering operation. This operation first uses groupByKey to make groups for all the keys, dates in this cases. Then it orders these groups and takes the ten topics with the highest count.

But groupByKey operations are expensive, memory and network wise, so we thought that combineByKey might fix this. CombineByKey can be used to first merge values in each partition before performing a full shuffle, therefore reducing the amount of data to be send.

So combineByKey can be used to assemble a list of the ten topics with the highest count for each partition, and then combine them, thereby taking the ten topics of the combined value that have the highest count. This can be implemented using a scala version of this custom TakeOrderedByKey, from [this blog post](https://www.lab41.org/transformers-rdd-in-disguise/). This takes all the values from the groups, then at each node adds all the values from the node to the current list, and then passes the top N values from that list onto the next part. This appends a new value, and again takes the N highest. Finally, to combine the lists from the different partitions it simply merges them and then takes the N highest values. If a function like this is used, only ten values per key have to be send from each partition, rather than all the values for each key as needed by groupByKey.

An initial scala implementation is shown below. Even better might be to use a format for the list of ten values that has a standard length and then replace the lowest value with the new value if it is higher, because now the list is a buffer that is constantly changing size unnecessarily.

```scala
    val create_combiner=(first_value:(String,Int))=>
        ListBuffer[(String, Int)](first_value)
    val merge_value=(combined_values:
        ListBuffer[(String, Int)], new_value:(String,Int))=>
        (combined_values+=new_value).sortBy(_._2)
        (Ordering[Int].reverse).take(10)
    val merge_combiner=(combined_values1:ListBuffer[(String, Int)],
        combined_values2:ListBuffer[(String,Int)]) =>
        (combined_values1++combined_values2).sortBy(_._2)
        (Ordering[Int].reverse).take(10)
    //rest of code
    combineByKey(create_combiner, merge_value, merge_combiner)
```