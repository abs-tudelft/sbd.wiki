# SBD Lab 2 - Group 27

## Introduction

In this lab,  the Spark application that was written for the first lab is run on an AWS cluster. The algorithm is run on all of the Gdelt project segments. During the implementation, different kind of errors and optimization problems were being encountered and dealt with.

## Spark application

In the first lab, we made two distinct applications: an RDD implementation and a Dataset implementation. After the first lab, we intended to use the RDD implementation for scaling it up to a cluster, because it gave the best results on all of the tested number of segments. However, we could already see the performance gap decreasing for the larger number of segments, and it became clear during the feedback session that it could be expected that a Dataset/Dataframe implementation would outperform an RDD implementation when run on all segments.

However, since we only used the Dataset API instead of the Dataframe API, our Dataset implementation performed suboptimal (the implementation was very similar to the RDD one, but `reduceByKey` was unavailable, which made us use the slower `groupByKey` followed by a `reduceGroups`). Because of that, we implemented a new Dataframe application, using the SQL-like functions. To increase performance furhter we have also decreased the number of shuffles being performed. In our initial Dataset implementation, 3 shuffles were needed because sorting was also done in Spark. By sorting in Scala instead of Spark (after first grouping the data for each date to a single executor), the number of shuffles was reduced to 2. In later stages, we have also used the Kryo serializer instead of the default serializer.

## Baseline cluster
To start with, we use `c4.8xlarge` nodes, with 36 cores and 60 GiB of memory each. As suggested in the manual, we're using 20 of these nodes. Our attempts to run the application on all segments initially failed due to a "Container is running beyond physical memory limits" error on the Application Master, that caused the application to terminate. Though we initially thought this was an issue with the application, it turned out to be an issue with the configuration instead. By specifying the option `--driver-memory 5g`, the Application Master (running on the master node of the cluster) had enough memory available (5 GiB) to continue running. Because we tried other configuration options before this one (such as `--num-executors`), the first working configuration took only around 7.6 minutes.

### Increasing performance
In lab 1 we set as goal for the second lab to minimize the total cost, because run time is already implicit in this metric. The first step to minimize the total cost is optimizing the performance (run time) of the cluster with 20 `c4.8xlarge` nodes. Since we have a large number segments, we should submit our Spark job with an optimal configuration.

Spark version 2.4.4 uses Hadoops client libraries for HDFS and YARN. The configurations of YARN start with the number of executors (`--num-executors`) which is the number of JVMs which will execute the job. We can also specify the number of cores per executor (`--executor-cores`). Note that these two options can be seen as the same thing, because the total number of cores is fixed. For example, with 20 `c4.8xlarge` nodes, there is a total of 720 cores. If we specify a total of 720 executors, the number of cores per executor must be 1. In all of the configurations we used, we ensured that these two configuration options matched in this way, to avoid potentially wasting any cores.

Another configuration option is the memory requested per executor (`--executor-memory`) [[1]]. When allocating these memories to executors we have to be careful: the JVM performs garbage collection. Yet, we know that in some cases garbage collection is not working as optimized as expected (expectations may be set to an explicit memory management unit). For larger memory sizes, there exists excessive garbage collection delays as the number of objects fetched increases which will finally result in higher deallocation delays [[2]].

When looking at the optimal number of executors, a tradeoff has to be made: on the one end of the possible configurations, we could assign 1 core to each executor, for a total of 720 executors. However, this increases the communication overhead and removes the advantages of running multiple tasks in a single JVM [[1]]. On the other end we could choose for 1 executor per node (36 cores per executor). However, too much task parallelism will result in decreased HDFS I/O throughput [[3]].



------

![image](./Group%2027/graph3.png)
![image](./Group%2027/graph4.png)

Figure 1:  CPU load graphs-Cluster CPU 15 `c4.8xlarge` nodes.

------


To illustrate this trade off, a cluster of 15 `c4.8xlarge` nodes is used. The first executed program in Fig. 1 is with optimal working configurations (between time 16:10 and 16:19). In the second configuration, a single executor is assigned to each node (36 cores). As seen from Fig. 1,  the cluster load decreases around 50\%. The second program executes for 15 seconds, whereas the first one executes for 7.9 seconds. For tiny executors (1 core per executor), the program ran for too long (more than 30 minutes) and was aborted.

Going back to the cluster with 20 `c4.8xlarge` nodes, a range of (balanced) configurations was tested. In the end, we discovered the fastest configuration to be the following:

- Total number of executors: 120 (`--num-executors 120` and `--executor-cores 6`)
- Executor memory: 7 GiB (`--executor-memory 7g`)

This configuration takes 6.2 minutes. With the current EC2 spot price of around \$0.3 per hour for `c4.8xlarge` nodes (\$6 for the cluster), this corresponds to a total cost of approximately \$0.62. Note that this price excludes the EMR cost, which almost doubles the price.

------

![image](./Group%2027/ganglia_80executors_1.png)

Figure 2: CPU graph for a cluster with 20 `c4.8xlarge` nodes.

------

Some cheaper options were found by reducing the number of (`c4.8xlarge`) nodes:

- With 15 nodes, the program runs for 7.9 minutes. With the previously mentioned Spot price of \$0.3 per node per hour, the total cost is \$0.59.
- With 10 nodes, the program takes 11 minutes. This corresponds to a cost of \$0.55.
- With 5 nodes, the run time is 22 minutes. The total cost is also \$0.55 in this case.



## A different cost perspective

Up to this point, we considered the cost in terms of run time (s) and price per second. However, an EMR cluster is paid per hour, and the total run time is rounded up to full hours. As such, the effective (EC2) cost for the previous cluster with 20 nodes would be \$6 instead of \$0.62. A more realistic way of reducing the costs is to pick a cluster that is as cheap as possible, while finishing execution in just under 1 hour.

To realize such a cheaper option, we will try to use a lower (total) number of c4 cores, such that the run time approaches 1 hour. Assuming the run time scales linearly with the number of nodes, we would need `720/(60/6.2) = 74.4`, or 75 cores. To start with, we tried a cluster with 5 `c4.4xlarge` nodes for a total of 80 cores. After some optimization of the `--executor-memory` using Ganglia to inspect the CPU load, this cluster is able to run in 43 minutes. The total cost for one hour is approximately \$0.74.

Because this configuration still has around 15 minutes to spare, a cluster with 4 `c4.4xlarge` nodes was tested with a total of 64 cores. This configuration is able to run in 53 minutes, which leaves enough time in 1 hour for starting the cluster, running the application, inspecting the results and terminating the cluster. The total cost for one hour is now approximately \$0.59, which is 10 times cheaper than the baseline cluster.



## References

[[1]] Distribution of Executors, Cores and Memory for a Spark Application running in Yarn

[[2]] M. Hertz and E. Berger, Quantifying the Performance of Garbage Collection vs. Explicit Memory Management

[[3]] How-to: Tune Your Apache Spark Jobs (Part 2)





[1]:https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html
[2]:https://people.cs.umass.edu/~emery/pubs/gcvsmalloc.pdf
[3]:https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/
