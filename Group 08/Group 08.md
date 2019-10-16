# Supercomputing for Big Data: an EMR benchmark

When working with large amounts of data it can be beneficial to run the application dealing with this data distributed across a cluster. In this blog post we describe our experiences and benchmark analysis using an Amazon ERM cluster for processing the [GDelt](https://www.gdeltproject.org/) dataset. To do so we have used two Scala implementations, one using Spark SQL (or DataFrames) and the other using Spark RDD. Throughout all runs the following tools have been used to benchmark the results: 1) Spark History for a processing timeline (including the executors) as well as to obtain the total run times and the actual computation times (per Spark job in the application) and 2) Ganglia to observe the hardware usage of all worker nodes. Our main goal is to optimize the code and cluster setup process the entire data set as fast as we can, and definitely in less than 30 minutes, on a cluster consisting of 20 c4.x8xlarge instances.

Prior to setting up a cluster and running the application there we decided to inspection the Spark history server data for a local run first. Here we noticed a large amount of time being spent on a "count" action. We were logging a count of the initial RDD containing all rows for debugging purposes. After removing the "count" the runtime was cut in half, as the application no longer needs to compute two results.

With this code improvement out of the way we could start with the interesting part: running Spark on an Amazon cluster and experiment with Spark settings. We will first outline the experiments with less powerful instances (part one), followed by experiments with a small cluster of c4.8xlarge instances (part two) and finally the results of the full run using the entire dataset and the full sized c4.8xlarge cluster with 19 workers and a single master. Throughout these descriptions it will become clear why we started with our RDD implementation but ended up running our DataFrame (DF) implementation on the entire data set as well. Note that we have not included multiple master nodes in the clusters as we are not focused on network resilience, where an additional worker node can take over.


## Experiments on EMR - part one
To familiarize our selves with Amazon AWS and the EMR cluster as well as getting an initial impression of the runtime behavior on a cluster we started with a cluster of relatively cheap m4.Large EC2 instances using only a small part of the data set. The first cluster consists of 10 workers and a single master.

A first run on 7200 segments of the dataset took 13 minutes, with very high CPU utilization but no problems in terms of memory. The actual computation runtime of the job is 8.1 minutes. Using regular serialization we see a total of 1715.5 MB of shuffle read/write. Notably, the executors were attached twice before job execution started. This appears to have been caused by the dynamic resource allocation setting in Spark, which is set to true by default.

Where this first run used default Java serialization we wanted to see what the impact of using [Kryo](https://github.com/EsotericSoftware/kryo) serialization instead, as this is supposed to be significantly faster and more compact compared to Java serialization. To do so, custom classes need to be registered. Running the job with kryo the actual computation took 8 minutes, with similar high memory usage and high CPU utilization. Again the total runtime of the step is 13 minutes. We do see a decrease in the amount of data shuffled. The total shuffle read/write now is 1618.5 MB. However for this amount of data the difference in runtime is marginal with the cluster and data set size used now. Based on this we decided to continue using the kryo serialization for further runs with the RDD implementation.

### Observations - startup delay
As mentioned before the actual computation times are roughly 5 minutes less than the total runtime. Upon further inspection we see a large delay between the start of a step and the actual start of computation. At this point we don't understand what causes this and initially thought it may have been caused by the dynamic allocation of executors. This turned out to be false, as de-allocation of executors is actually caused by lack of work and in this case thus the delay. Only after running many more experiments we realized the delay was caused by the way we read the input data from S3. We provide more information regarding the problematic implementation and the fix later in the section on the experiments on the full-sized cluster, which is the point in time we discovered the fix.


## Experiments on EMR - part two
After running on smaller machines we scaled up to the c4.8xLarge instances, which are the instances used in the final setup when processing the whole dataset. First experiments were run with two worker nodes to allow us to infer the runtime when processing the full data set.

Remember that we are interested in the effect of different Spark configuration settings on the runtime of our data processing application. To that extend we first used the maximizeResourceAllocation option offered by AWS which would set the Spark settings according to the used instances in the cluster. Interestingly enough this resulted in only one executor being added to the cluster, which means that the work was effectively done on only one c4.8xLarge instance, not using all its vCPU cores. The whole step took less than 10 minutes and the actual spark job computation less than 7 minutes when processing 7200 segments. To avoid only having a single executor doing all the work, moving forward we did not enable this setting again, instead we chose to specify a number of settings manually.

To explore more Spark configuration settings further experiments were run on the same cluster, using 3600 segments. Two things were changed: dynamic resource allocation and the amount of parallelism. The first setting should allocate executors based on the present workload, which seemed to be a good thing. However, when manually setting the number of executors to 18 and the number of executor cores to 4 the result slightly improved. Increasing the level of parallelism to 2 times the number of vCPUs (so from 72 to 144 in this case), following the Spark guidelines, didn't impact the computation time. We believe this is due to the relatively large available computing power compared to the size of the data to process, we keep this setting throughout the next runs. The results of these three runs are shown below.

| run | total runtime | computation time |
| --- | ------------- | ---------------- |
| 1. dynamic resource allocation enabled | 3.5 min | 1.5 min|
| 2. dynamic resource allocation disabled | 3.3 min | 1.3 min |
| 3. amount of parallelism doubled | 2.8 min | 1.3 min |


### Inferring runtime full data set
Now that we established a good basis to run with in terms of Spark settings it was time to scale up the input size. This allows us to determine how the job runtime scales and to estimate the total duration when running the full dataset. Furthermore, we could now establish what impact more data has on the setup delay that was unfortunately still present at this time. We did two runs processing 7200 segments, the first one with the same settings as the previous fastest run with 3600 segments, and a second one with half the amount of executors with each double the amount of memory and CPU cores.

| run | total runtime | computation time |
| --- | ------------- | ---------------- |
| 4. like run 3 | 5.3 min | 2.3 min|
| 5. 9 executors, 8 cores each, 9.5 GB memory| 5.4 min | 2.4 min |

As this setup uses only around 10% of the amount of worker nodes, processing roughly 5% of the total dataset, we extrapolate that running on the whole dataset with a full cluster should only take twice the amount of time (20 times the data, but 10 times more workers) which is around 11 minutes. This extrapolation proved to be invalid as the delay before the computation scaled only with the amount of data, regardless of how many worker nodes there are. As we report next, the computation time did scale by a factor of 2 for the full setup, but the delay not.

### Observations - cluster metrics
Inspecting the utilized memory for the nodes in the cluster (maximum 20GB/60GB for an individual node) and the CPU usage per node in the cluster (highest uses 74%) it is safe to say that resource allocation for the worker nodes is not the problem. The other worker node had a memory utilization of 15GB and 68% CPU, which shows some imbalance, but again cannot be the cause of the prolonged runtime.


## Experiments on EMR - final part
Thus far all clusters used were located in the Ohio region. Unfortunately we were not able to get approval to increase the number of (spot) instances of type c4.8xLarge to 20 in the Ohio region we switched to the N. Virginia region (also US-east). Where, for reasons unknown, our request for limit increase was approved. Furthermore the GDelt dataset is also located in an S3 bucket in the N. Virginia region which improves data locality.

As we have now increased the number of worker nodes the Spark configuration options needed to be scaled accordingly. We now have 171 executor instances (8 * amount of worker nodes, just like before) and the default parallelism is set to 1368 (2 * the available vCPUs). The number of cores per executor as well as the available memory per executor remains the same at 4 and 4.7Gb respectively. Furthermore we did also specify the amount of driver memory for these runs (50Gb which leaves quite some buffer on the driver node) as we thought low memory of the driver may also impact the startup delay. The results of the runs using 7200 and 36000 segments respectively are shown below, with promising computation times but daunting overall runtimes


| run | total runtime | computation time |
| --- | ------------- | ---------------- |
| 7200 segments | 2 min | 1 min|
| 36000 segments | 9 min | < 3 min |


### Startup delay - cause and fix
At this point we again confirmed that the delay was scaling linearly, also on the full cluster. It has now become critical to find the cause of it. Throughout all of our experiments up to this point we constructed a list of segments to be read by reading from the provided text file with S3 urls corresponding to segments of the GDelt dataset. We then passed a concatenation of the list to the rdd.textFile method:

```
val filepaths = Source.fromInputStream(this.getClass.getClassLoader.getResourceAsStream("gdeltv2gkg.txt"))
      .getLines
      .take(n)
      .mkString(",")

val rdd = sc.textFile(filepaths)
```

We first tried to switch to reading the data with the csv.read method (which returns a Dataframe instead of an RDD object), as this reportedly is faster than using `textFile()`. The result was disappointing as the delay remained the same. Only then we decided to substitute the list of paths with a single path containing wildcards to describe the whole dataset, which eliminated the huge delay.

```
val fullPath = "s3://gdelt-open-data/v2/gkg/*.gkg.csv"
val df = reader.csv(fullPath).as[Row]
```

We do not know the reason why the use of wildcards works well, while enumerating all paths explicitly incurs such a heavy performance delay. We incorporate this fix into both implementations for the runs on the full cluster (for the RDD implementation we just convert from the DataFrame after reading the input).

### Runs on the full dataset
During the experimentation we rewrote our DataFrame (DF) implementation to use only the SQL API in order to get the benefits from the query optimization built in to Spark. Running our updated DataFrame implementation on all available segments resulted in a total runtime of 5.5 minutes. Total computation time of jobs was around 5.2 minutes. So by using the wildcard path we could eliminate the previous delay, cutting it down to seconds, which are needed to allocate the executors and setting up the communication with the driver.

As we have been able to solve our startup delay problem for both our implementations we wanted to see what the impact is of using DFs versus RDD. Therefore we did 4 more runs on an identical cluster the following day. The resulting run times are shown in the table below.

| run | total runtime |
| --- | ------------- |
| 1. DF with Kyro | 7.3 min |
| 2. DF with Kyro | 5.8 min |
| 3. RDD with Kryo | 9 min |
| 4. DF without Kyro | 5.6 min |


### Cluster utilization
 The first thing we noticed when exploring the results is that two identical setups with the DF implementation resulted in very different runtimes. In the image below, showing the cluster CPU utilization for all four runs, we observe an idle period for the first run followed by a second (smaller) spike. We are not sure what is the cause of this, we only know no spot instances were de-allocated during the whole time the cluster was running. Potential causes could be network problems that hindered communication between executors and driver, or imbalance in the computation with some partitions being behind when others wait to be able to start a wide dependency transformation. In the case of imbalances we would still expect some CPU activity though, whereas here we see the whole cluster being idle for a short moment.


![cpu](./Group%2008/images/final_cpu.png)


Furthermore we observe that our DataFrame implementation is faster while using slightly less CPU for a shorter period and significantly less memory. During none of the runs we observe full utilization of CPU and memory. The RDD implementation has a lower maximum network usage per second and therefore does have longer network usage compared to the DF runs. This means that the DF implementation is more efficient in loading the data.

With 19 c4.8xLarge instances the total bandwidth limit is 23.75 Gigabyte/second (each instance has a 1.25 Gigabyte/second limit according to the EC2 documentation), which was almost reached in the runs of the DataFrame implementation. For this workload the network was thus not a bottleneck.

Finally the DataFrame implementation using Java serialization actually performed best, but only marginally. Since we also observed heavy fluctuation between the first 2 runs we can not draw a conclusion as to whether enabling Kryo is generally worse for our workload or if it was just this specific run.

![memory](./Group%2008/images/final_memory.png)
![network](./Group%2008/images/final_network.png)


### Conclusion
Overall we can clearly see that using DataFrames for distributed data processing is more efficient on all fronts compared to RDDs. In fact we have been able to leverage the SQL APIs to outperform our initially better RDD implementation in terms of runtime.

The fact that the DataFrame implementation is also more efficient in terms of cluster utilization is also noteworthy, as that impacts cost. We have not been able to track the costs of our cluster on AWS on the granularity of minutes, but we can see that having this cluster up and running for 58 minutes costs $15.54 in the N. Virginia region. This means that for our the cost of a single run is less then $1.6. Given the fact that there is bandwidth left in terms of memory and cpu utilization, using fewer instances or less powerful instances might provide similar results incurring less cost. Exploring the possibilities around this can be an interesting topic for another post.


#### Authors:
Veerle van der Tas

Jannes Timm
