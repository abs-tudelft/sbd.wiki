# A Cost-Effective way to process the GDELT GKG data

The GDELT Global Knowledge Graph is a dataset that captures themes and emotions from news around the world and provides "an index over global society". As of the time of writing the blog, it has around 4.2 TeraBytes of data and is being updated every 15 minutes! Read more about the GDELT GKG Data [here](https://blog.gdeltproject.org/gdelt-2-0-our-global-world-in-realtime/).

In this post, we will discuss how to process the full dataset using Spark and tune your pipeline to get the most out of your hardware without having to spend large sums of money.

## Our Goal

We will be using Apache Spark as the data processing platform and AWS Elastic MapReduce(EMR) to create a cluster of nodes for data processing. We want to find the top 10 most frequent topics for each day and we will do this for the full dataset (all 4.2 TB of it!)

We set a limit for ourselves. We want to complete our implementation under 30 minutes at least on a cluster of 20  off AWS EC2's c4.8xlarge core nodes which costs about $12. In essence, we do not want to spend more than $12.

## Our Approach

### 1. Dataset API or RDD?

Even though we found the RDD approach to be faster on our local machines on a very small fraction of the data, we chose the dataset approach for the following reasons:

- The Dataset API allows for seamless integration of the inherent structure that is present in the GDELT gkg2 data-set and is therefore ripe for using the rich semantics and high level abstractions offered by the API.

- The Dataset API operates on strongly typed JVM objects which enables us budding developers to be instantly informed about wrongly typed parameters or even analysis based errors during the compilation phase instead of run time which saves time and money.

- The Dataset API uses encoders that generate custom byte-code for superior serialization and deserialization similar to that produced by Kyro.

- Finally, the Dataset API sits on top of the extremely efficient Spark SQL Engine which implements the Catalyst Optimizer to enhance the performance of groupings and aggregations.

### 2. Refinements to our implementation

We already have an implementation that correctly processes the data on a single node. You can see this implementation [here](https://drive.google.com/file/d/1kyfI5-gDBjw_G8tGweJRTg-dcpWiWoHi/view?usp=sharing). But this is not ready yet to handle terabytes of data on a cluster of machines. We make the following tweaks to reduce the memory consumption and shuffle:

- Earlier, we were performing a `groupBy` on the full set of topics for a day which would introduce a terrible amount of shuffle and could eat up all the memory of the node. We instead used a window function with which we can group topics and restrict the window size to 10 so only the topics that we are interested in are shuffled.

- While collecting the records for a given day into a list, we earlier used the `collect_set` operation which checks for duplicates(unnecessary since we know there will be no duplicates). We replaced this with `collect_list` which does not care for duplicates and should therefore be faster.

- Finally we replaced the `collect` with 'write'(parquet format) action. `Collect` is memory intensive and introduces latency since it gathers results to one node which is not necessary in our case. Saving to disk in our opinion is a more realistic action to perform on the result of processing data. In addition, Parquet can be saved very efficiently in a hdfs format (which means no shuffle!).

[This](https://drive.google.com/file/d/1v0CsN3IaQFoFu1GaYClUNXtcmpXTv8jZ/view?usp=sharing) is the code after the optimization.

### 3. Choosing the right machine for the job

In order to adequately address any potential bottlenecks of our implementation we carefully monitored the resource utilization of the cluster on ganglia as well as the scheduling of tasks on the spark history server for any anomalies on a diverse array of machines and number of instances.
<br/>
<br/>

| Type of Instance | Number of nodes | Data size       | Execution Time |
|------------------|-----------------|-----------------|----------------|
| m5.xlarge        | 2               | 1 Month of Data | 3 minutes      |
| m5.xlarge        | 4               | 1 Year of Data  | 7 minutes      |
| m5.xlarge        | 8               | 1 Year of Data  | 4.2 minutes    |
| c4.x8large       | 4               | 1 Year of Data  | 2 minutes      |
| c4.x8large       | 4               | 2 Years of Data | 6.7 minutes    |
| c4.x8large       | 9               | 2 years of Data | 5 minutes      |
| c5.18xlarge      | 2               | 1 Year of Data  | 1.9 minutes    |

- **Observations for the M5.xLarge machines:**

  - Issues Found:

    - Network usage was the biggest bottleneck.

    - CPU Utilization was poor(Avg CPU Util=40%).

- **Observations for the c4.8xLarge machines:**

  - Improvements:

    - CPU utilization was almost double.

  - Issues Found:

    - Network usage was again the biggest bottleneck.

- **Observations based on c5.18xlarge:**

  - Improvements:

    - Higher CPU utilization.

    - Lower network usage.

To summarize, the compute optimized instances (c4.8xlarge) with its superior processors, number of cores and memory clearly outperformed the general instances(m5.xlarge) by a large margin in every aspect, however the network usage was still a problem that we needed to solve.

Therefore, the c5.18xlarge with 72 cores & 144 GB memory as well as its enhanced network capabilities gave us a major reduction in network usage due to its ability to process bigger batches of data on a single node.

### 4. Tuning Spark Configuration Parameters

We decided to scale up with the c4.8xLarge and c5.18xLarge machines since we were able to get the most out of them. To squeeze out even more performance from the cluster, we decided to fine-tune the spark config parameters, viz. number of executors, cores per executor, executor memory and number of partitions.

- **In-built spark resource allocation options**

  Spark has two options to optimize resource utilization, [_Dynamic Resource Allocation_](http://spark.apache.org/docs/latest/job-scheduling.html#dynamic-resource-allocation) and [_Maximize Resource Allocation_](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html#emr-spark-maximizeresourceallocation). In this approach spark auto-configures all the important parameters for us.

| Type of Instance | Number of nodes | Maximize Resource Allocation | Dynamic Resource Allocation | Datasize         | Execution Time |
|------------------|-----------------|------------------------------|-----------------------------|------------------|----------------|
| M5.xlarge        | 4               | True                         | True                        | 1 Month of data  | 3.6 Minutes    |
| M5.xlarge        | 4               | False                        | False                       | 1 Month of data  | 3.7 Minutes    |
| C4.8xlarge       | 4               | True                         | True                        | 2 Years of  data | 7.3 Minutes    |
| C4.8xlarge       | 4               | False                        | False                       | 2 Years of data  | 7.2 Minutes    |

  The table above summarizes our experiments with Spark auto-config. We conclude that it provides little to no improvement in processing time or CPU utilization. With C4.8xlarge instances, we inface see a reduction in performance. We also see this clearly illustrated in the Ganglia dashboard below:
  ![C4_8xlarge_auto.png](./Group%2013/C4_8xlarge_auto.png)
  **Fig. 1:** *Ganglia dashboard while processing 2 years of data with and without spark auto config options*

  ![M5_xlarge_auto.png](./Group%2013/M5_xlarge_auto.png)
  **Fig. 2:** *Ganglia dashboard while processing 2 months of data with and without spark auto config options*

- **Manual Configuration**

  Since Spark's dynamic resource allocation didn't give us any valuable performance boost, we decided to take things into our own hands by messing around with the configurations ourselves. Here is what we observed based on processing a datasize of 2 years on 4 c4.8xlarge machines:

| Number of Executors | Executor Memory | Number of cores per Executor | Driver Memory | Execution Time |
|---------------------|-----------------|------------------------------|---------------|----------------|
| Default             | Default         | Default                      | 8GB           | 7 minutes      |
| 37                  | 6200MB          | 5                            | 8GB           | 7 minutes      |
| 140                 | 1591MB          | 1                            | 8GB           | 7.4 minutes    |
| 4                   | 43264MB         | 35                           | 8GB           | 10 minutes     |
| 44                  | 5GB             | 3                            | 8GB           | 7.5 minutes    |
| 20                  | 11600MB         | 6                            | 8GB           | 7 minutes      |

![Ganglia from above experiments](./Group%2013/ganglia_config_tuning.png)
**Fig. 3:** *Ganglia dashboard showing resource utilization for each of the above experiments*

**The good:** Balanced executors showed similar performance as the default spark settings. We see that having more than 5 cores per executor degrades CPU utilization.

**The bad:** Very thin executors drastically impacted memory consumption and showed higher peaks of CPU utilization but only at the very beginning during i/o operations.

**The ugly:** Very fat executors reduced the network usage and memory consumption but also impacted the CPU utilization negatively. It consequently had the largest execution time.

We learnt the following things from trying to tune Spark parameters:

- **Cores per Executor:** It is prominently advised to not exceed more than 5 cores per executor due to contentions that arise in I/O throughput which leads to under utilization of the CPU’s resources. We did observe this in our experiments as well.

- **Total number of Executors:** We allocate all but one core from each machine to the executors. We leave this out for process management that each node needs to do. Also, we assume that one of the executors will be used by YARN. So, total cores available to us:

      number_of_executors = nodes * (cores_per_node - 1) / cores_per_executor

- **Driver Memory:** If not configured manually, it allocates the default of 1G which may not be sufficient as you work on larger datasets.

- **Executor Memory:** When we allocated most of the memory from the node for the executor, it would fail due to overhead memory consumption. We wanted to see what the maximum amount of memory that can be allocation and we saw that in most cases, it was around 7% of the total allocation.

      memory_per_executor = .93 * memory_per_node/executors_per_node

### 5. To Infinity and Beyond! (A story about scaling)

At this point we decided it was time to run the full dataset on a scaled up cluster of 18 c4.8xLarge machines. We had estimated that since we were increasing the data and number of nodes by the same factor, we should be able to process the full dataset in about the same amount of time as our scaled down version. But, accounting for latency due to increased network in a 18 node cluster, we could expect it to complete in ~7 minutes.

We used a configuration as follows:

- 5 executor cores
- 139 executors
- 7970 MB of executor memory
- 8GB of driver memory

![Ganglia dashboard for full dataset on 18 c4.8xLarge
Nodes](./Group%2013/ganglia_full_data.png)
![Ganglia dashboard for full dataset on 18 c4.8xLarge
Nodes](./Group%2013/memory_c4.png)

**Fig. 4:** *Ganglia dashboard during processing the full dataset on 18 c4.8xLarge Nodes shows high network latency*

To our surprise, it completed in about 6 minutes. We observed that while our CPU utilization is not very high, the load is well balanced on all the nodes. With a spot-instance bid of $0.8 per node, it cost us around $1.32 for the run. This is well within our budget of 30 minutes and $12.

The bottleneck of the above run was the network latency due to large number of nodes in the cluster. This got us thinking, what if we use a machine with even more memory and compute while reducing the number of nodes. This could potentially reduce the execution time while keeping the cost around the same. The c5.18xLarge machine with 72vCPUs, 144GB of RAM and a superior 25 Gbps bandwidth was perfect for the job.

We first tested out this theory with 5 nodes of the c5 instance. It took about 7.4 minutes which is more than it took for the c4 run, but it cost lesser because of the reduced number of nodes. It also has much lesser network latency due to superior ethernet ports and reduced number of nodes.

![Ganglia dashboard for full dataset on 5 c5.18xLarge
Nodes](./Group%2013/memory_c5.png)

**Fig. 5:** *We can clearly see the reduction in network on the 5 C5.18xLarge machines as compared to the 18 c4 machines*

So we decided the increase the number of nodes to keep the execution time down but still keep below the cost of c4. This is where we run into problems with AWS which does not have enough c5 instances at its disposal.

![Issues with AWS](./Group%2013/aws_problems.png)
**Fig. 6:** *Issues with AWS*

**Conjecture Land:**
Let's try to extrapolate from the (limited) data that we have. If we bid the same amount as we did for 5 `c5.18xlarge` and it takes around 5-6 minutes to complete, the cost is around $0.96 which is still below the cost of 18 c4.8xLarge nodes.

| Instance Type  | Nodes  | Execution Time       |       Bid       |       Cost     |
| -------------  | -----  | --------------       |       -----     |       -----    |
| c4.8xLarge     |   18   |  5.5 minutes         |      $0.8 $/hr  |      $1.32     |
| c5.18xLarge    |   5    |  7.4 minutes         |      1.3 $/hr   |      $0.80     |
| c5.18xLarge    |   8    |??(maybe 5-6 minutes) |      1.3 $/hr   | ??maybe($0.96) |

But, because we did not actually run the experiment, we stick with our configuration of 18 `c4.18xLarge` instances as our final result, costing us around $1.32 while taking 5.5 minutes.

### 6. Conclusion

In Lab 2, our main goal was to scale up our previous implementations so that it would process the full data-set within half an hour with 20 `c4.8xlarge` nodes. Therefore, we knew we had to choose the dataset approach and improved the efficiency of our code by reducing the amount of data to be shuffled and removing unnecessarily computation.

Next, we had to choose the best machine for having the shortest run time with the cheapest cost. We see that the `c5.18xlarge` is able to process huge batches of data on a single node as well as having better networking capabilities, we find that this instance is able to greatly improve our metric as it's able to process more data with lesser nodes as well as have faster execution times both of which reduce cost.

Finally we had to tune the spark configuration parameters. We studied the behavior of our implementation with different settings and found that having a balanced executor with 5 cores per executor gave the best results. We were able to achieve a run time of approximately **6 minutes** on 18 `c4.x8large` instances on the full dataset with a total cost of **$1.32**.
