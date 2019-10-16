# Introduction
This report explains our findings with our spark application deployed on AWS in **Ohio region**. It processes the GDELT global knowledge graph dataset hosted on the AWS S3 bucket. The CPU and memory metrics were obtained from Ganglia, & spark history server was used for analyzing bottlenecks. We ran the Dataset because it scales well with large dataset, as we learnt from Lab 1.

# What we did ?
First, to test our code on EMR, we create a cluster of 1 master node + 2 core nodes of type **m4.large**. With really small number of segments, it was largely the initial setup and collect() overhead which takes plenty of time. Thus, the runtime show sub-linear growth with size of the input.
![Graph-1](https://i.imgur.com/5xPdDPN.png)

Beyond this point, m4.large turned out to be very slow (~9.3 minutes for 954 segments). So, we switched to a **c4.8xlarge** 
 cluster (1 master + 3 core). We also **replaced the collect() call in our scala code with a dataset.write.json()** to prevent the driver from crashing due to collecting all the output in its memory at the end of the application.

The outputs now were written by the executors directly to an S3 bucket. <br />
This was around 8 times faster than the previous cluster:
![Graph-2](https://imgur.com/nVR4Kxv.png)

The corresponding Ganglia chart for the 4 runs from the above graph:
![Graph-3](https://imgur.com/ek3Aukq.png)

At this point, it is scaling approximately linearly (the runtime increases proportionately to the number of segments), and the CPU usage pattern is similar (~30% utilization for all the cases). <br />

However, beyond this point, on increasing the number of segments to 14571, the spark application hung. The error from the Yarn resource manager logs was: <br />
**_Lost task 22.0 in stage 1.0 ExecutorLostFailure (executor 1 exited caused by one of the running tasks) Reason: Executor heartbeat timed out after X ms_** <br />
Below is the screenshot from the logs
![Graph-9](https://imgur.com/UyRREwz.png)
The memory usage on the executor which failed was as follows:
![Graph-4](https://imgur.com/pUyFsPj.png)
The spike in the executor’s memory caused it to become unresponsive. The **“spark.executor.memory”** value (as shown in the history-server) was **4.7g**. <br />

So, our next step was to increase executor memory. We set <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;**spark.executor.memory = 10g** <br />

This decreased the total number of executors to 12, but allocated 10 GB memory to each executor. This change enabled the application to complete in 6.75 mins for 14571 segments. <br />

On increasing the number of segments further, the same error (Executor heartbeat timeout) occurred again. So, in order to allocate maximum memory to the executors, we set the following configuration: <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;**_maximizeResourceAllocation = true_** <br />

This is an **EMR-only configuration property** (not supported by spark itself). This allocates **1 executor per core node**, ensuring maximum memory for the executors. Each executor was now allocated ~48 GB memory by EMR. <br /> <br />

After this, the application completed successfully for ~35,000 segments in 8.8 minutes. To speed this up, we increase the cluster size to 1 master + 5 core nodes (type C4.8xlarge). Now, the trend was as follows: <br />
![Graph-5](https://imgur.com/ghO3D8r.png)
From the graph, we can see that the entire dataset (~143k) records took **39.6 minutes**. <br />

Then, for the same spark configuration, we increased the cluster to 20 nodes (1 master + 19 core). Also, **we changed the master type to m4.large** since it does not need a lot of memory.  Now, the entire dataset took 18.25 minutes. Thus, we have the following graph for showing the time taken to process the entire dataset vs the size of our cluster.
![Graph-6](https://imgur.com/1ay0vdJ.png)
We see approximately linear improvement in performance with increase in cluster size. <br />
Below are the screenshots of CPU and memory from ganglia charts.
![Graph-7](https://imgur.com/mD9iE1n.png)
![Graph-8](https://imgur.com/npMSC42.png)

We see ~50 % CPU usage throughout the duration.

# Final learnings and configuration
1. For really small datasets, Spark on EMR does not really scale with increasing cluster size (since there is a constant overhead of initial setup and network I/O).
2. The **driver does not need high resources** if we perform distributed write (dataset.write()) instead of a collect() followed by a write.This can help reduce cluster costs.
3. The number of executors spawned should be high to gain maximum parallelization. However, **too many executors can lead to less available memory** to perform the actual transformations. 
4. We find that the default values for Spark set by EMR are already optimized for most use-cases, and we only had to set the **maximumResourceAllocation** flag. 
5. Final configuration of the cluster:

&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; _Cluster size: **19 c4.8xlarge core nodes, 1 m4.large master node**_ <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; _EMR configuration: **maximumResourceAllocation = true**_ <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; _Runtime for 143k records: **18 min 16 seconds**_ <br />

From previous lab we **proposed a performance metric** for a single execution of whole dataset. Based on our final cluster, the metric value is 1.8 Dollar hours <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; **Performance metric = (Cost in $) * (Total hours)** <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; Performance metric = (0.3 per instance * 20 total instance) * (0.3 hours) <br />
&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp; Performance metric = 1.8 $ hours <br />
_The lower is metric value, the more **performant** is the system._ <br />


