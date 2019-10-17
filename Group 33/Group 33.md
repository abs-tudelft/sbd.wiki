# Optimizing big data processing with Apache Spark on EC2
*by Laura Crowley and Serge Saaybi*

This blog explores the challenges encountered when working with the open source GDELT data set to process the top 10 most frequent topics being discussed around the world.

This [assignment](https://github.com/Tclv/SBD-tudelft/blob/master/doc/manual.md#before-you-start-1) involves using multiple software to build, launch and monitor the application:
- Docker is used to build, run and package a Spark application in Scala.
- This Spark Application is stored as a JAR on an S3 bucket.
- EMR launches clusters (with YARN as manager) on AWS EC2 servers.
- Ganglia for monitoring cluster performance.

## The skew problem with the [GDELT](https://www.gdeltproject.org) data set

It is important to keep in mind the distribution of the data when designing a speedy DAG. Taking the 18th February 2015 as an example we can visualize the distribution of what topics are being discussed according to their frequency.

![](./Group%2033/pictures/Screen%20Shot%202019-10-12%20at%2011.30.33%20AM.png)

On this day, just 1% of the topics cover 25% of all the mentions.

An operation like GroupByKey arranges the data to sit on partitions according to this skew.  A single partition will hold all 1787 elements relating to "Islamic State" while 96% of the partitions will hold fewer than 10 elements.

Now, if an operation is called on this data - ".count", for example - all partitions will be waiting for the slowest partition to finish. That's something like 50,000 partitions...just *waiting* for most of the time:
- Like the partition that has to count only 9 mentions of "Darth Vader".
- Or the partition counting up 3 mentions of the "Oregan Shakespeare Festival".
- In fact, there are exactly **34,033** partitions 'counting' a single element that is on their Key.

This kind of skew typically causes the largest latency in Join operations, which are not necessary in our application, fortunately. It is important that there is only a single byKey operation on the allNames column of our data, in the entire implementation. However, we failed to achieve higher average CPU utilization  of our clusters when running this application - which is likely due to this skew. As we will show, the maximum average CPU utilization we acheived was about 65%. *This means about 35% of the time/money spent was wasted due to the **lagging tasks** on those keys such as "Islamic State" and "United States".*



## Some design choices we made...

#### RDD vs DataFrame

After comparing the performance of an RDD and DataFrame implementation from lab 1, we chose to proceed with the DataFrame implementation. This is based on the estimation that it will scale better due to the following features:
- **Catalyst** optimizer which improves execution time of data operations by translating transformations to a physical execution plan. For this we have to use the Spark SQL api of course.
- **Tungsten** optimizations which broadly focus on improving the efficiency of memory and CPU for Spark applications. A key aspect of this relates to eliminating the overhead of JVM object model and garbage collection.

We can see that, initially, all this great optimization used in the DataFrame implementation incurs some overhead. As the application scales, it looks like it will quickly become faster than the RDD.

![](./Group%2033/pictures/Screen%20Shot%202019-10-12%20at%207.49.23%20PM.png)



#### Distribution parameters

Optimizing the c4.8xlarge nodes:
- 20 nodes
- 36 vCpu
- 60 Mem(GiB)

Achieving fast results with this configuration involves balancing the size of the executors to get the benefit of running multiple tasks in same JVM AND leave enough memory overhead for OS/Hadoop daemons.
In order to optimize our code to a maximum, and ensure that all requested resources are utilized (CPU and memory), various Spark  parameters must be set. Our first approach consisted of using EMR's "maximizeResourceAllocation", however, the benefits were not as expected, and the CPU utilization was still not optimal, operating at ~50%.

 ![Test Image 1](./Group%2033/pictures/Graph_initial_c4.8.png)

 We therefore decided on setting the key parameters manually:
- spark.executor.memory
- spark.executor.cores
- spark.executor.instances
- spark.yarn.executor.memoryOverhead
- spark.default.parallelism

There are three approaches used to calculate the previously mentionned parameters:
 1. Tiny executors (One Executor per core): Having one executor per core
 2. Fat executors (One Executor per node): having one executor per node
 3. Balance between Fat (vs) Tiny- Hybrid method

After trying the first 2 solutions, and getting results similar to our first approach (55% utilization), we opted for the 3rd solution which consists of having multiple smaller executors launched inside a node: Now, if we take 4 cores per executors
* --executor-cores= 4
* --num-executors= 19x9+8=179 (ensures that the max number of executors are launched)  spark.yarn.executor.memoryOverhead=0.1x62464M=6246  *(off heap overhead from default equation is 0.1 x executor memory)*
* --executor-memory= (62464-6246)/9= 56218M/9= 6246M
* --spark.default.parallelism= spark.executor.instances x spark.executor.cores=179x4=716
 ![Test Image 1](./Group%2033/pictures/c4.8xlarge.png)

  *(We tried tuning the parameters values, however, the CPU utilization obtained at these values was the most optimal )*

 ![Test Image 1](./Group%2033/pictures/Graph2_c4.8.png)
*CPU utilization using the previously mentionned parameters*

#### Analyzing the current configuration
To this stage, the lab's requirements were met, and the whole dataset was anlayzed under 30 min, with a cost lower than 12$ (this will be detailed in the next part). However the choice of 20 c4.8xlarge instances was an arbitrary requirement from the lab, and we still needed to make sure that it provided the most optimized configuration for our app (performance and cost wise).
 1. The network bandwidth equal to 21 Gb/s consitutes an Input bottleneck (when reading the GDELT files). It reached its maximum while CPU usage is still within limits (between 60 and 70%)
 2. An instance with a smaller memory can be chosen seeing the low usage observed in our case (~35% at its peak). This can be further consolidated based on the results of our tests with the memory optimized instances within AWS: r5.xlarge, r5.2xlarge and r4.8xlarge, which had no effect on the running time of our application when compared to their counterparts from the compute optimized instances
 3. The show operation used in the first lab was replaced by an output to a file in S3 as the former increased the speed of our program  and provided a more suitable solution if we coonsider that a company would be running this application (they wouldn't have to access the log file to see the actual output)

 ![Test Image 1](./Group%2033/pictures/Capture.PNG)

 #### Additional tuning:

 ##### Switching to Kryo Serializer from Java:
 Seing the role played by serialization in a distributed application, we tried to switch from the Java serializer towards Kryo allowing us to serialize objects more quickly. This saved us approximately 18 seconds.

 --conf spark.serializer=org.apache.spark.serializer.KryoSerializer

 ##### Allocate all commissionned nodes to running Spark jobs:
 While initially runnning the application, we noticed that not all nodes were being used ~ 250  out of 716 were being used. This was due  to the default resource calculator i.e org.apache.hadoop.yarn.util.resource.DefaultResourceCalculator only using memory information for allocating containers. We had to add the below configuration when creating the EMR cluster to enable CPU scheduling and use both memory as well as the CPU:
 ```javascript
[
    {
        "Classification": "capacity-scheduler",
        "Properties": {
            "yarn.scheduler.capacity.resource-calculator": "org.apache.hadoop.yarn.util.resource.DominantResourceCalculator"
        }
    }
]
 ```
 However, the tuning done to make sure all nodes are utilized did not affect the performance of our application.
 ![Test Image 1](./Group%2033/pictures/Vcores.png)

 ##### Tuning instance types:
  1. We tried running our applications on memory optimized instances: "r5.xlarge, r5.2xlarge and r4.8xlarge" as previously mentionned, however there was no improvement in the overall run time or cost for 20 instances
 2. We could not run our code on larger and newer computer optimized instances c5.12xlarge or c5.18xlarge instances due to AWS limitations in the number of instances to be procured (we were not able to get an increase in time for this specific type of instances). However, we tried using general large purpose instances for the core: 4 and 8 m4.10xlarge instances (providing 80vCPU and 160 GB memory capacity each). We were still able to compute the final output with both the 4 and 8 instances in 22 min and 10 min respectively
 3. We tried various configurations with the c4.8xlarge instances (number of nodes), keeping in mind the runtime requirement and cost of running the application

## Cost vs Time - not always a trade off ?


Details of the combinations we experimented with our find below. Note that the m5xlarge instance is used as the master node throughout the analysis so this price does not change.

| Instance type | Nodes Used| EC2 spot price ($/hour) | EMR price ($/hour)| Master node price ($/hour)| Total Time (min)| Total cost ($)|
| ------------- |:-------------:| -----:|:-------------:| -----:|:-------------:| -----:|
| c4.8xlarge | 20 | $0.29 | $0.27 | $0.24 | 5 | $1 |
| c4.8xlarge | 10 | $0.29 | $0.27 | $0.24 | 10 | $0.94 |
| r5.xlarge| 20 | $0.042 | $0.063 | $0.24 | 30 | $1.2 |
| r5.2xlarge| 20 | $0.09 | $0.126 | $0.24 | 15 | $1.11 |
| r4.8xlarge| 20 | $0.32 | $0.27 | $0.24 | 5.6 | $1.1 |
| m4.10xlarge| 8 | $0.49 | $0.27 | $0.24 | 10 | $1.22 |
| m4.10xlarge| 4 | $0.49 | $0.27 | $0.24 | 22 | $1.05 |

A company interested in this kind of analysis is interested in two things: time and money. But contrary to what one might expect, time is *not* money in this case. See below the apparant lack of trade-off between speed and cost and the three solutions in the bottom left corner that perform well in both metric!

![Price vs Time](./Group%2033/pictures/PriceTime.png)

Based on our previous observations, we think that having 10 instances of c4.8xlarge is an adequate configuration for our application as it provides a runtime lower than 30 min while ensuring the lowest cost compared to the other combinations we tried.

#### Spot prices - low risk, high reward!
Of course, these results were collected with single price points at the time of rendering. Therefore, it is important to consider the potential variation in spot pricing for those instances which produce the best time - price tradeoff. For example, the c4.8xlarge spot price history in the US East region is displayed below, for the last 3 months. The variance in price is quite low, especially in the Ohio region, so this is a reasonably robust instance to choose. The manifold reduction in pricing is extremely valuable and the price stability is reliable also! It is recommended to place a max spot price bid of about $0.31 per hour.

![c4.8xlarge Ohio spot price history](./Group%2033/pictures/c4.8xOhio.png)

#### Ohio versus N Virginia
On a side note the GDelt dataset is stored on AWS s3 bucket in the US East region (both Ohio and N Virginia). N Virginia is a poor choice for running this application as it experiences *more fluctuation* in pricing and higher *average* pricing in general, compared to Ohio.

![c4.8xlarge N Virginia spot price history](./Group%2033/pictures/c4.8xNVirg.png)


## Next time...?

Returning to the skew problem we identified earlier in this blog and the challenge of achieving avg. CPU utilization greater than about 65%, what could we have done better? There exist a few solutions to this kind of problem which we unfortunately did not have time to successfully implement in this lab:

1. Salting the data to redistribute it evenly, as described by [this Cloudera video](https://youtu.be/WyfHUNnMutg).
2. The iterative broadcast method as developed by [KnowIt and GoDataDriven](https://youtu.be/6zg7NTw-kTQ) for an ING bank implementation.

## References
- https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html
- https://www.rea-group.com/blog/how-we-optimize-apache-spark-apps/
- http://www.mycloudplace.com/calculating-executor-memory-number-of-executors-cores-per-executor-for-a-spark-application/
- http://site.clairvoyantsoft.com/understanding-resource-allocation-configurations-spark-application/
- https://aws.amazon.com/ec2/spot/instance-advisor/
