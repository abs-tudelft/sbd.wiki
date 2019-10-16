## Processing the GDelt database

#### ET4310 Supercomputing for Big Data - Group 37 - Ruben Bes (4227492) & Douwe Brinkhorst (4323742)
### Overview
This blog post consists of a number of sections. We first investigate how scaling the load impacts performance, next we list a number of issues we ran into. We then then show our results with the Kryo serializer enabled, followed by a test on a cluster with the required 20 `c4.8xlarge` instances. After this we inspect Ganglia and the Spark history server when running our application on different cluster compositions. Finally, we explain what our optimized cluster composition is and what the cost is of running our application.

### Load scaling
The scaling for increasing loads was examined on a cluster with 5 `c4.xlarge` nodes. A test was ran with 2500, 5000, 10000, 20000 and 40000 segments. For each test except the first, the slowdown compared to the previous test is shown in figure 1. As the load is doubled each time, a slowdown of 1 corresponds to _O(1)_ scaling, while a slowdown of factor 2 corresponds to _O(n)_ scaling.

The overall scaling is close to _O(n)_. It is sublinear for lower segment counts (due to overhead), while it is superlinear for larger counts. We expect this to be due to suboptimal data allocation: if all data from a single day were to be processed as local as possible, linear scaling would be expected at segment counts >>100, since there is no data dependence between different days.

The steps do not all scale equally. _O(1)_ scaling was observed for reading in the list of files to load and writing the final result, up to 20000 segments. Their small task sizes caused overhead to dominate. For 40000 segments, both took 1 second longer. For most other stages, scaling tended to _O(n)_ as the number of segments increased. In some cases, a scaling of _O(n^1.1)_ was observed. For stage 1, a scaling _O(n^0.7)_ was observed starting at 10000 segments. Suprisingly, up to that point it exhibited closer to _O(n)_ scaling - while scaling closer to _O(1)_ would be expected due to overhead.

![Figure 1: load scaling](./Group%2037/images/scaling.png)
Figure 1: Load scaling

### Issues we ran into
In lab 1, we created the path string by taking the first _N_ lines from `local_index.txt`. This, of course, does not work well on AWS. Our initial approach was to iterate over the GDELT bucket until we found _N_ files, and load these. However, we later learned that this is a quite costly approach, so we instead uploaded `gdeltv2gkg.txt` to our bucket and took _N_ lines which where then used as the path. However we observed a large time gap between the end of stage 0 (taking _N_ lines from `gdeltv2gkg.txt`) and the start of step 1 (listing the leaf files and directories for the _N_ paths). For _N=50000_, this gap increased to 10 minutes and seemed to scale linearly. This meant that we would not even be able to start processing the data within the limit of 30 minutes, so we consulted the TAs on this time gap. We were recommended to use a wildcard path instead, e.g. `s3://gdelt-open-date/v2/gkg/201512*.gkg.csv` for all segments of december 2015, since Spark is able to optimize this. This reduced the time gap to around 30 seconds when processing the entire dataset, essentially taking only 2-5% of the total time.

When we attempted to process the entire dataset on a cluster consisting of 1 master en 4 core `c4.8xlarge` instances, a container was killed due to memory limits, which failed the application. We decided to increase the memory overhead for both the driver and executors, from the default value of 384 MiB to 512 MiB. We later figured out it was only the driver which suffered from a memory shortage, so we dropped the change for the executors. From that point on, we ran each step with the flag `--conf spark.driver.memoryOverhead=512`. With this flag set, the problem was not observed again.

### Kryo
Using Kyro for (de)serialization was attempted. To test its effectiveness a test was done on 5000 segments, once with Kryo and once with the default Java serializer. With the default serializer, deserialization took 10.2 seconds, with Kryo it took 11.0. Suprisingly, Kryo decreases performance. Custom classes were not pre-registered with Kryo, while this is recommended for the best performance, so that may be the cause. A large part of deserialization time is spent on initializing the serializer: the first 15 tasks out of >1200 took 4.4 seconds with Kryo and 4.0 seconds without.

### Performance on 20 `c4.8xlarge` nodes
Processing the entire GDelt dataset took 7 minutes and 32 seconds with a `m4.xlarge` as master and 20 `c4.8xlarge` core nodes, as can be seen in figure 2. This has an estimated direct cost of $1.97. Our performance metric, the converted cost, adds a 25$/hour penalty to this to punish long execution times. The converted cost is then equal to $5.11.

![Figure 2: Spark](./Group%2037/images/20C48XL_Spark.png)
Figure 2: performance on 20 `c4.8xlarge` nodes. Note that stage 1 appears incomplete due to temporarily losing the master during the run.

### Ganglia & Spark History Analysis
Once we knew that we could process the entire GDELT dataset on 20 `c4.8xlarge` nodes well within the time limit, we inspected the data Ganglia collected for several cluster compositions to identify any bottlenecks.

#### 1 master and 4 core `c4.8xlarge` nodes
Let's first take a look at the cluster with 1 master and 4 core `c4.8xlarge` nodes.
![Figure 3: Ganglia](./Group%2037/images/4C48XL_Ganglia.png)
Figure 3: Inspecting 1 master and 4 core `c4.8xlarge` nodes with Ganglia

In this figure we can see a number of interesting things. First of, the CPU is never fully utilized, peaking at 70%. This could indicate that there is a bottleneck elsewhere, or we might not need a compute optimized instance. Secondly, we see this cluster has a total of 300GB of memory at its disposal, yet utilizes at most 80% of it. Also interesting is that the cache memory fills quite gradually, showing that the segments are (partially) cached. The third panel shows the number active CPUs and the number of processes. From this panel we can conclude that the number of processes is not always maximal, indicating that the load is not maximal either. Lastly, we see the number of bytes going in and out of the cluster. For a period of nearly twenty minutes, this seems to be 4-4.5GBps (or 32-36Gbps). This is about 1-1.25GBps per instance. This indicates that this is the stage where the segments are downloaded and mapped. At the end of this period, we see that about 0.5GB/s is sent for a minute, likely indicating this is the stage where a number of reduces occur, shuffling the data around.

From these metrics in Ganglia we assume that the speed at which the segments are downloaded, put into memory and mapped take the majority of time.

![Figure 4: Spark](./Group%2037/images/4C48XL_Spark.png)
Figure 4: Inspecting the Spark History

We can also look at the logs provided by Spark, viewing them in the History Server. The most interesting part is how much time each stage takes, and figuring out why it might take a long time. As we can see, our application consists of 5 stages, where stage 1 takes the most time by far. This makes a lot of sense, as we can see that the input of this stage is 4.1TB. If we average the input over time, we find that we manage to process roughly 3.5GB per second. If we look back to figure 3, we see that this is relatively close to the number of bytes going into the cluster which, combined with the suboptimal CPU utilization, suggests that the network is the limiting factor in this case.

With an execution time of 21 minutes and 25 seconds, the direct cost amounts to $1.39, which is cheaper than 20 `c4.8xlarge`, but the longer runtime adds a hefty $8,92 in opportunity cost, bringing the converted cost to $10.31.

![Figure 5: Ganglia](./Group%2037/images/4C48XL_Ganglia_Master.png)
Figure 5: Inspecting master `c4.8xlarge` node with Ganglia

The last thing to inspect is the master node, which in this case was a powerful `c4.8xlarge` node as well. As the master node IP did not show up in the Spark Executor overview, we had a suspicion that it does not aid in the Spark process. In hindsight, this makes sense. The master is tasked with managing the other nodes and running a bunch of processes allowing us to inspect everything. As we can see in figure 5, the master node hardly utilizes its CPU, memory and network making a `c4.8xlarge` instance a gross overkill. We decided to use an `m4.xlarge` instance for the master in subsequent tests.

One interesting thing to note is that the capacity of the master node is included in the cluster overview in figure 3. This means that while 80% of the cluster memory was in use at some point, the master was hardly using any, actually indicating that the memory of the core nodes was full!

#### 20 core `c4.8xlarge` nodes
Since we had to have our solution working on a cluster consisting of 20 `c4.8xlarge` instances, we can also inspect those results.

![Figure 6: Ganglia](./Group%2037/images/20C48XL_Ganglia.png)
Figure 6: Inspecting 1 master and 4 core `c4.8xlarge` nodes with Ganglia. Please note that this image contains two runs, as one was aborted and reattempted.

As we can see, CPU utilization again peaks at 70%. This time, there are more machines so the total amount of memory is also increased so memory is definitely not an issue this time. Neither is the cluster load, as it does not go beyond 80% capacity. This again leads us to assume the network is the bottleneck. The peak network performance was 19.4GBps (160Gbps), or about 1GBps per instance.

![Figure 7: Spark](./Group%2037/images/20C48XL_Spark.png)
Figure 7: Inspecting the Spark History. Please note that stage 1 was succesfully completed, but the master somehow lost the connection, so some data is missing.

The Spark logs tell us the same thing, the majority of time goes to downloading the segments. An important thing to note is that there is some overhead, as average the input over time results in a speed of 11GB/s, or about 0.5GB/s per machine while the network traffic shown in figure 6 is quite a bit higher.

#### 10 core `c5n.4xlarge` nodes
Because it seems that network remains the bottleneck, we would like to have instances with greater network capabilities. Luckily, the fifth generation compute optimized instances have a special lineup where the network speeds are greater than that of the `c4.8xlarge` instances. We decide to test three of these `r5n` instance types as well to see if there is a way to remove or at least reduce the network bottleneck. 

![Figure 8: Ganglia](./Group%2037/images/10C5N4XL_Ganglia.png)
Figure 8: Inspecting 10 core `c5n.4xlarge` nodes with Ganglia

According to the AWS instance overview, these instances provide network speeds up to 25Gbps which is a significant improvement when compared to `c4.8xlarge` instances which provide 10Gbps. From figure 8 we can see that running the entire workload a cluster of 10 of these instances causes about 70% CPU use, 60% memory use and about 90% cluster load. In the network panel we see that a speed of 5-6GBps (or 40-48Gbps) is reached for about 14 minutes. This means that each instance reaches about 0.5GBps, which is actually much slower than expected. This would indicate that maybe the network is no longer the bottleneck. We can investigate this further by using a larger amount of instances. 

![Figure 9: Spark](./Group%2037/images/10C5N4XL_Spark.png)
Figure 9: Inspecting the Spark History

Looking at the Spark history, we again see that the majority of time is spent on stage 1 where the data is downloaded and mapped. If we average the input over time and machines, we reach about 0.48GBps per machine.

With a runtime of 15 minutes and 43 seconds, the direct cost is $1.28 and the converted cost is $7,83. The longer runtime results in a worse performance by the converted cost metric.

#### 20 core `c5n.4xlarge` nodes 
We now try to run the application on a cluster of 20 `c5n.4xlarge` nodes, to see if we can identify a bottleneck now that we believe network might no longer be the issue.

![Figure 10: Ganglia](./Group%2037/images/20C5N4XL_Ganglia.png)
Figure 10: Inspecting 20 core `c5n.4xlarge` nodes with Ganglia. The second peak corresponds to 20 instances, the first to 10.

From the overview of Ganglia in figure 10, we can easily conclude that memory should not be the limiting factor. The CPU usage remains roughly the same while the network speed pretty much doubles (as expected, we doubled the number of machines). The cluster load drops slightly to 80% on average.

![Figure 11: Spark](./Group%2037/images/20C5N4XL_Spark.png)
Figure 11: Inspecting the Spark History

From stage 1 we conclude that the speed per machine remains fairly constant at about 0.47GBps. This stage takes 7.6 minutes, which is 1.6 minutes or about 25% slower than the cluster with 20 `c4.8xlarge` instances. 

The execution time of this run is 8 minutes and 51 seconds. While still slower than 20 `c4.8xlarge` nodes, the cheaper nodes result in a direct cost of $1.42 and a converted cost of $5.11, which, coincidentally, is exactly the same as the 20 `c4.8xlarge` run. 

#### 4 core `c5n.9xlarge` nodes
Luckily, there are always more powerful machines, such as the `c5n.9xlarge` instances. These have slightly more than double the numbers of vCPUs and memory compared to `c5n.4xlarge` instances, while having a network performance of 50Gbps. Compared to `c4.8xlarge`, these have the same number of vCPUs while having about 50% more memory and five times the network performance. We first test a small cluster of 4 of these cores.

![Figure 12: Ganglia](./Group%2037/images/4C5N9XL_Ganglia.png)
Figure 12: Inspecting 4 core `c5n.9xlarge` nodes with Ganglia

Again, the CPU peaks at about 70% and memory is nowhere near fully utilized. We do, however, see that the cluster load is quite high, with the number of processes often reaching the maximum possible. 4 of these instances have roughly the same network performance as 10 `c5n.4xlarge` nodes. It would seem that the number of processes could be the limiting factor.

![Figure 13: Spark](./Group%2037/images/4C5N9XL_Spark.png)
Figure 13: Inspecting the Spark History

In the Spark history we observe that stage 1 takes the most time, and each node processes about 1.3GBps. This stage takes 13 minutes, which is 6 minutes or about 30% faster than the cluster with 4 `c4.8xlarge` instances.

With a runtime of 14 minutes and 58 seconds, this run had a direct cost of $0.88 - the cheapest so far. However, the converted cost is $7.12, which is still worse than the 20 `c4.8large` run.

#### 20 core `c5n.9xlarge` nodes
We also wanted to run our application on 20 `c5n.9xlarge` nodes to compare to the performance to `c4.8xlarge` instances, however, we tried multiple times to create a cluster with this composition but each time Amazon reported that EC2 was out of capacity for this instance type. Unfortunately, this means we have no results for this cluster, but we would expect it to be 10-20% faster than the cluster with 20 `c4.8xlarge` instances.

While we can not run tests to determine the time it takes to process the dataset, we can try to estimate the cost. We know the costs for this cluster, and if we estimate that 20 `c5n.9xlarge` are 10% faster than 20 `c4.8xlarge` instances, based on their performance for 4 cores, then we arrive at a direct cost of $1.94 and a converted cost of $4.77, which would be quite a bit cheaper than the previous best compositions. Even if it were only 5% faster, the converted cost would be $5.03 meaning it is still the cheapest solution.

#### 4 core `c5.9xlarge` nodes
To see how much the additional network capabilities and memory matter, we also run our application on 4 `c5.9xlarge` nodes. 

![Figure 16: Ganglia](./Group%2037/images/4C59XL_Ganglia.png)
Figure 16: Inspecting 4 core `c5.9xlarge` nodes with Ganglia

From figure 16 we can see that the network speed is relatively constant at 5-5.5GBps, equating to about 1.25GBps per instance. The CPU is not fully utilized but the load is quite high.

![Figure 17: Spark](./Group%2037/images/4C59XL_Spark.png)
Figure 17: Inspecting the Spark History

Stage 1 takes the longest, processing about 1GBps per instance. This step takes 16 minutes, which makes it 3 minutes or about 20% slower than the cluster with 4 `c5n.9xlarge` nodes.

While these instances were mostly tested to determine the impact of the increased network performance and memory of the `c5n.9xlarge` instances, we still calculate the costs. This run took 17 minutes and 37 seconds, resulting in a direct cost of $1.11 and a converted cost of $8.45.

#### 20 core `c5.9xlarge` nodes
To complete the testing, we also run our application on 20 `c5.9xlarge` nodes.

![Figure 18: Ganglia](./Group%2037/images/20C59XL_Ganglia.png)
Figure 18: Inspecting 20 core `c5.9xlarge` nodes with Ganglia

Here it would again seem like the network performance is the bottleneck, as neither CPU, memory nor load reach a maximum. The network performance peaks at about 22GBps, or 1.1GBps per machine. This is near the limit of 10Gbps, indicating that this is indeed the bottleneck.

![Figure 19: Spark](./Group%2037/images/20C59XL_Spark.png)
Figure 19: Inspecting the Spark History

Stage 1 takes the longest, processing about 0.7GBps per instance. This stage takes 5 minutes, which is 1 minute or 16% faster than the cluster with 20 `c4.8xlarge` instances.

With a runtime of 6 minutes and 15, this run had a direct cost of $1.91 and a converted cost of $4.52, actually making it the cheapest option if 20 `c5n.9xlarge` instances can not process the dataset within 6.5 minutes. However, if we look at both clusters with 4 instances, we would expect the `c5n` version to be faster.

#### 4 core `c5n.18xlarge` nodes
We see that the `c5n` lineup brings some improvement, so we decided to also run our application on a cluster of 4 of the most powerful instances, `c5n.18xlarge`.

![Figure 20: Ganglia](./Group%2037/images/4C5N18XL_Ganglia.png)
Figure 20: Inspecting 4 core `c5n.18xlarge` nodes with Ganglia

In figure 20, we can see network speeds of 8-9GBps, or about 2GBps per instance. This is not maximum amount, which is confirmed by looking at the cluster load, which seems to be at maximum. This could likely be solved by adding more instances.

![Figure 21: Spark](./Group%2037/images/4C5N18XL_Spark.png)
Figure 21: Inspecting the Spark History

Stage 1 takes the longest, processing about 1.8GBps per instance. This stage takes 9.5 minutes, which is 3.5 minutes or about 25% faster than the cluster with 4 `c5n.9large` instances.

This cluster composition manages to process the dataset in 11 minutes and 16 seconds, with a direct cost of $1.10 and a converted cost of only $5.80. Quite an impressive result for only 4 instances.

#### 20 core `c5n.18xlarge` nodes
We wanted to test a 20 node `c5n.18xlarge` cluster as well, but due to account limits we were unable to get 20 of these instances. We would expect this cluster to have the best performance possible, so a good guess would be that processing this dataset would take about 4 minutes. In this case, the direct cost would be $1.94 and the converted cost is $3.60 making it the cheapest option by far.

### Optimized cluster
As we can see from the previous section, the more powerful cluster compositions can process the dataset a lot faster. However, these more powerful instances have a higher cost associated with them. Because of our own cost formula, being the direct cost for the machines plus a $25 penalty per hour, faster processing clusters have a reduced converted costed. Because we only take into account the time it takes to run a step, and discard the time it takes for setting up the cluster etc, we gravitate towards the more powerful and thus expensive cluster compositions. Should all the other time be incorporated, or the penalty decreased, then a slightly less powerful cluster would be preferred. However, as it stands, we would recommend to use a cluster consisting of a `m4.xlarge` master node and 20 `c5n.18xlarge` core nodes.

Our converted cost metric (to recap, the direct cost + a $25/hour penalty for execution time) appears to encourage a large cluster that achieves a fast execution time. This is mainly limited by two factors: first, for direct cost >$25/hour, the added 25$/hour penalty will matter less. Larger clusters can have the same direct cost as smaller clusters as long as the scaling is linear, however it was already observed the scaling is worse than linear. This is only expected to worsen, since for very large clusters, since further parallelization will also increase the communcation required between nodes. Also, some parts are not parallelizable, invoking Amdahl's Law.

The test that performed best for our metric was the cluster with a `m4.xlarge` master and 20 `c5.9xlarge` core nodes. Compared to the reference cluster with a `m4.xlarge` master and 20 `c4.8xlarge` core nodes, it executed 20% faster (6 minutes  15 seconds) for 2 cents less, resulting in a converted cost of $4.52, a reduction of 12%. We expect that for this metric a further reduction is possible by using even better nodes, but this could not be tested due to the inability to launch these.
