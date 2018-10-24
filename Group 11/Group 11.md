# ET4310 SBD Lab 2 - Group 11

This post describes the optimization of a spark application that counts the different topics talked about each day using the GDELT dataset. This is a dataset that monitors the worlds news media and collects information about it. The framework Apache Spark is used to process this huge dataset, it is a framework specially designed for big data computing. Under the hood it takes care of optimizations, fault tolerance and efficient use of hardware making it easier to process big data.

## Optimization metric

As our main metric we chose the cost of processing the entire dataset, but while keeping time as a constraint that it should be able to run within 30 minutes on 20 c4.8xlarge instances. We researched which configuration resulted in the cheapest option.

## Implementation

### Code modification

The first implementation was not optimized at all and contained an inefficient order of computation. 
In the optimized version the computation is ordered in such a way that shuffling (redistributing the dataset over different nodes) is done at the last possible stage of the computation. We first calculated everything we could before data from other nodes was needed. 
This reduced the computation time significantly.

We also tested the Kryo serialization, but runs with and without Kryo serialization resulted in the same computation time. However, we did leave the Kryo serialization in the code.

### Amazon cluster configuration

Besides optimizing the code various experiments were done by using different cluster configurations in Amazon AWS. The effect of using bigger nodes compared to more, smaller nodes was first analyzed. The result was that in a bigger cluser with smaller nodes the cpu utilization was bigger but no other improvements were found. On the contrary, the cost of using a larger cluster of smaller nodes resulted in a higher cost of processing the same dataset as a smaller cluster with bigger nodes in terms of hardware.

A similar experiment was done by keeping the bid price constant and using different instances which are optimized for different metrics (memory, processing power, storage space etc.), the results are shown in the table below.

 |  Nodes     |   Instance Type |  Duration (in s) |   Costs per segment (x 10<sup>-4</sup>) |
 |:----------:|:---------------:|:----------------:|:----------------------------:|
 |     15     |    m4.xlarge    |      273         |           1,36               |
 |     7      |    m4.2xlarge   |      283         |           1,32               |
 |     3      |   m4.4xlarge    |     277          |           1,07               |
 |     15     |   c4.xlarge     |     249          |           1,24               |
 |     7      |   c4.2xlarge    |     270          |          1,26                |
 |     3      |   c4.4xlarge    |     278          |           1,02               |
 |    15      |   r4.xlarge     |     270          |          1,35                |
 |    7       |   r4.2xlarge    |   266            |         1,33                 |
 |    3       |   r4.4xlarge    |    298           |         1,36                 |
   
  It is clear that the c4.4xlarge is the cheapest option, which is in our case the best option since this is our metric.
  
  Another way to look at the costs is that if we double the amount of nodes, we could decrease the computation time by the same factor. 
  
  | Nodes          |    Duration (in s)  |  Costs per segment (x 10<sup>-4</sup> )      |  Segments per second           | 
  |:---:|:---:|:---:|:---:|
 |   4                 |   437            |    1,43  |     41           |   
  |  8                |   298          |    1,95     |     60          | 
  |   12                   |    191           |    1,89    |     92            | 
   |   16                |    161           |    2,11   |    110           | 
  
  All runs were performed with c4.8xlarge instances.
  
  We see that the costs decrease relatively with less nodes, so it would be better to use as few nodes as possible.
  In order to parse the entire dataset in 30 minutes, we would need to parse ~78 segments per second.
  
  #### Abuse reports
  
  One executor instance type, c4.large, resulted in (false) AWS Abuse reports. The error log reported code 137, which seems to be very hard to debug but has to do with memory.
  We noticed that the executor nodes only had around 1.5 GB of available memory. We think that our grouping-to-dates stage didn't fit into the memory (one day didn't fit in one executor node) and things starting to go south.
  After using instances with more memory the errors didn't return.
  
  ### Python scripts
  
With a decent implementation of the scala code, we also thought that it would be nice to speed up the user input. This was done by various scripts to make it easier to run the implementation. The first script is the runner script: the user first has to fill in some options for the cluster. The script then asks amazon in which zone the cheapest instance is located and what current price is attached, bids slightly higher and runs the cluster. The merger script merges all the output of the different worker nodes of the final results and puts them in one json file.

## Running the entire dataset

The total execution time, which we measure ourselves, was 855 seconds. So 14 minutes and 15 seconds. The total time on AWS was 24 minutes, from provisioning to terminating the instances. But this was on 17 worker nodes as we can only have a maximum of 20 instances, with a master node, driver node and a node died. If we extrapolate to 20 executors, our execution time would be around 12 minutes.

## Conclusion

We think that c4 instances are the best for the dataset with our implementation. Since the entire dataset fits into the memory of the c4 cluster, it would be useless to pay more for memory (which is the case for m4 and r4) since it will never be used. W
e also concluded that better instances, meaning more cores and memory, are more efficient. So we would use the best c4 instance, which is c4.8xlarge.
In the second table we concluded that less nodes are cheaper per segment. So in order to have the lowest costs with the 30 minute time constraint we need 11 instances to have the cheapest configuration.

  
