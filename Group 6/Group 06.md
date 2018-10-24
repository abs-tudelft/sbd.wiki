# SBD Lab 2 - Chia-Lun Yeh and Shikhar Dev

## Introduction

This blog post introduces the improvements and configurations we performed on the lab 1 code base, for it to be able to run on the entire GDELT database within a nominal duration of 30 minutes. It also covers our experiments with various cluster configurations in an effort to optimise speed vs cost correlation.


## Lab 1 recap and Objectives of Lab 2

In Lab 1, we developed spark applications to retrieve the top 10 topics for each day from GDELT data. Note that we only used a part of the database to run the application on our local machine.

GDELT Global Knowledge Graph (GKG) Version 2.1 of the GDELT project aims to monitor news outlets around the world and extract information from them. At the time of this report, there is roughly 3.8 TB of data available in the database. The database collects roughly 30 MB of information every 15 minutes and stores it in form of a new CSV file.

For Lab 1, we developed two spark applications - one using RDD and the other using Dataset. While both the applications were successfully able to retrieve the top 10 topics in the desired formats, we observed that RDD application was significantly faster than the Dataset application. After some investigation, we concluded that Dataset does not necessarily have to run all application faster as compared to RDD - and in fact in our use case, we concluded that RDDs would be an ideal choice to scale the application to process the entire dataset.

In Lab 2, our objective was to scale this RDD application and deploy it on AWS to be able to retrieve the top 10 topics from the entire GDELT database, available on AWS S3 servers. 


## Observations during the initial experiments

This section describes our initial experiments and the bottleneck we observed, having deployed the original RDD code on AWS servers. Even on AWS, we first experimented with smaller datasets. The table below is a summary of our experiments.

|        | # instance | instance type | memory (GiB) | # vCPU | 956 files | 21456 files |
| ------ | ---------- | ------------- | ------------ | ------ | --------- | ----------- |
| Master | 1          | c4.xlarge     | 7.5          | 4      | 2.2 min   | 20 min      |
| Core   | 15         | c4.2xlarge    | 225          | 120    |           |             |

We observed that in line with our previous estimates, the program followed roughly linear growth rate as we increased the number of segments being processed. This indicates a justifiable growth rate to scale to the entire dataset. 
However, on running the application for the entire dataset, we encountered “**OutOfMemoeryError**” on Java heap space. The error persisted even when the instance type was changed to c4.8xlarge node, which has 60 GiB of memory. This problem signals that the JVM is running out of memory either on the driver or the executor. 


## Spark Configuration on AWS EMR

Based on our investigation, we concluded that we would be able to address the OutOfMemoeryError by setting the maximizeResourceAllocation field. By setting this field, we can configure executors to utilize the maximum resources possible on each node in a cluster. The maximum compute and memory resources available for an executor on an instance in the core instance group is calculated, and the corresponding spark-default setting is updated based on this information.

With this configuration in place, we were able to process the entire dataset in 25 minutes. Runtimes on different cluster configurations are discussed in the next section.


## Cluster Configurations
| Config ID                        | C1              | C2              | C3              | C4              | C5               | C6               |
| -------------------------------- | --------------- | --------------- | --------------- | --------------- | ---------------- | ---------------- |
| Master Node                      | 1 M4 . XLarge   | 1 C4 . 8XLarge  | 1 C5 . 4XLarge  | 1 M4 . XLarge   | 1 M4 . XLarge    | 1 M4 . XLarge    |
| Worker Node                      | 15 M4 . 4XLarge | 19 C4 . 8XLarge | 19 C5 . 9XLarge | 19 C5 . 4xLarge | 9 C5 . 18XLarge  | 25 C5 . 2XLarge  |
| Runtime (Minutes)                | 25.17           | 13.73           | 14.57           | 13.85           | Did not Complete | Did not Complete |
| EC2 Cost (Hourly Cost) (USD)     | 12.2            | 31.82           | 29.41           | 13.12           | 27.74            | 10.15            |
| Associated EMR charges (USD)     | 0.96            | 5.4             | 5.3             | 5.19            | 2.49             | 2.68             |
| Total hourly cost (USD)          | 13.16           | 37.22           | 34.71           | 18.31           | 30.23            | 12.83            |
| Actual Operation Cost for 3.7 TB | 5.52            | 8.52            | 8.43            | 4.23            | NA               | NA               |

This table summarises our experiments on cluster configuration. On the first run in which the RDD application successfully processed the entire GDELT database, cluster combination was chosen arbitrarily (C1 in the above table). Investigating Apache Ganglia revealed the following.

1. The master node was an overkill and the CPU utilization was very low. This makes sense, since master nodes are only used for scheduling and pipelining operations, and actual processing is not performed on the master node. 
2. Memory capacity of the worker node could be reduced further, since the usage was less than 60% even at peak utility.

Based on these observations, we shifted our focus on using compute-optimized worker nodes since memory was not a bottleneck. On the master node, after a few more experiments, we concluded that a general ode is sufficient, and is in fact more effective as a master node.

From C2 to C3, we experimented on the newer generation of the compute-optimized instances, which are said to be more powerful. However, the result didn’t reflect that.
For C4, we wanted to see if smaller worker nodes would behave differently. We expect to see a doubled running time but got a similar runtime.  It is unclear why this is the case, we observed that the network IO speed is similar but the second stage (where the aggregation of the (data, word) pairs are done) ran 2 times faster than C3.
We also wanted to evaluate the performance of configurations with similar total memory and the number of cores, but with varying spreads - e.g. C4 vs C5 vs C6. 
We tried running the application twice on C5. But on both instances, the operation failed due to loss of tasks. 
As for C6, the individual nodes in had too little memory to handle the memory requirement of the application.and this lead to failure in running the application.
Based on our experiments and observations thus far, we recommend using C4 for this application. C4 is an optimum cluster configuration, both in terms of cost, as well as runtime.


## Application modifications

We spent significant effort brainstorming for optimizations to minimize shuffle requirements in the application even further. However, we could not think of any improvement, and decided to focus configuring Kryo library in order to optimize data serialization. 
By default, Spark serializes objects using Java’s ObjectOutputStream framework, but the Kryo library is proposed to be significantly faster and more compact than Java serialization. However, our experiments revealed that the use of Kryo did not deliver any significant speed upgrade.


## Some Conclusions

From all the graphs and execution time we gather from the experiments, we have 2 interesting conclusions:

1. The network throughput between Amazon EMR and Amazon S3 (where the data is located) is arguably the most important factor to the execution time of our application. However, the  throughput is unknown beforehand and unstable. It is unclear whether network throughput depends on the number of instances, the instance types, or both, and how it depends on them. We also observed that consecutive runs on the same cluster can have different throughput.
2. The processing time of the first stage (reading in the data and extracting relevant information) depends on the network. However, the processing time of the second stage is somehow arbitrary in our case. We don't observe reduced processing time when more vCPUs are dedicated. 


## Current Bottlenecks and Possible Improvements

It should be noted that there are infinitesimally more modifications possible in the spark configuration to tune the performance even further. However, through this lab, we have largely focused on scaling our application code itself, and finding the best cluster combination to run our application. 

With this in mind, below are some improvements which we could incorporate going forward. 

1. Investigate methods to assign tasks that process the files of the same date to the same node. If a node can access and process the data in a unit of date, it can do all the aggregation within itself. This can minimize shuffling.
2. We compared network bandwidth mainly on the cluster level but we had a preliminary observation that each node in a cluster can have very different throughput. This is worth looking into although it’s quite possible that there’s nothing we can do about it.
3. Dive into Yarn configuration to see if we can better optimize the resource for the tasks.
4. As the dataset increases, the amount of data being shuffled would increase. This makes us believe that the Kryo library is still worth investigating.
5. Write a script to automate all the tests instead of manually launching, monitoring, and terminating each cluster.

Like most big data applications, we observed that the biggest speed bottleneck was in IO and the data transaction itself. However, addressing this entails a separate research effort in itself, and is beyond the scope of this lab. 


