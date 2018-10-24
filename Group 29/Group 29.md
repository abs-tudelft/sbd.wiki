# Group 29 - Optimizing our Spark application

# Introduction

After identifying the bottlenecks of our application, in order to achieve to process the entire GDelt 2 dataset (i.e. all segments) with **20 c4.8xlarge core nodes**, in under half an hour, we proceeded in four main configurations. Namely, **Code optimization**, **Increasing the level of Parallelism**, **Cluster Resource Allocation** and **Data Serialization**. Taking into consideration that our approach is based on 2 metrics for evaluation (cost and time constraints) we managed to process the entire dataset in **12 minutes using a 20 node c4.8xlarge cluster** and in **20 minutes using a 10 node c4.8xlarge cluster**.

# Code Optimization

More specifically as far as the **Code optimization** is considered, we removed the *"take() method"* after the string filtering as all of our data is moving from the executors of our cluster to the driver causing a lot of network load and we only used the *"take() method"* in the very end just to take the 10 most common discussion topics of a date. Furthermore, we tried to reduce the number of the data that is shuffled through replacing the *"rdd.groupByKey().mapValues(_.sum)"* with *"rdd.reduceByKey(_+_)"*. Also, through monitoring our application in the  YARN application manager we realized that setting *"coalesce(1,shuffle=True)"* when writing our results in a single textfile allows us to achieve a very significant boost in the time performance of the application as we increase the parallelism in the computations compared to just repartinioning our RDD in 1 partition without shuffling.

# Increasing level of parallelism
Secondly, we tried to **Increase the level of Parallelism** by setting the number of partitions 2-3 times the number of the available CPU cores in our cluster as in that way all nodes work in parallel and the procedure is accelerated. To do so, we modified the *"spark.default.parallelism"* property in *"spark-submit"* and we managed to **process 30,000 segments in 3.4 minutes** (thus we realized that our application scales well enough).

# Cluster Resources Optimal Use 
In the sequel, we tried to optimize the way that our application is using the **Cluster Resources** through configuring the *number of executors*, *memory settings of each executor* and the *number of cores* in our Spark Job. To be able to do so we followed the instructions in [1] and we highly recommend to have a look at. Therefore we configured through the spark-submit arguments: **734 executors, with 5 cores each and 7 GB of memory each** and we managed to process **30,000 segments in 3.1 minutes** and  the **whole GDelt dataset in 14 minutes**. As an alternative, we tried to set the *"Maximize Resource Allocation"* property to true when creating our cluster. This choice, apart from increasing the level of parallelism in the way we did manually above,it also enables the cluster to use the optimal number of executors and to utilize the maximum resources for them.We could say that *"Maximize Resource Allocation"* automatically sets all the parameters we manually set in this section for us, so that performance is maximized.We managed to process the whole dataset in **12 minutes** (pretty close to 14 minutes) using again **1c4.8xlarge master node and 20 c4.8xlarge nodes**.

# Data Serializarion
The last configuration that we tried was in the **Data Serialization**, where we used the **Kryo Serialization** instead of the default **Java Serialization**. However, we noticed only a slight difference in the time performance in the order of **0.2 minutes** in **30000 segments**.

# Selecting the cheapest solution

Finally. we tried to **Optimize our Metric** through using a a smaller cluster in order to reduce the cost and to identify which would be more efficient in terms of both cost and execution time. More specifically, we use a weighted penalty term **p** and we define this penalty of each cluster to be: p=0.9*cost/12dollars+0.1*time/30minutes (12 dollars and 30 minutes are the limits set by the assignment and are used for normalization purposes). After doing the calculations we found that for the 10 node cluster **p=0.128$** and for the 20 node cluster **p=0.1345$**.

Therefore, we can conclude that is would be more appropriate for a company to use a cluster of 11 c4.8xlarge cluster (including master node) that would need 20 minutes to produce results, than using a 21 node cluster despite the fact that it is faster.
...
[1]:https://databricks.com/session/top-5-mistakes-when-writing-spark-applications