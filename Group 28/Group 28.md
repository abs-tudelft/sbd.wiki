## ET4210 Lab 2 - Super computing for Big Data

<!--The task for this assignment is to process the entire GDelt dataset in under half an hour. To accomplish this the Dataframe-based implementation was chosen over the RDD as it scales better for larger datasets thanks to the underlying architecture being more efficient. This choice was based on calculations from running times from subsets of the dataset as well as information from lectures, where the result proved that the dataframe implementation would process the entire dataset faster than the RDD implementation. -->

The Dataframe-based implementation was chosen over the RDD as it scales better for larger datasets thanks to the underlying architecture being more efficient. This choice was based on calculations from running times from subsets of the dataset as well as information from lectures, where the result proved that the dataframe implementation would process the entire dataset faster than the RDD implementation.

Nineteen c4.8xlarge core nodes with one c4.8xlarge master node was used to process the entire gdelt dataset. Unfortunately at the time of running the capacity for the c5 clusters was maxed out and not usable. 

To be able to process the entire dataset in under half an hour some changes in the code from the first lab were made, which are presented in section _Improvements_ _from_ _Lab 1_.

The equation below show how to calculate the total cost for the entire cluster and the result is presented in section _Times, performance and result_.

__Total cost__ = __number of instance__ x __price / instance__ x __run time__ 


### Improvements from Lab 1
The initial code did not conform properly to the Spark idiom and most of the primary logic was updated with respect to this as Spark could not 'see' what has happening due to improper code. Using native SQL partitioning/window functions to perform rank over the groups saw a performance increase and allowed the entire dataset to be processed in just shy of 7 minutes. 

Among the differences was a removal of unnecessary number-filtering regex since the column structure was known beforehand. (data and offset into the data column) Also, all code related to filter were changed as well as using implicit programming where possible. The only parts not changed was the initial column exploding the values as well as the final grouping since it was the easiest way to correctly map the values to the proper format; regardless of overhead due to Spark losing track here the code ran very quickly. 

Another attempt to get it to perform faster was an alternative approach. Using the native partitioning function _row number_ which would partition the values based on date and topics. This would directly imply that for each partition the largest row number was the amount of times the topic was discussed which could thereafter be extracted using a custom map function. While this approach did work the performance was slightly below the initial rank implementation; perhaps due to the overhead of using custom map functions. 


### Times, performance and result
Our two implementations ran at similar speeds given the same input parameters. The primary Dataframe with rank implementation ran in a total of 416 seconds while our Dataframe with Row Number ran at 456 seconds for the entire dataset and therefore their cost was rather similar; using rank was more efficient. With a deadline of 30 minutes this ran relatively quick. The result is presented in the table below.

| Type        | Number of instance          |EC2 Price/instance (bid) ($/h)  | Running time (s)| Total cost ($)|
| ------------- |:--------------:| -----:| -----:|------:|
| c4.8xlarge     | 20 (1+19)| 0.650 | 416 |1.5|
| c4.8xlarge     | 20 (1+19)      |   0.650 | 456|1.65|

![Performance Image](https://i.imgur.com/JHcpssP.png)

Image above shows the runtime performance of the entire Dataset for the rank respectively the row number implementation. Both algorithms scaled fairly well with a larger cluster although not all were equally active. A spike at the end of the first run can be seen, very likely to be the final mapping and sorting. The maximum memory utilization was 380GB out of 1.2TB.

The resulting set was very big as files were outputted for each day in the dataset. Seen below is a table for one of the dates featuring the result for 2016-08-10 showing the top 10 values with US on the top.

|Topic        |Count           | 
| ------------- |:-------------:| 
| United States      |33980 |
| Donald Trump     | 24713     | 
| Hillary Clinton | 22344      |   
| United Kingdom | 19092    |  
| New York | 16364     |  
| Second Amendment | 13963      |  
| Rio De Janeiro | 11714      |  
| South Korea |11435      | 
| Justice Department | 10991      | 
| Associated Press | 10708      | 

### Settings
The default settings for Spark on AWS did not start and crashed due to the memory allocated being too low. Initially this was a cause of much confusion although the logs did eventually show the error as the driver having a lack of memory allocated. (Always check the logs.) Performing such a large calculation requires a lot of memory and the default configuration caused driver memory issues and had to be properly configured in order to run without crashing. While the code did run by simply setting the driver argument higher (>3G) we sought to maximize performance given the c4.8x configuration. This was done using simple math shown below relating to memory, number of nodes as well as the number of vCores and resulted in the following table [2]. 

|Parameter        |Value           | Argument
| ------------- |:-------------:|:-----:|
| Master      |Yarn | --master |
| Number of Executors     | 114    | --num-executor |
| Executor Memoryoverhead |1024     |   --conf spark.yarn.executor.memoryOverhead |
| Executor Memory | 7G|  --executor-memory |
| Driver Memoryoverhead | 5120    | --conf spark.yarn.driver.memoryOverhead |
| Driver Memory | 45G     |  --driver-memory |
| Executor Cores| 5      |  --executor-cores |
| Serializer |Kryo      | --conf spark.serializer |
| Shuffle | 1140      | --conf spark.sql.shuffle.partitions|
| Parallelism | 1140      | --conf spark.default.parallelism |

A difference is that the total memory is calculated using approximately 53 gigabytes rather than 60 due to overhead. Another key note for choosing a slightly lower core count for executors/drives is in relation to the HDFS IO which can degrade with a high core count [2]. The recommendation was a total of 6 cores with 1 leftover for overhead, which provided the basis for the other calculations. [2] Since the driver is the center of the cluster choosing a high memory count was also a good idea although it ran for lower as well. The number of executors was derived from the number of nodes as well as the number of cores. (Number of executors per node, 6, times the number of nodes). 

The parameter for parallelism (as well as for shuffle partitions) did not increase the performance and for values 2280 and 570 increased the time of execution. Default parallelism of 1140 was the number of executors times the executor cores times the recommended parallelism per core(a value of 2 was recommended). The reason that parallelism is important is it defines the default partition count and is vital for increasing the performance among several machines. 

Furthermore, changing the serializer to add support for all custom case classes was added as well [1]. It was activated by immediately registering all the case classes that were used into the Spark config to avoid unnecessary overhead when perform the large amount of serialization/deserialization as it avoids an unnecessary class pointer [1].

As memory exceeds 32G we did not compress the object pointers [1].

Our primary goal was to optimize the arguments as much as possible for the recommended cluster configuration. (Footnote: quite often the clusters resized due to it being over capacity and voided a lot of possible results which should be taken into consideration.) Ultimately the code ran fairly quick with the given settings and the input code although perhaps the shuffling at the end can cause a performance hit. The initial parameters did not work but our first iteration of parameters calculated above performed very well. 

### Optimizing performance to item ratio
In the previous report the interesting part mentioned was to improve the performance/cost per item ratio i.e. maximizing the scale at which the difficulty grows w.r.t algorithms and hardware. The remade code ran 100 samples in 20 seconds on our computer and the entire set in 7 minutes for the entire dataset. This scale is very good and from the performance graph clearly scaled fairly well with a decent-sized cluster. Also the code was fairly short and maintainable which is a core concept in improving cost as in non-supercomputer oriented tasks hardware is generally cheap while labour is expensive. 
![]()
Further improvements for the future could be to try other configuration, for instance the c5.Xxlarge could be interesting to use due it is the next generation of the Amazon EC2 Compute instance family and a much larger core count. (They were not usable due to overcapacity) The price per hour is more expensive than the c4.8xlarge although we can expect it to run equally as fast with a fewer amount of machines needed in the cluster. Running fewer machines is more energy efficient overall than running extra cheaper machines and therefore if it scales well it is a good idea.


## Refernces
1. Apache Spark,  _Tuning spark_. <https://spark.apache.org/docs/latest/tuning.html>
- Cloudera, _How to tune your Apache Spark jobs_. <https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/>