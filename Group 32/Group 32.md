# Supercomputing Lab2
#####  Group 32  &nbsp; &nbsp; Héctor Bállega Fernández  &nbsp; Ye Ye

According to the conclusion we got from the Lab1, the DataFrame solution would have a better performance than RDD solution when processing a large dataset (over 150 segments of the entire dataset).  So we directly chose the DataFrame solution to do all the experiments in Lab2.

### Before Testing the Entire Dataset
To check whether our application could scale well, we tried to run it with part of the entire dataset and the results are shown below. 

1.  1000 segments compared to 10000 segments?
(Using the same EC2 cluster configuration of a single master node and two core nodes and all of them choose`m4.large` machines on spot pricing. All the cluster configurations are the same except the number of segments to process )

| executed segments | 1000 |10000|
|--|--|--|
| average elapsed time(m)| 14 |  86  |

2. on 4 virtual cores coered to 8?
(Using  a single master node and two core nodes of `m4.large` machines  spot pricing and `m4.xlarge` machines on spot pricing. All the cluster configurations are the same except the number of the virtual cores)

| virtual cores | 4 | 8 |
|--|--|--|
| average elapsed time(m)| 14 |  6  |

Analizing the solution before testing the entire dataset we found that: 
(1) there is no error when running the code in all the experiments, although it takes a very long time when we tried to process 10000 segments (which could be improved by changing to a bigger cluster). 
(2) The hardware selection have a big impact on the performance. 

## Configurations and Results with The Entire Dataset
The code of our DataFrame solution is:
```
val spark = SparkSession  
  .builder  
  .appName("Lab 2 Application")  
  .getOrCreate()  
  
import spark.implicits._  
  
var df = spark.read  
  .format("csv")  
  .option("inferSchema", "false")  
  .option("header", "false")  
  .option("sep", "\\t")  
  .csv("s3a://gdelt-open-data/v2/gkg/*.csv")  
  
//Remove hour from date  
df = df.withColumn("_c1", regexp_extract($"_c1".cast("string"), "[0-9]{8}", 0))  
df = df.withColumn("_c1", to_date($"_c1", "yyyyMMdd"))  
//Remove numerical numbers from name column  
df = df.withColumn("_c23", regexp_replace($"_c23", "([0-9]+\\;)|(\\,[0-9]+)", ""))  
//Split the multiple values by ';'  
df = df.withColumn("_c23", explode(split($"_c23", "[;]")))  
//Filter those false positive results such us "Type ParentCategory"  
df = df.filter(!$"_c23".isin("Type ParentCategory"))  
//Create Temp View  
df.createOrReplaceTempView("GKG")  
  
val res = spark.sql("SELECT date, name, count FROM" +  
  "(SELECT gkg._c1 as date, gkg._c23 as name, COUNT(gkg._c23) as count, " +  
  "row_number() OVER (PARTITION BY gkg._c1 ORDER BY gkg._c1, COUNT(gkg._c23) DESC) as row_number" +  
  " FROM gkg " +  
  "WHERE gkg._c1 is not null AND gkg._c23 is not null " +  
  "GROUP BY gkg._c1, gkg._c23 ORDER BY gkg._c1, count DESC)" +  
  "WHERE row_number <= 10 ORDER BY date, row_number ASC")  
  
res.show()  
  
spark.stop()
``` 
We used the required configuration of 1 single master node and 20 core nodes on `c4.8xlarge` machines using a spot pricing configuration. For our experimen we  to compare several spark-submit conf tht aigins  difference. We choose 3 theory-based approaches to set the configurations: ***Tiny executors***, ***Fat executors***,  ***Balance between Fat and Tiny***. We firstly give the typical result(elapsed time and execution time)  for each configuration after repeating every experiment 3 times in this section and will explain and analyse each configuration in next section.
*(The configurations shown here without the S3 dataset path)*
 - #### Tiny executors  [one executor per core]
	 Spark Submit Configuration:
	```
	spark-submit --deploy-mode cluster --class Lab1_DataFrame --driver-memory 16G --executor-memory 1G --num-executors 720 --executor-cores 1 
   ```
   Execution result:
   
   | Elapsed time | Execution time |
   |--|--|
   | 11mins | 7.8mins |
 
 - #### Fat executors one executor per node
	  Spark Submit Configuration:
	```
	spark-submit --deploy-mode cluster --class Lab1_DataFrame --driver-memory 16G --executor-memory 42G numexecutors 20 --executor-cores 36
    ```
   Execution result:
   | lapsed time | Execution time |
   |--|--|
   | 10mins |  6.9mins 

 - #### Balance between Fat and Tiny
	Spark Submit Configuration:
	```
	spark-submit --deploy-mode cluster --class Lab1_DataFrame --driver-memory 16G --executor-memory 7G --num-executors 140 --executor-core 5
    ```
	Execution result:
   |  Elapsed time | Execution time 
   |--|--|
   | 7mins | 5.6mins 
   
   ## Comparison and Analysis

1. #### Tiny executors [one executor per core]

The first approach for our solution is similar to Spark default configuration. In this approach we assign one executor per core.

The following table illustrate the configuration parameters:

| --num-executors | --executor-cores | --executor-memory
|--|--|--|
| 720 | 1 | 1G

  The total time for the cluster to complete the step is 11 minutes. The main problem of using tiny executors is that we are not taking advantages of running multiple tasks in the same JVM. Besides, broadcast variables will be replicated once on each executor, which will lead in multiple redundant copies of the data (equal to the number of cores per node, which in our case is 36).
  
Observing the metrics obtained from Ganglia we can determine that the utilization of the CPU on average is under 11%, which is very low and indicate that the tiny executors approach does not provide a good solution.

 ![
](https://lh3.googleusercontent.com/YUHD6mJbq7d15B89sDCyq_HHxISUoEsvG-EHCLtCmYGbmgxXzexMQqBNcAuAYT1Q5XIyViqp7Svt "Tiny executors, CPU utilization.")

2. #### Fat executors [one executor per node]
With this second approach we wanted to see what happened if we use an opposite approach to the tiny executors solution. Here we have defined **fat executors**, equally to the number of total nodes in the cluster (20 in our case).  All the cores (36 cores) available in the node are assigned to that executor as well as the amount of memory (60GB).

The following table illustrate the configuration parameters:

  

| --num-executors | --executor-cores | --executor-memory
|--|--|--|
| 20 | 36 | 42G

*Note that the amount of available memory has been decreased to 42GB because the rest is for the heap overhead.*

The following image shows the CPU utilisation of the cluster:

![
](https://lh3.googleusercontent.com/mAch2Y_Z1RXni86RvpVuRfJJ9shKZGE4hwE4DLTmIpRLfmdItJIsPDFr4064q4BQgUYxjmosUKlm "Fat executors, CPU utilization.")

Using the fat executors approach, we have that on average the CPU utilization is 21%, which is a better result than using tiny executors (11%). 
Fat executors is a good approach when we are doing highly memory intensive jobs (such as a map side join of two file). But it comes with some drawbacks, HDFS throughput goes down drastically because the HDFS client has troubles with multiple concurrent threads. Moreover, fat executors might lead in excessive garbage collection delays.
Attending the recommendations of the Cloudera developer's group, 5 cores per executor keep a good HDFS throught put ratio.

![enter image description here](https://lh3.googleusercontent.com/fdMdTapBcuNHNvcvm581k2QEC4lHoFfjuvMo9V3FU_bv4W5wsVGgFQeXQl-xZHDZGuJUnre-oE44 "Fat executors, I/O throughtput.")

The image above illustrate the bad I/O throught put of the cluster running, were many nodes spends some minutes in IO operations.

3. #### Balance between Fat and Tiny

The final approach goal is to find a balance between fat and tiny executors. 

Based on a Spark study, we will use only 5 cores per executors to not hampering the performance of the cluster. 

For the configuration, we leave a core per node for Yarn daemons.
We leave one executor for the application manager ⇒ 36-1 = 35 executors.
Number of cores per node = 35/5 = 7
Number of total executors = 20 * 7 = 140 executors
GB. 
For the executor memory, we found heap overhead occupied 18% of the execution memory for each node and we leave 1GB for other operations. Then we have that:
x+0.18x = 59 where x is the total execution memory, we have that x is equal to 50. Because we have 7 executors per node, each executor should have 50GB/7 = 7GB of memory.

| --num-executors | --executor-cores | --executor-memory
|--|--|--|
| 140| 5 | 7G

With this approach we got an elapsed time of only 7 min.

The following images illustrate the CPU utilziations and I/O performance of the cluster: 

![enter image description here](https://lh3.googleusercontent.com/72S6Uss84ndQWhR8hmVKuBfcEhDU09rV1_VF3cCiUQMgsypznQBUOjnZ1sj7kAKbhCJ7aU95-Ztw "Balanced approach, CPU utilization")

As we can see for this solution the average CPU utilization is more than 60% which indicates that the cluster maximize the CPU usage when the number of cores por executors is 5.

![
](https://lh3.googleusercontent.com/j4DpPayAaR5y5JP9qxgZ16tr3gANBSevXMORyWapk8V65kPCPiCG8QGl5xsQ-1sYSvEtY5NCJOd6 "Balanced approach, I/O")

If we compare the delay time in I/O operations between the balanced and the fat approach we find that in the balanced less than half of the nodes experience a delay and that the time is much less compared with the fat one.


 ## Best Solution Based on Metrics in Lab1
 
We considered to use the elapsed time, cpu time and execution time as the metrics to measure the performance of the solutions in Lab1. But during the experiments, we chose to use cpu_user and cpu_wio to replace the cpu time as these metrics could give us more information about the utilzation of the custer. 
According to the knowledge that each executors should have less than 5 cores, we tried three more different configurations where each execution has 3, 4 or 5 cores. The basic same configurations are:
```
spark-submit --deploy-mode cluster --class Lab1_DataFrame --master yarn --driver-memory 8G 
```
And we changed the ***executor-memory***, ***num-executors*** and ***executor-cores*** parameters.

 executor-cores | executor-memory| num-executors |
|--|--|--|
| 5 | 7G | 140 |
| 4 | 6G | 160 |
| 3 | 5G | 220 |

and we got the results of elapsed time, execution time and cpu_user average utilisation as:
executor-memory  | executor-cores | cpu_user(avg)
|--|--|--|
| 7.2mins | 4.1mins | 23.4%
| 8.6mins | 5.8mins | 22.8%
| 8.9mins | 6.1mins | 22.3%

In conclusion, we found the best configuration with our code based on the metrics we chose in Lab1 is the ***Balance between Fat and Tiny***.  Because this solution could provide the best elapsed time, execution time and cpu utilization. Trying to find the best number of core per executor, we have runned multiple balanced configurations and we have found that keeping the cores per executor to 5 gives the best result for our case. If the number is too low, then we would not been using all the hardware capabilitie of our cluster and if it is too high, the application will experience some delay because of the HDFS throughput in the client.
