# Supercomputing for Big Data 
## Insights in cluster optimization

By
* Melika Sajadian
* Panagiotis Arapakis
* Rob de Groot

---------------------------
### Introduction
This blogpost is written to present our findings while working through the second lab for the course [ET4310](https://studiegids.tudelft.nl/a101_displayCourse.do?course_id=45710) - Supercomputing for Big Data at the faculty [Electrical Engineering, Mathematics and Computer Science](https://www.tudelft.nl/en/eemcs/) at [TU Delft](https://www.tudelft.nl/en/).
The goal of the lab was to scale a previously-made application to analyze the entire Global Database of Events, Language and Tone 2.0 ([GDELT](https://www.gdeltproject.org/)) dataset, summarizing the top ten discussed topics for each day from the 19th of February 2015 up until the current date. 

In order to achieve the goal of this lab, a script has been written in [Scala](https://www.scala-lang.org/), which is executed through [Apache’s Spark](https://spark.apache.org/), which is run through several Amazon’s AWS clusters, making use of 9 to 20 nodes at a time. The main goal is to create a functioning application that processes the entire dataset in under 30 minutes, when this is achieved the next goal is to optimize the application to be as cheap as possible, while it still processes everything in under 30 minutes. 

For those interested: All benchmark graphs and the Scala script that we used can be found in the Appendix at the bottom of this page. We'd first like to go through the resources used, our initial results and our further optimizations based on improvements that we found out about on-the-go.

---------------------------
### Resources used

1. [Amazon S3](https://aws.amazon.com/s3/), Amazon's object based storage system which is compatible with Amazons services.
2. [Amazon EC2](https://aws.amazon.com/ec2/), Elastic Cloud Compute allowsx access to Amazon's different machines.
3. [Amazon EMR](https://aws.amazon.com/emr/), Elastig Map Reduce is a layer that allows deployment of MapReduce applications like Spark.
4. [Foxy-Proxy](https://getfoxyproxy.org/), a Google Chrome extension for VPN services.
5. [PuTTY](https://www.putty.org/), an SSH client that we used to connect to [Ganglia](http://ganglia.sourceforge.net/) services 

---------------------------
### Results

Number of nodes|Cost/Hour (€)|Time (min)| TotalCost
---------------|-------------|----------|----------
9|€ 0.60|22.8|€ 2.10
12|€ 0.60|19.5|€ 2.35
15|€ 0.60|15.5|€ 2.32
16|€ 0.60|14.8|€ 2.37
18|€ 0.60|14.9|€ 2.69
19|€ 0.60|14.7|€ 2.79
20|€ 0.60|14.5|€ 2.90


Time vs Number of Nodes|Cost vs Number of Nodes
-----------------------|-----------------------
![plot1](https://i.imgur.com/m86HMji.jpg)|![plot2](https://i.imgur.com/uEYeLCH.jpg)

Our benchmark led us to believe that 9 nodes is the optimal solution for the data analysis. If you were to look at the plot on the left, you might think *wouldn't 8 nodes still manage to work under 30 minutes?*, and we thought the same thing. However, when using only 8 nodes, the analysis wouldn't complete as there were cases of memory overload on certain cores.

This benchmark also gives insight into the effects of scaling the number of nodes, you can see that increasing the number of nodes has a big effect at lower number of nodes used, but has a decreasingly small effect when past a certain number of nodes.


CPU Usage - Cluster with 9 nodes|CPU Usage - Cluster with 20 nodes
-------------|--------------
![9nodes](https://i.imgur.com/XBHnZmX.png)|![20nodes](https://i.imgur.com/BZpp1XA.png)


The CPU usage graphs above cleary depict that the cluster with 9 nodes' CPU usage doesn't drop below 30%, whereas the cluster with 20 nodes' CPU usage drops below 20%.

---------------------------
### Further optimizations

By monitoring “Cluster Node Metric” on the Yarn interface, we observed that every time only 9 Vcores of each node is used and 27 Vcores were available. Initially, we thought this means that the cluster is not working optimally. 

So, we searched for documents on how AWS allocates memory and cores. Unfortunately, we could not find an explanation. Therefore, we tried to manually allocate memory, number of cores and executors for our spark application. The implementation is quite straight forward: when creating the steps, on spark-submit field, we specify the number of executors (x), number of cores (y), and memory (z), as follows: 

|--class <CLASS_NAME> --master yarn --num-executors x --executor-cores y --executor-memory z|
|:---|

In order to determine x, y and z, five essentially important considerations need to be taken into account before calculating x, y and z. These considerations stem from three sources; [spoddotur](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html), [Richa Kandelwal](https://www.richakhandelwal.com/tuning-your-spark-jobs/) and [Omid Vahdaty](https://medium.com/@omidvd/how-to-work-with-maximize-resource-allocation-and-spark-dynamic-allocation-aws-emr-spark-68a18a7c1f33):
1. As the spark application is using YARN as its cluster manager, some background processes are running, such as NameNode, Secondary NameNode, DataNode, JobTracker and TaskTracker. Therefore, it is essential to allocate 1 core per node to these processes. 
2. YARN ApplicationMaster which negotiates resources from the ResourceManager and monitors resource consumption needs around 1024 Mb of memory plus one executor. 
3. When using spark with YARN we should be aware that full memory requested to YARN per executor equals to  spark-executor-memory + spark.yarn.executor.memoryOverhead. This overhead is the Max(384MB, 7% of spark.executor-memory). 
4. The total memory that is available on each node for YARN Containers which will ultimately be used to allocate memory to executors is set by EMR. Therefore, the real memory storage is usually less than the nominal memory storage. For example c4.8xLarge, the nominal memory is 60 Gb, however, based on [EMR documentation](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html) , it is around 53 Gb. But, then if we check total memory on YARN UI, we see it is even less and is around 52 Gb per node. 
5. When considering number of nodes, we should exclude the master node.

Taking considerations 1, 2, 4, and 5 into account, we have 19 instances of c4.8xlarge with 35 vCores and 51 Gb per node. But still with 51 Gb per node, we get memory overload in practice, so we took 50 Gb per node. Before determining the optimized configuration, let’s take extreme configurations into account and see the issues associated with each of them:

1. For each node, we consider the highest possible number of executors which is 35 (in total 35×19 is the number of executors). So, we have 1 core per executor and memory of (50/35)×1024 – 384 ≈ 1 Gb. This is not a good strategy, because we cannot run multiple tasks in the same JVM. 
2. For each node, we consider the highest number of cores per executor, i.e. 35 cores. As such, the number of executors is 1 executor per node and (50/1)-(50/1)x0.07 ≈ 46 Gb. This is also a bad strategy because HDFS throughput has problems with running many concurrent threads and by experience executors running with more than 5 concurrent tasks may lead to poor HDFS I/O throughput.

So, the optimized solution is somewhere in between. In this second benchmark, we tried different numbers of cores per executor. It should be noted that the number of used vCores shown on YARN UI is misleading, since it shows the number of executors per node. 
Now, let’s see an example: for 5 core per executor we should have 7 executors per node and 7×19 = 133 in total. Leaving one executor for the driver, we have 132 executors. The memory is then calculated as ((50/7)-(50/7)×0.07)×1024 = 6800 Mb. It should be noted that, even with these calculations, sometimes the step fails because of memory overload. In this cases, we used trial and error around the estimated memory to get the completed step.
Table 3 shows our five experiments. So, looking at first two rows, we see indeed having more than 5 cores per executor is not optimal at all. The second row shows the optimal configuration. And the third row which is quite similar to what EMR does by default, i.e. 9 executors per node with 4 cores (but even more optimized). This configuration and the configuration after that are not also optimized, since it gets closer to extreme case number 1.


------------
### Automatic Optimizations

spark.dynamicAllocation is not enabled in Spark by default, however it is automatically enabled on [EMR clusters](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-hadoop-task-config.html) So apparently, up to now we were benefiting from this automatic optimization. EMR provides another automatic approaches for optimization: by setting the maximizeResourceAllocation to true when configuring the cluster (Edit software settings), EMR automatically does the optimization of resources: 
[
  {
    "Classification": "spark",
    "Properties": {
      "maximizeResourceAllocation": "true"
    }
  }
]
But what we experienced, is that it is not optimal at all. Since it is a configuration which is closer to extreme case number 2 in which the number of executors is 1 and based on [Richa Kandelwal](https://www.richakhandelwal.com/tuning-your-spark-jobs/), *“it can potentially waste the cluster resources as it sets the default parallelism to 2 x number of CPU cores available to YARN containers”.*

------------
### Conclusions and future improvements

There are quite some other options that we did not try. One, for example, would be changing the type of instances. Actually we had that in mind, and requested for 40 instances of m4.2xlarge, which has approximately half of the resource capacity compared to c4.8xLarge. But unfortunately we got the increased limit a few hours before the deadline. Additionally, our credits ran out so we could not test further. We also wanted to test the different configurations for 9 nodes and see if the combination of both optimized number of nodes and optimized resource configuration would work, but we could not test this as well. We also wanted to test application on the client mode. The benefit of the client mode is that we can run the driver on the master node. 
In conclusion,  the minimum number of 9 nodes was required to run the application under 30 minutes with minimum cost of 2.1 $. Also, if we are to run the application with 20 nodes, then the optimized configuration would be 7 executors per node, each having 5 cores, and 6800 Mb of memory. 

------------
### Appendix
In this section we will display all graphs from the various benchmarks that have been done for this lab. The first set of benchmarks are about cluster optimization based on the number of nodes.

### Benchmark 1
#### 9 Nodes

CPU|Memory
:-------:|:-------:
![CPU9](https://i.imgur.com/L1QlUaW.png)|![Memory9](https://i.imgur.com/rkuswBB.png)
**Load**|**Network**
![Load9](https://i.imgur.com/WXCADqE.png)|![Network9](https://i.imgur.com/0hevcuN.png)

#### 12 Nodes

CPU|Memory
:-------:|:-------:
![CPU12](https://i.imgur.com/gLnfRmg.png)|![Memory12](https://i.imgur.com/4crCAtJ.png)
**Load**|**Network**
![Load12](https://i.imgur.com/FnzFPAJ.png)|![Network12](https://i.imgur.com/TQLvFL6.png)

#### 15 Nodes

CPU|Memory
:-------:|:-------:
![CPU15](https://i.imgur.com/QXIF90P.png)|![Memory15](https://i.imgur.com/BJgeNUW.png)
**Load**|**Network**
![Load15](https://i.imgur.com/dZ3hjnG.png)|![Network15](https://i.imgur.com/8W5A5Ls.png)

#### 16 Nodes

CPU|Memory
:-------:|:-------:
![CPU16](https://i.imgur.com/Mn7hdit.png)|![Memory16](https://i.imgur.com/5lex0eN.png)
**Load**|**Network**
![Load16](https://i.imgur.com/Uv5QjWq.png)|![Network16](https://i.imgur.com/haTHZha.png)

#### 18 Nodes

CPU|Memory
:-------:|:-------:
![CPU18](https://i.imgur.com/Fun7TQ7.png)|![Memory18](https://i.imgur.com/Wz8ENGR.png)
**Load**|**Network**
![Load18](https://i.imgur.com/OUHZFou.png)|![Network18](https://i.imgur.com/VOZBr9X.png)

#### 19 Nodes

CPU|Memory
:-------:|:-------:
![CPU19](https://i.imgur.com/tf5Hjnz.png)|![Memory19](https://i.imgur.com/lV7gIk1.png)
**Load**|**Network**
![Load19](https://i.imgur.com/3g7mh37.png)|![Network19](https://i.imgur.com/oPXcmDP.png)

#### 20 Nodes

CPU|Memory
:-------:|:-------:
![CPU20](https://i.imgur.com/wNFKCg8.png)|![Memory20](https://i.imgur.com/t2S218h.png)
**Load**|**Network**
![Load20](https://i.imgur.com/fcuwIwg.png)|![Network20](https://i.imgur.com/1jI0QYN.png)


### Benchmark 2

The second set of benchmarks are done with the 20-nodes setup. Our optimizations here are based on different configurations, using the three parameters: number of executors, number of cores and memory.

#### setup 1: 94 executors, 7 cores and 9000 MB.

CPU|Memory
:-------:|:-------:
![CPU1](https://i.imgur.com/8yOeKoo.png)|![Memory1](https://i.imgur.com/HppFoHU.png)
**Load**|**Network**
![Load1](https://i.imgur.com/Zc1sHza.png)|![Network1](https://i.imgur.com/AEqYfzN.png)

#### setup 2: 110 executors, 6 cores and 7900 MB.

CPU|Memory
:-------:|:-------:
![CPU2](https://i.imgur.com/B64hv5k.png)|![Memory2](https://i.imgur.com/v4YGqeE.png)
**Load**|**Network**
![Load2](https://i.imgur.com/1YyiwVU.png)|![Network2](https://i.imgur.com/W6QnrYf.png)

#### setup 3: 132 executors, 5 cores and 6800 MB.

CPU|Memory
:-------:|:-------:
![CPU3](https://i.imgur.com/D9d0RSA.png)|![Memory3](https://i.imgur.com/08wIPAn.png)
**Load**|**Network**
![Load3](https://i.imgur.com/rp11sh4.png)|![Network3](https://i.imgur.com/YwtNtMU.png)

#### setup 4: 165 executors, 4 cores and 5290 MB.

CPU|Memory
:-------:|:-------:
![CPU4](https://i.imgur.com/C257DWj.png)|![Memory4](https://i.imgur.com/tuSs8QR.png)
**Load**|**Network**
![Load4](https://i.imgur.com/edwyCsG.png)|![Network4](https://i.imgur.com/AZ9khrO.png)

#### setup 5: 220 executors, 3 cores and 3800 MB.

CPU|Memory
:-------:|:-------:
![CPU5](https://i.imgur.com/oZ4lO4I.png)|![Memory5](https://i.imgur.com/U4mYWsG.png)
**Load**|**Network**
![Load5](https://i.imgur.com/n6MN0PM.png)|![Network5](https://i.imgur.com/t8oHQ67.png)

------------
### Code

	package RDDimplementation

	import org.apache.spark.SparkContext
	import org.apache.spark.SparkContext._
	import org.apache.spark.SparkConf
	import org.apache.spark.sql.types._
	import org.apache.spark.sql._
	import org.apache.log4j.{Level, Logger}


	object RddImplement{

 		def main(args: Array[String]) {
    
			Logger.getLogger("org.apache.spark").setLevel(Level.WARN)
			Logger.getLogger("org").setLevel(Level.FATAL)
      
			val conf = new SparkConf().setAppName("RddImplement")
			val sc = new SparkContext(conf) // If you need SparkContext object
	
			val raw_data = sc.textFile("s3n://gdelt-open-data/v2/gkg/2015021*.gkg.csv").filter(_.split("\\\t").length>23)
	
			val splitRDD = raw_data.map(_.split("\\\t",-1))
			val DateTopic = splitRDD.map(a => (a(1), a(23)))
			val rdd = DateTopic.map(a => (s"${a._1.slice(0,4)}-${a._1.slice(4,6)}-${a._1.slice(6,8)}", a._2))

			val grouped = rdd.groupByKey()
			val topics = grouped.map(x => (x._1, x._2.map(_.split(';'))))
			val topicsFiltered = topics.map(x => (x._1, x._2.flatMap(_.map(_.split(",")(0)))))
			val mapped = topicsFiltered.map(x => (x._1, x._2.map(word => (word, 1))))
			val reduced = mapped.map(x => (x._1, x._2.groupBy(_._1).mapValues(_.map(_._2).sum ).toList))
			val sorted = reduced.map(x => (x._1, x._2.filterNot(_._1 == "").filterNot(_._1.contains("ParentCategory")).sortBy(- _._2).take(10)))

			sorted.foreach(println)
			sorted.saveAsTextFile("s3://prayer14/results")
    		sc.stop
  		}

	}