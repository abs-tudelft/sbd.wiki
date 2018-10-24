## OpenGDelt analysis using Spark on Yarn (Amazon EMR)

#### Stavrangelos Gamvrinos, Kostas Chronas 

### Introduction 
<p>In our first assignment for the course of Supercomputing for Big Data, we analyzed a small subset of the entire OpenGDelt dataset in order to figure which are the 10 most talked topics per day
using two distinct implementations (RDD & Dataframe/Dataset) in Spark. In this assignment we compared how these two implementations behave on a cluster environment, chose the one that scales better and tried to optimize it in order to run our analysis against the entire OpenGDelt dataset using Amazon's EMR service.</p>

### Implementation Choice

 <p>  In the first assignment we observed that the RDD implementation performs better than the Dataframe/Dataset implementation for a 10-segment input dataset in a single node environment. In order to compare these two in a multi-node cluster environment, we executed tests for 100, 1000 and 10.000 segments as input data and assessed the performance of our implementations based on two factors, the amount of shuffled data in each case and the execution time needed to process the given input. 

In order to execute our tests and have a better understanding of the scaling behavior of each application we decided to use the following cluster setups:</p>
 
  * 4+1 m4.large machines
  * 9+1 m4.large machines

#### Shuffle Reads/Writes comparison

<p>One way to evaluate the performance of our applications is by looking at the amount of data
that get repartitioned across the cluster's nodes. Executing our tests against 100, 1000 and
10.000 segments we got the following results:</p>

|#of segments| RDD-Shuffle reads|Dataframe/Dataset-Shuffle reads|RDD-Shuffle writes|Dataframe/Dataset-Shuffle writes|
|:-|:-|:-|:-|:-|
|100|40.6MB|96.1MB|40.6MB|64MB|
|1000|339.7MB|820.2MB|339.7MB|529.2MB|
|10000|3200MB|7035MB|3200MB|5008MB|


#### Execution Time comparison 
<p>The execution time that was needed in order to process 100, 1000
and 10.000 segments of data  using 4+1 m4.large machines can be seen in the following table.</p>

|# of segments|RDD|Dataframe/Dataset
|:-|:-|:-|
|100|1.01min|1.09min|
|1000|5.5min|6.23min|
|10000|52min|59.84min|

<p> Looking at the results of our our tests using the first cluster setup we can already observe that the RDD implementation is faster. In order to verify this observation we decided to increase our cluster's size to 9+1 m4.large nodes, rerun the tests and see if this performance difference remains the same. The results after increasing the size of our cluster can be seen below.</p>

|# of segments|RDD|Dataframe/Dataset
|:-|:-|:-|
|100|0.81min|0.90min|
|1000|2.6min|2.9min|
|10000|20min|30.9min|


<p>As can be seen in the tables that we previously presented, in both of these tests the RDD implementation outperforms the Dataframe/Dataset implementation. Therefore, this is the one that we chose to optimize in order to process the entire OpenGDelt dataset. </p>

###  OpenGDelt - Full dataset processing

<p>For the processing of the entire OpenGDelt dataset we used 19+1 c4.8xlarge machines with 36 vCPUs and 60GiB of memory each. Our first attempt to process the entire OpenGDelt dataset failed since, as we observed in YARN's logs, YARN was not allocating
enough memory to the containers. In order to address this issue, we added the following JSON configuration file which maximizes the resources allocated to each container and disables Yarn's physical and virtual memory checks:</p>

    [
	    {
	        "Classification": "spark",
		    "Properties": {
			    "maximizeResourceAllocation": "true"
	    },
	    {
		    "Classification": "yarn-site",
		    "Properties": {
			    "yarn.nodemanager.pmem-check-enabled": "false",
			    "yarn.nodemanager.vmem-check-enabled": "false"
		    }
	    }
	]


<p> These configuration properties allowed us to successfully process the entire dataset since the resources allocated to each individual container were maximized. The processing of 3.7TB of data using this configuration was completed in 19 minutes, with only 50.6GB (approximately 1.36% of the entire dataset) of data being repartitioned. 
However, as we observed, the allocation of the resources was not optimal. In particular, on average, 70% of the CPU was utilized and the memory usage peaked at approximately 0.9TB (which is quite a lot). Moreover, 1 out of the 19 worker nodes was not utilized at all.
</p>

### Configuration Optimizations

<p>  In order to properly utilize our resources, we decided to manually configure the properties which maximizeResourceAllocation automatically calculates and see if that increases the performance of our cluster.  After calculating the values for each flag based on the type of our machines, we ended up with the following JSON config file:  </p> 

	[
		{
		    "Classification": "spark-defaults",
		    "Properties": {
			    "spark.executor.cores": "5",
			    "spark.executor.memory": "8G",
			    "spark.executor.instances": "113",
			    "spark.driver.cores": "5",
			    "spark.driver.memory": "8G",
			    "spark.yarn.executor.memoryOverhead": "1024",
			    "spark.yarn.driver.memoryOverhead": "1024",
			    "spark.default.parallelism": "1130"
		    }
	    },
		{
		    "Classification": "yarn-site",
		    "Properties": {
			    "yarn.nodemanager.pmem-check-enabled": "false",
			    "yarn.nodemanager.vmem-check-enabled": "false"
		    }
		}
	]
   
   <p> Executing our RDD application with the configurations mentioned above had huge impact to its performance. In particular, the execution time decreased from 19 minutes (with automatic allocation) to 12 minutes, a decrease of approximately 35%!. Furthermore, opposed to the non-optimized execution, the computational power of every worker node was utilized.</p>
   
### Code Optimizations

<p>Apart from the configuration optimizations we also tried to modify our application in an
attempt to reduce the amount of data that are being repartitioned. That said, we attempted to change our approach and instead of using a groupByKey operation, we decided to use a reduceByKey operation in order to minimize the data that are being repartitioned.</p>
  <p>By using our new code approach we managed not only to drop our
execution time by 1 more minute but also decrease the amount of shuffled data to almost half of the initial size. In particular, our final execution time was dropped down to 11 minutes and only 26.2GB out of 3.7TB of the data were transferred over the network. The final results can be seen in the image below.</p>

![Imgur](https://imgur.com/hdPgDcU.png)

### Costs comparison
 <p>In our first assignment we mentioned that the execution time is important but the cost of executing a Job of that size should also be considered. At the time we performed the analysis on Amazon's EMR  service, the on-spot price for a single c4.8xlarge machine was 0.290$ per hour. In order to calculate the cost for each job (optimized vs non-optimized) we added a 15-minute overhead time to illustrate the total uptime of our cluster in each run. That said, the total uptime for our cluster for the non-optimized and optimized runs was 34 and 26 minutes correspondingly. Based on the cost of each node, the total number of nodes and the uptime of the cluster the calculated costs can be seen in the following image. </p>

![imgur](https://imgur.com/Vo5ZUs6.png)

One could say that the cost difference looks marginal. However, imagine running a job like that everyday for analysis reasons. It is obvious that after tens or hundreds of runs the cost gap increases linearly.

### Conclusion

<p>To summarize, estimating exactly how an application will scale in a multi-node environment is undoubtedly a challenging task, since multiple parameters affect it's final performance. In this assignment, we didn't fully optimize our application since this is a process that demands a lot
of tuning and testing. However, we got a pretty good idea of what it means to optimize a Spark application based on the nature of your dataset, the machines that you use to process them and the total cost of the cluster.</p>


