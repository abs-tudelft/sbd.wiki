# [SBD- Lab #2] Group 34

## Mode of deployment

The spark driver process runs in the YARN __Application Master__ container when using YARN cluster manager (default manager on AWS EMR instances).
In __cluster-mode__ the AM will run on one of the cluster's worker nodes whereas in __client-mode__ it will run on the machine the application is submitted to (using ```spark-submit```).
We used __cluster-mode__ deployment as it is the preferred way for production deployments.

To function in __cluster-mode__ deployment on YARN we modified the SparkSession initialization part of the source code of our application :
```val spark = SparkSession.builder.master("local[*]").appName("GDELT Topics").getOrCreate```
to :
```val spark = SparkSession.builder.appName(options('appName)).getOrCreate```

The master is the YARN __AM__ so we need to have it automatically identified by yarn by passing ```--master yarn``` argument to ```spark-submit``` instead of setting it at runtime. In order to have the rest of the code operate on the session initialized by the __AM__ we get the application name given to ```spark-submit``` as an argument passed to our application's jar : 
```spark-submit [...] --name "gdelt-topics" [...] s3://<bucket>/ourjar.jar --app-name "gdelt-topics"```

## Resource Allocation

Two main components need resources allocated for them : the __AM__ container and the __executor__ containers. The spark __driver__ and __executors__ processes run respectivelly in YARN __AM__ and __executor__ containers which introduces an overhead that must be accounted for in the memory allocation.

### Executor

In order to get the maximum out of the worker nodes' available resources, we want to perform as many operations (i.e. tasks) in parallel / concurrently as possible. This can be done by increasing the number of executors by tuning the ```spark.dynamicallocation.minExecutors``` and ```spark.dynamicallocation.maxExecutors``` properties of `spark-default` config. 
However each executor runs in a YARN __executor__ container that causes overhead, so it is preferrable to maximize the number of cores allocated to each executor before scaling up the number of executors, using the ```spark.executor.cores``` property. Testings found online show that it is preferrable to stay within 5 cores per executor to not experience I/O throttling. 
To estimate the resources to allocate to executors we proceed as follows :
* Account for one core on the node to be used for OS and YARN daemon processes with ~1GB of memory.
* Find the best combination of number of executors *n* and executor cores *c* to have : 
    c <= 5 and n.c as close to cores_on_node - 1
* Find the maximum amount of memory *m* that can be allocated to each of the *n* executors :
    m = (memory_on_node - 1) / n
* Compute the YARN __executor__ container overhead *o* associated with an executor with memory *m* :
    o = max (384MB, m * 0.07)
* Request *m'* memory per executor where :
    m' = m - o

We can now set the ```spark-default`` configuration properties :
```
[...]
"spark.executor.cores": "n",
"spark.executor.memory": "m'",
"spark.executor.memoryOverhead": "o",
[...]
```

Statically requesting a number of executors from the __AM__ is usually done with the ```spark.executor.instances``` property or ```--num-executors``` flag for ```spark-submit```, however YARN 2.0+ no longer supports the flag (https://github.com/apache/spark/commit/16b6d18613e150c7038c613992d80a7828413e66) and the ```spark.executor.instances``` property will not have any effect if ```spark.dyanmicallocation.enabled``` is ```true``` (which it is by default on AWS EMR instances).
We can use the ```spark.dynamicallocation.minExecutors``` property to ensure a number of executors are requested, to err on the safe side we can request two thirds of *n* (rounded up) per worker node and up to *n* to avoid the having the step crash if the memory and overhead were over-estimated.
```
[...]
"spark.dynamicallocation.enabled": "true",
"spark.dynamicallocation.minExecutors": "n'",
"spark.dynamicallocation.maxExecutors": "n",
[...]
```
This can cause a slight delay in the computation if more than *n'* tasks could be launched immmediately / shortly after the application starts but most of the time will perform equally well. Dynamic allocation is preferred for clusters that have an auto-scaling policy too.

Note : with the formulas presented above we saw, by inspecting the *Spark Web UI* output for *Executors* that less than *n* executors were allocated during peak computation. We suspect this is caused by every node on the cluster also running the YARN __NodeManager__ container which gets memory allocated by YARN, reducing the amount of available memory to less than *node_memory - 1*. We found that reducing the amount of requested memory per executor by ~10% allowed for *n* executors to be allocated during peak compute. 

### Driver

The spark __driver__ process also needs resources allocated. As the size of the input increases, so will the size of the result which is transferred back to the __driver__ at the end of the applciation run. When testing with 10k segment files we found that the *serialized result* size slightly exceeded 1GB. We set the ```spark.driver.maxResultSize``` property accounting for ~1.5GB per 10k segments (~285GB of input).
When testing with a larger cluster (32 vCPU vs 8 vCPU) for the same input size (1k segment files) we found that the __AM__ ran out of memory and caused the application to crash. The __driver__ memory allocation request must grow with the number of executors running and the size of the result. Going from 5 to 9 executors we needed an extra ~1GB memory.
As the __driver__ runs in the YARN __AM__ container we need to request memory allocation to account for the overhead.
```
[...]
"spark.driver.maxResultSize": "input_size / 450 g",
"spark.driver.memory": "(n / 5 + maxResultSize) g",
"spark.driver.memoryOverhead": "max (driver_memory * 0.07, 384MB)",
[...]
```

Actions such as ```DataFrame.collect``` cause the data to be sent back to the driver which will cause memory overflow errors for large DataFrames, RDDs, etc... 
To solve this issue in the case of processing the entire dataset, we replaced our original call to ```DataFrame.collect``` with a preliminary filtering : sort the rows by descending order of *count* and retrieve the first 20  for every date. As pointed out in the feedback from Lab1 this will likely result in an unordered result collected on the driver because the partitions are not retrieved in a way that ensures the order is conserved.
Another step of sorting and taking the top 10 results for every date is done after this action before casting to a ```Dataset``` of ```DateResult``` (custom case class) and writing the output to JSON files.

### Level of Parallelism

When testing our settings for resource allocation on 32 vCPU with 10k segments input we saw little difference in the runtime from a run where only 15 executors were allocated and another where 27 were allocated.
As the default level of parallelism in __Spark__ is ```"spark.default.parallelism": "12"```, an exceeding number of executors will not perform at their full potential until the level of parallelism is increased.
Online resources recommend setting this level to 2-3 per vCPU available in the cluster. We assume this refers to the maximum number of executor cores (as other cores will not be running the *tasks*).
However when setting the level of parallelism to 2-3 per executor cores in the cluster, in a large cluster (20 c4.8xlarge instances), we had issues with the application hanging : the data processing *stage* did not spawn tens of thousands of *tasks* as expected, only a single *job*. The cluster's step was still appearing as *running*, however monitoring the cluster's CPU and Network utilization showed that the instances were indeed idling.
We did not find the cause of this unexpected behavior and proceeded with ```"spark.default.parallelism": "n"``` instead.

## Costs

We we ran the application on the entire dataset, the 21 c4.8xlarge (20 workers + 1 master) spot instances were provisioned at a cost of ~0.29$ per hour and the application successfuly completed in 8min.
AWS charges for three components for EMR clusters : 
* EC2 instances (underlying servers) : billed per second on the basis of the hourly rate which depends on the type of instance and whether they are On-Demand, Spot or Reserved instances
* EMR services (added cost for pre-configured software stack, VPC and Secuirty Groups configuration, etc...) : billed 
 per-second on the basis of the type of instances the services are deployed for (https://aws.amazon.com/emr/pricing/)
* EBS volumes (persistent storage) : billed per second per GB on the basis of the region-specific pricing (https://aws.amazon.com/ebs/pricing/)
So, accounting for ~3min of setup and the default 10GB default EBS volume attached to each EMR instance, the total cost for the application run was :
~ 11 * ((0.29 + 0.27 + 0.10 * 10 / 30 / 24) / 60 * 21 ) = 2.17$

## Possible improvements

* Register the case classes with Kryo for serialization optimization
* Identifying that to each date correspond ~100 segment files, find a way to have all segments for a given date be fetched and processed on the same instance to improve data locality and reduce shuffling
* Find a cluster configuration with less instances and/or less expensive instances to still process the dataset under 30min for a lesser cost