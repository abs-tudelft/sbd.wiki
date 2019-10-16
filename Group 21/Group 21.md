# Sparking with Spark: A guide into not losing your mind on the cluster

The aim of this blog post is to tell the world of the findings and insights we developed as we started running our [GDELT GKG data](https://www.gdeltproject.org/data.html) analysis to list the 10 most common topics on a given date. Let's start!

## Starting small
The first step was to limit the data we feed into the cluster that will process our Spark Application to output the 10 topics. The GDELT database in its entirety is over **4 TB** big and it is prudent to increment this in steps. To achieve this, we used a simple *regex* expression in our `Scala` file which reads the database of `.csv` files.

```scala
val df = spark.read.format(".csv")
      .option("sep", "\t")
      .option("dateFormat", "yyyyMMDDhhmmss")
      .schema(schema)
      .csv("s3://gdelt-open-data//v2/gkg/2015??????????.gkg.csv")
```

## Running on the cluster
Another modification that was essential was to ensure that the application runs in the cluster mode and not in local mode. After a few failed attempts, we realised the following problem in the line of code.

```scala
val spark = SparkSession.builder.appName("GDELThist").config("spark.master", "local").getOrCreate()
```
Editing this value in the line :

val spark = SparkSession.builder.appName("GDELThist").~~config("spark.master", "local")~~.getOrCreate()

ensured that the application ran on the cluster in the intended manner.

The application was initially run on a cluster containing 1 `m4.large` master and 2 `m4.large` core nodes for only 1 hour of data. The next step was to scale in three dimensions:

1. the input data,
2. the number of cores, types of machines, RAM, etc.
3. the number of nodes in the cluster.

## Scaling the input data
By altering the *regex* expression we could control the input data given to the spark application `2015??????????.gkg.csv` by specifying the number of files read. Here the `??????????` found all matching files and hence fetched data for approximately 1 year. The same logic could be used to build the data inputs sizes mentioned in [Table 1](#table1) below.

Input Data Type| Size
:-:|:-:
1 hour | 135.5 *MB*
1 day | 2.6 *GB*
10 days | 24.1 *GB*
1 month | 78.9 *GB*
1 year | 1.2 *TB*
Full data set | 4.2 *TB*

While running the cluster on a full data set we encountered a termination error because it reaches the default physical memory of the executor container which YARN uses to run tasks created from the Spark Job submitted to it. In the default case the physical memory available to these containers was 2 GB. This means that the full capacity of the node was left unused which had 60 GB of RAM for `C4.8xlarge` machines. For this we changed the cluster configuration by setting ```maximizeResourceAllocation = true``` when creating the cluster.

This has implications on the containers used by YARN to run the application, in particular:

* The number of executors is set to the number of core instances (2, 10 or 20)
* The memory (RAM) per executor is set to 53 GB (the remaining is used by the OS)
* The number of executor cores is equal to the number of *cpu-vCores* (which is 36 for `C4.8xlarge`)

The graph below shows the scaling behaviour of different input data sizes with a cluster of 2 `C4.8xlarge` worker nodes and one master.
![graph1](./Group%2021/md_images/scaling_dataset.png)
The graph shows the total execution time in seconds, but also *how much time each sub part takes on the cluster*. This was interesting to see as the start up time for YARN Resource Manager was approximately the same for each data set size. The biggest factor influencing the increasing behaviour in execution time was the **third stage (stage 2)** [denoted by the colour orange in the graph] in each particular job.  This is because this stage involved the maximum number of sequential tasks to be run out of all the stages. This stage involved the actual computation of most of transformations (`map, filter, reduce`) triggered by the `collect` action. As expected, we see the total execution time increasing as the data size increased.

## Scaling the number of cores
After seeing that the data size is a factor determining the total execution time, the next step was to scale the hardware. It was logical to assume that an increase in the number of cores per worker node would result in a faster execution time due to the assignment of more executors per worker node. The graph below shows for each data size the total execution time in seconds on a cluster with 2 worker nodes and different core sizes (scaling from  4, 8, 16 to 36 *vCores*).
![graph2](./Group%2021/md_images/scaling_numberofcores.png "Scaling of number of cores per worker node")
Because Spark runs well on large data sets, we see a notable difference in the execution time as we increased the data size. For example, for one year of data the total time was 11 minutes (= 660 seconds) with `C4.8xlarge` core nodes, whereas the time on `C4.xlarge` or `C4.2xlarge` nodes this took over an hour. Because it took more than an hour, we terminated the cluster for the latter two and we therefore, do not have an *exact* execution time for those configurations. Changing the type of machines not only changed the number of vCores but also the memory. In essence this scaling meant that the executor containers running on nodes would have different CPU and memory power. This resulted in the trend that is visible.

## Scaling the number of worker nodes
Now that we know that the cores affected the execution time considerably, we could analyse what the scaling behaviour would be when we increased the number of `C4.8xlarge` core nodes. For this, we looked at the behaviour of 2, 10 and 20 (core) workers for the given data sizes. The graph below shows that with a reasonable number of worker nodes we were able to run the cluster with the full data set.
![graph1](./Group%2021/md_images/scaling_numberofworkers.png "Scaling of worker nodes")
*(The missing entry for 2 workers for the full data set is due to visibility. It took over an hour to run and hence was terminated to save $$)*

If we want to run the cluster under an hour, we would not be able to do so with only 2 workers. As we saw before, it already takes more than an hour to process only one year.  When we scaled up the number of workers, it allowed us to run the full data set with 10 workers under 11 minutes (= 660 seconds). With 20 `C4.8xlarge` worker nodes this was even less clocking at 5.9 minutes (= 354 seconds).

We can thus see that the number of cores and the number of worker nodes affects the total execution time to process the  GDELT GKG data set. As a final result, the configuration used is as follows:

> we can process 4.2 TB of data in 5.9 minutes on a cluster with 20 worker and 1 master node of type `C4.8xlarge` for the cost of $33.39/hour ($1.59 per node per hour * 5.9/60 hours * 21 nodes).

## Optimal configuration of the cluster

Ganglia allows us to see how the nodes within the cluster behaves. For example, the graph shows that for 10 `C4.8xlarge` core nodes not all the workers were used. In fact, two of them were barely used.

![graph5](./Group%2021/md_images/resources_per_node_10nodes.png "Resources per node for 10 workers")

As we saw in the graph above from Ganglia, for 10 worker nodes the total available resources are not used which leads to unnecessary costs without much performance gain. Lowering the total worker nodes to less than 10 (to 8) showed that no worker nodes were left unused and each executor performs effectively a good number of tasks, as seen in the graphs below.

![graph6](./Group%2021/md_images/resources_per_node_8nodes.png "Resources per node for 8 workers")



Another interesting insight came from analysing the number of tasks running in parallel on a single node.

The graph below from Spark History Server shows the number of tasks running on a single node on a cluster with 10 nodes.

![graph8](./Group%2021/md_images/10nodes-tasks-per-executor.png "Resources per node")


Comparing this to the graph below which is for 8 nodes, we can see that there are more tasks that run in parallel on the cluster with 8 worker nodes. This means that the cluster with 8 nodes utilises the execution containers better with our configuration more optimally.

![graph8](./Group%2021/md_images/task_per_executor.png "Resources per node")

This further indicates that 8 worker nodes is a better configuration as compared to 10 worker nodes.

## Measuring Performance

This insight meant that we could change the configuration to optimise performance. To be consistent with our meaning of performance,  we used a performance metric defined as:

<img src="./Group%2021/md_images/performance_metric.png" alt="performance 
metric" title="performance metric"  />



Here it is assumed that the lower the execution time (min) and cost ($), the higher the derived performance value. [Table 2](#table2) below shows the calculated performance (p) for different configurations with the full data set and `C4.8xlarge` worker (and master) nodes. The calculated cost is based on the on demand pricing taken according to [Amazon Pricing List](https://aws.amazon.com/emr/pricing/).

Number of workers| Execution time | $/hour (for cluster configuration) | Performance (p)
:-:|:-:|:-:|:-:
2 | 60 min | $4.77 | 20.96
**8** | **13.1 min** | **$14.31** | **32.00**
10 | 11 min | $17.49 | 31.18
20 | 5.9 min | $33.39 | 30.45

It shows that the least optimal configuration is one with 2 workers. Albeit using 20 workers translates to a faster execution time compared to one with fewer worker nodes, this does not however, necessarily lead to a better performance metric value.  We concluded that running the cluster with 8 worker nodes results in the most optimal configuration according to our metric.

> NOTE: Our metric considers cost as the price it takes to rent / operate the cluster for on demand pricing. This is more practical than considering spot pricing and calculating the cost for only the execution time of the step on the cluster because in the long term organisations would operate longer running jobs / workloads and hence would have to pay for elongated time. This way of taking the cost metric fairly represents that situation.

We learn that for an optimal configuration a large number of worker nodes is not always as effective and can lead to unnecessary costs. In our case we need for 4.2 TB, 8 `C4.8xlarge` workers and 1 master node resulting in an execution time of 13.1 minutes for $14.31/hour ($1.59 per node per hour * 13.1/60 hour * 9 nodes).
