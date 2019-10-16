# Lab 2

Jim Verheijde - 4575342

Kabilan Gnanavarothayan - 4600223


## Configuration

When making the cluster we set `maximizeResourceAllocation` to true [(AWS documentation)](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html#emr-spark-maximizeresourceallocation). This ensures that the executors created by Spark scale with the machine specifications of the cluster. Otherwise Spark runs executors with only 2.7GB of memory on 60GB machines. Resulting in 20 executors per node.

The cluster for processing the whole dataset consists of 20 `c4.8xlarge` nodes, 1 for the master node and 19 for the worker nodes.

## Results

### Attempt 1

The processing took 1224 seconds so around 20 minutes.

In the image below the Spark event timeline can be seen. Note that there are  two main collect jobs for the actual computation and a final one for repartitioning it to a single node for export. 

Another notable observation is that the executors are removed during the second collect job. 
This is because AWS EMR by default sets the Spark option `spark.dynamicAllocation.enabled` to `true`. This means that Spark scales the amount of registered executors dynamically based on the workload. Therefore Spark decided to remove the workers in the second stage for some reason and brought some of them back for the final collect job.

![](https://i.imgur.com/RlskZpw.png)

*Spark execution timelime for a 20 x `c4.8xlarge` Spark cluster on the whole dataset*

Note that we didn't install Ganglia for the first run so we didn't get the machine statistics graphs for this run.

## Optimization

To optimize from the first attempt we look at the criteria from the previous lab which was: minimize the `total cost` of the cluster.

The cost of a single `c4.8xlarge` instance is $0.31/hour at the time of writing. The total cost of attempt 1 is thus: for 20 minutes we paid `20*0.307*20/60 = $2.05`.

In the following attempts we will try to improve this metric 

### Attempt 2

To see if this dynamic resource allocation has an effect on the performance we ran it again with this setting turned off. We also decided to manually configure the memory and CPU cores of the Spark executors as the `maximizeResourceAllocation` setting only allocated 30G memory to the spark executors while the machines have 60G in total.

Our custom cluster settings are now:
* `spark-defaults`
    * `spark.driver.memory: "50G"`
    * `spark.executor.memory": "50G"`
    * `spark.yarn.executor.memoryOverhead": "5G"`
    * `spark.executor.cores": "36"`
    * `spark.driver.cores": "36"`
    * `spark.executor.instances": "19"`
    * `spark.dynamicAllocation.enabled": "false"`
* `yarn-site`
    * `yarn.nodemanager.resource.memory-mb": "59000"`
    * `yarn.scheduler.maximum-allocation-mb": "59000"` 

We also decided to export the data to s3 so we can actually see the results. (See appendix)

The run took 890 seconds (15 minutes)

![](https://i.imgur.com/cKoQtLZ.png)

*CPU usage of a single worker*

![](https://i.imgur.com/PiOrOfI.png)

*Memory usage of a single worker*

![](https://i.imgur.com/accPEEz.png)

*Network usage of a single worker*

The bottleneck in this case is clearly the memory. The CPU usage hovers around 80% most of the time.
Network performance is also far from the limit of 10Gb, the maximum network speed was 850MB = 6.872Gb.

The cost for this attempt is `20*0.307*15/60 = $1.54`

This is already a big improvement over the previous one just by configuring only the cluster settings, not even the hardware itself.


### Attempt 3

During the previous attempt we discovered our code wasn't optimal yet, there was a redundant `collect()` call, hence the two peaks in the CPU graph of attempt 2 instead of one. 

We made another optimization in the code regarding the sorting of the topics. Normally we sort the topics by count descending and take the first 10 topics. This is `O(n*log(n))` as we need to sort a list. This can be optimised to be `O(n)` by simply taking the highest count 10 times consecutively (and remembering which ones were taken already).

So instead of:
```scala
val topTenEachDate = mapToList.map(d => DateAndNameCountPairs(d._1, d._2.sortBy(_.count)(Ordering[Long].reverse).take(10)))
```

We have:

```scala
val topTenEachDate = mapToList.map(d => DateAndNameCountPairs(d._1, topNBy(d._2, 10, (e: NameCountPair) => e.count)))
```

Where `topNBy` is defined as:
```scala
// Function for taking getting N largest elements
def topNBy[A, B : Ordering](xs: Iterable[A], n: Int, f: A => B): List[A] = {
  val q = new scala.collection.mutable.PriorityQueue[A]()(Ordering.by(f).reverse)
  for (x <- xs) {
    q += x
    if (q.size > n) {
      q.dequeue()
    }
  }
  q.dequeueAll.toList.reverse
}
```

Configuration wise we added some settings:
* To optimize the garbage collector we added these settings for the Spark driver and executor to use the G1 garbage collector since it is optimized for large memory [source](https://www.oracle.com/partners/campaign/g1-intro-jsp-135488.html):
    * ```spark.executor.extraJavaOptions: "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'"```
    * ```spark.driver.extraJavaOptions: "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'"```
* To prevent yarn from throwing out of memory exceptions when virtual memory is bumped up by the OS [source](https://mapr.com/blog/best-practices-yarn-resource-management/):
    * `yarn.nodemanager.vmem-check-enabled: "false"`
    * `yarn.nodemanager.pmem-check-enabled: "false"`


After running again our execution time dropped significantly to 454 seconds (8 minutes).

![](https://i.imgur.com/1EjNq0D.png)

*CPU usage of a single worker*

![](https://i.imgur.com/pdPiqLP.png)

*Memory usage of a single worker*

<!-- ![](https://i.imgur.com/LxYhkG6.png) -->
<!-- *Network usage of a single worker* -->

<!-- ![](https://i.imgur.com/BrJ3TPG.png) -->
<!-- *Spark execution timeline* -->

From the graphs there doesn't seem to be a major bottleneck. CPU hovers around 80% while memory reaches a peak usage of about 80%. This means that there can possibly be more executors on each worker.

The cost for this attempt is `20*0.307*8/60 = $0.82`

This is another major saving in costs compared to the previous attempt. Again using the same hardware we managed to optimize only through software and settings.

### Attempt 4

In this attempt we try to use a different amount of executors to increase the parrallelism, because in the previous attempt there didn't seem to be a bottleneck.

In order to know for sure if there were no bottlenecks in the previous attempt we ran the same cluster but with executors twice as small in specs but twice as many in numbers. So 38 executors with 22GB memory each.

The runtime of this attempt was 424 seconds (7 minutes)

![](https://i.imgur.com/KYOaT4l.png)

*CPU usage of a single worker*

![](https://i.imgur.com/iLovf5y.png)

*Memory usage of a single worker*

As can be seen in the graphs the CPU usage went up by about 10% throughout the run compared to the previous one. Only the memory usage didn't change much compared to the previous run.

The cost for this attempt is: 
`20*0.307*7/60 = $0.72`

This is again a slight improvement over the previous run, because the execution time was decreased with the same hardware.

### Attempt 5

To further save costs we tried to run the cluster with less nodes. The new cluster configuration is now 11 `c4.8xlarge` nodes in total with 10 worker nodes and 1 master node.

The run took 776 seconds (13 minutes) to complete.

![](https://i.imgur.com/et68IOp.png)

*CPU usage of a single worker*

![](https://i.imgur.com/qsIahPV.png)

*Memory usage of a single worker*

![](https://i.imgur.com/VnUGZRI.png)

*Spark execution timeline*

The bottleneck in this case seems to be memory towards the end of the run. 

The execution timeline has changed a lot compared to the first one. It is now only a single job that is run on all executors.

The cost for this attempt is `10*0.307*13/60 = $0.67`

Even though it took longer to complete this run that the previous atttempt the cost is still lower. This is because there are less nodes we need to pay for while the time doesn't increase too much, therefore the total cost goes down.


## Discussion

### AWS spot instances

We always ran the cluster on spot instances, which are much cheaper than on-demand instances. These spot instances are however much less reliable, since they can be captured anytime for on demand instances. This resulted in a lot of trouble getting a stable cluster running. A lot of times the cluster would be resized, resulting in a non optimal run.

For mission critical data processing it is therefore not recommended to use these spot instances, even though they are much cheaper than on-demand ones.

However if you are short on funds or it doesn't matter if your run gets canceled sometimes spot instances can save a lot of money and are therefore economically much more viable than on-demand instances.

### Custom metric

Our metric only takes into account the costs. Time is not taken into account separately this can be done by adjusting the formula to 
```a*(total costs) + b*(total time)```
However `a` and `b` are coefficients that need to be determined based on how much one cares about costs vs. time. Therefore we opted to use the simpler formula of just `total cost` because it was simpler to calculate. 

In a company setting the more advanced formula may be better suited, since time constraints can be taken into account as well.


## Conclusion

According to our metric attempt 4 was the cheapest option to run this dataset on.

While the metric may not be perfect for every situation cost is usually one of the most important metrics. Especially if you use AWS.


## Appendices

### Final config (attempt 5)

```json
[
  {
    "classification": "spark-defaults",
    "properties": {
      "spark.executor.memory": "50G",
      "spark.driver.memory": "50G",
      "spark.driver.cores": "36",
      "spark.default.parallelism": "1152",
      "spark.executor.cores": "36",
      "spark.executor.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'",
      "spark.executor.instances": "10",
      "spark.yarn.executor.memoryOverhead": "5G",
      "spark.dynamicAllocation.enabled": "false",
      "spark.driver.extraJavaOptions": "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'"
    },
    "configurations": []
  },
  {
    "classification": "yarn-site",
    "properties": {
      "yarn.nodemanager.resource.memory-mb": "59000",
      "yarn.nodemanager.pmem-check-enabled": "false",
      "yarn.scheduler.maximum-allocation-mb": "59000",
      "yarn.nodemanager.vmem-check-enabled": "false"
    },
    "configurations": []
  }
]
```

### JSON Results

The results of running the Spark program on the whole dataset

[link](https://group39-sbd.s3.us-east-2.amazonaws.com/export_dataset/part-00000-f9f6d30e-7470-459e-8b09-617939ad6ca7-c000.json)
