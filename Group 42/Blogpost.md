# ET4310 Supercomputing for Big Data - Lab 2

- Jelger Lemmers  4721462
- John Hendriks  4633873

The goal of the lab is to process the entire GDELT dataset on 10 most common topics per day.
## Performance metric

The requirement of the lab is to process the entire dataset on 20 c4.8xlarge core nodes in under 30 minutes with a cost limit of $12 using the solution of lab 1. We chose the Dataframe and Dataset solution because it became clear from lab 1 that it will be more optimal for larger datasets and fits better for our metric. Also it was much faster than the RDD implementation.

During lab 1 the metric was based on how many GB/hour could be processed and what revenue can be earned by that versus the cost. We redefine our metric of interest because we could not define a realistic revenue value for how many GB/hour is processed. We think execution time versus cost is much more interesting for this aspect, and is also more straightforward. We calculate the cost for running a cluster with the following formula:

Cost per hour (\$/hr) = number of nodes $*$ (EC2 price (\$/hr) + EMR price (\$/hr)

Cost (\$) = Execution time (hr) $*$ (number of nodes $*$ (EC2 price (\$/hr) + EMR price ($/hr))

## Mandatory configuration

In order to make the code working on the EMR platform of Amazon there were some small changes made on the code. These consisted of the following:

-   Kryo was added as a more efficient serializer.
-   In one of the dataset actions, the DROP command was used to remove one unused column and reduce the amount of processed data
-   The following path is used to access the GDELT dataset: “s3://gdelt-open-data/v2/gkg/*”

With the new code we first run small sets of the data, from several months to a year. When we increased the dataset to around 10k segments we got “Container is running beyond physical memory limits” errors. We then focussed on the container manager which is Yarn. By [1] it is explained that we can configure the right processing power and memory in order to increase the performance of the task running. By setting the configuration with spark-submit options according to the hardware we used, there were no errors and on 20 instances of c4.8xlarge the task run in 852847 ms which is approximately 14.2 minutes.

## Spark submit configuration
The submit options were done following [1] and some of [2]. For the 20 nodes of c4.8xlarge, with each node 36 vCPU and 60GiB RAM.

Following the analogy of [1] 5 executor cores per node are used. We need to leave 1 core for the OS on each node which means 35 cores divided by 5 executor cores = 7 executors. For 20 nodes the total is 20 times number of executors 7 = 140 executors total, we subtract one of them for driver node [1] which will result in 139 executors in total.

We need to divide the memory over these executors as well. One GB is left for the OS on each node leaving 59 GB per node for the executors. The amount of memory per node 59 divided by the number of executors 7 is the amount of memory each executor gets. Since there is some overhead we can only take 93% of this according to [1], hence execution memory is 59/7 * 0.93 = 7 GB (rounded down).

By [2] it is given that as a rule of thumb the driver memory should be equal to the executor memory. Setting this value in particular was necessary to avoid the error of “Container is running beyond physical memory limits”. Since we already left 1 GB to the OS and rounded down the memory for each executor we can push some extra space here by taking the memory per node 59 GB and subtract the number of executors per node 7 times the amount of memory per executor 7 = 10 GB.

Hence the spark-submit option for c4.8xlarge will be:
```
--class ExampleSpark --num-executors 139 --executor-cores 5 --executor-memory 7G --driver-memory=10G
```
In the next chapter we will also use c5.9xlarge, i3.8xlarge and r4.8xlarge instances. Each node has 36 vCPU and 72GiB RAM. We tried to use the same calculation as above but this would lead to executor memory 9G and driver memory 8G. This would decrease the performance hence the driver memory should remain to 10G, which lead to the executor memory of 7G (just like the c4 instance).

For 10 nodes of c4.8xlarge and c5.9xlarge the submit options were:
```
--class ExampleSpark --num-executors 69 --executor-cores 5 --executor-memory 7G --driver-memory=10G
```
For 5 nodes of c4.8xlarge and c5.9xlarge the submit options were:
```
--class ExampleSpark --num-executors 34 --executor-cores 5 --executor-memory 7G --driver-memory=10G
```
We also wanted to add the Kryo serializer since this could be often 10 times faster than the default serializer according to [3]. We used the flag
```--conf spark.serializer=org.apache.spark.serializer.KryoSerializer``` to set the serializer. After running with different configurations there was no improvement of execution time and the utilizations of memory and CPU were the same. The assumption is we did not set the Kryo serializer correctly and therefore could not benefit from the improvement.

## Performance tuning

**Switching instance types**
The choice for the optimal setup will be based on a reasonable tradeoff between execution time and cost. We started off with a mandatory configuration of 20 c4.8 xlarge instances. The total cost for this run is $2.81, and this is used as a starting point to find more cost effective and faster configurations, all within 30 minutes of run time as is stated in the exercise.

Our initial assumption was that increasing the CPU would gain the most performance since this was utilized the most when running the c4.8xlarge instance (by looking at the Ganglia graphs). Out of curiosity we wanted to determine whether different optimized instance types could speed up the execution time like storage optimized (i) and memory optimized (r) types. This should not be the case since the main improvement would be speeding up the CPU. The results confirmed the reasoning, and as shown in the table below, the execution time was not improved by using either of these instances.

When running the dataset on the more powerful c5.9xlarge instances the performance was greatly improved (from approximately 14.2 minutes with c4.8xlarge to 10.7 minutes with c5.9xlarge). In addition the cost was also $0.05 lower.

| Implementation          | Number of instances | Instance type | Spot price \(EC2\)/hr\* | EMR price/hr\*\* | Execution time \(ms\) | Execution time \(hr\) | Total cost |
|-------------------------|---------------------|---------------|-------------------------|------------------|------------------------|-----------------------|------------|
| Mandatory configuration | 20                  | c4\.8 xlarge  | $0\.300                 | $0\.27           | 852847                 | 0\.234                | $2\.81     |
| Storage optimized       | 20                  | i3\.8 xlarge  | $0\.749                 | $0\.27           | 750971                 | 0\.209                | $4\.26     |
| Memory optimized        | 20                  | r4\.8 xlarge  | $0\.330                 | $0\.27           | 876326                 | 0\.243                | $2\.92     |
| Compute optimized       | 20                  | c5\.9 xlarge  | $0\.501                 | $0\.27           | 644102                 | 0\.179                | $2\.76     |
| Compute optimized       | 10                  | c5\.9 xlarge  | $0\.501                 | $0\.27           | 1151873                | 0\.320                | $2\.47     |
| Compute optimized       | 5                   | c5\.9 xlarge  | $0\.501                 | $0\.27           | 1476287                | 0\.410                | $1\.58     |

\* 	Prices are based on the spot instance prices used on 13 October 2019
\** 	Prices of EMR are based on [4]

**Reducing the number of instances**

It was expected that with reducing the number of nodes in the cluster, the total cost could be reduced as nodes could be more efficiently utilized when data had to be less parallelized. Therefore the cluster size was first halved, to ten instances. This improved the cost, and increased the execution time as expected (almost linear). With 10 instances the execution time is approximately 19 minutes. When halving the number of instances again to 5 the cost could be reduced again. This run was approximately 24 minutes. It reduced the cost even more, to $1.58. Lowering the instances even more than 5 would not be within the 30 minutes limit, hence as underbound we chose 5 instances.

## Conclusion

As the most cost-efficient implementation, we recommend to run the GDELT dataset by using a cluster of 5 nodes using c5.9 xlarge instances. The cost for running this implementation is $1.58, and it takes approximately 24 minutes. According to our findings, this is the most cost-effective way while still keeping the execution time within 30 minutes.

When the tradeoff is more to the side of execution time than cost, the recommended implementation will change to the following. Using a cluster of 20 nodes using c5.9 xlarge instances. The total cost is then $2.76 and execution time is about ten minutes. Also, it must be stated that when using spot instances, this is the recommended cluster setup since the execution time is lower. A lower execution time can reduce the chance that the spot instance gets interrupted and the work is lost.

Choosing between these two extremes really depends on the budget and time of the user and since the scaling is almost linear we recommend the c5.9xlarge setup in general where the user can tweak to either get a faster runtime for more money or a slower runtime cheaper.

## References

[1] - [https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/](https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/)

[2] - [https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/](https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/)

[3] - [https://spark.apache.org/docs/latest/tuning.html](https://spark.apache.org/docs/latest/tuning.html)

[4] - [https://aws.amazon.com/emr/pricing/](https://aws.amazon.com/emr/pricing/)
