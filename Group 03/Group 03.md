# Crunching the whole GDELT dataset in 5 minutes for a bit more than a dollar

## Introduction

Apache Spark is a distributed cluster-computer framework 
that makes use of the map-reduce 
paradigm. With Apache Spark one can utilize the power of numerous machines in
a network to compute data metrics from large data sets. 
As Apache Spark is a relative new framework (2014), it does not always come up
by itself with the most optimized execution plan based on the code written and/or 
the cluster it is running on. 
You can often tweak your code or spark's configuration
to have a more optimized execution plan. Especially since your code works on 
a network where the optimization has to come from a delicate balance between
the number of machines, their RAM, I/O speed, and processor power. 
In this blog post we will first optimize our code as far as possible
and see how the two different APIs (RDD and Dataframes) compare 
on an AWS EMR cluster. Our code will use the GDELT dataset and calculate 
for each date the top 10 most mentioned topics.

## Improve code

### RDD based

#### Making it easy for the master

The master of the cluster has the important task of distributing the work
to all of its workers. This off course has to be done in the most efficient 
way, and small mistakes here can be a serious bottleneck to the application.
That's why it is important to make correct use of the Spark API to let 
that deal with the difficulties in distributing the work and collecting 
the results. 

First when making the RDD this is best done in one go and not 
separately for each file and than merging the resulting RDDs.
This can be done using 
the method `textFile` from the spark context. The way to provide multiple files
to `textFile` is making use of a **glob pattern** (not to be confused with 
regular expressions). This way you can pass the pattern of multiple files
to Spark and let Spark figure out the best way to distribute the data across the nodes. 
You don't have to provide it with a list of all the paths.

Second, when writing back the results, do not make use of the method `collect`. 
This will unnecessarily collect all the results into the master and can
overload the master with too much data. Best way to do it, is by using the
method `saveAsTextFile` which will write the results to multiple files in the 
folder specified in that method. This way there are no unneeded bottlenecks
when the files are written.

#### Reduce the amount of shuffles

Spark's wide dependencies can cause a shuffle resulting in data being transported
over the network. As I/O is often very slow, we want to reduce the amount of 
shuffles as most as possible. 

For this specific task we can reduce the amount of shuffles to only one. 
We can do that by 
only shuffling the data when we group the result by the correct date. 
After this `groupByKey`, all our data is in the correct worker, and we only 
need to sort the topics by the best 10. 

So, the execution plan looks roughly as follows: First remove all unneeded
information in narrow dependencies, than shuffle to put all the data in correct
worked based on the date, and than sort for the top 10 and create a
string with all that information.

#### Improve the sorting

One of our functions contains now a very compute intensive process that is 
actually not needed. This is the sorting done right after the shuffling. 
We only need the top 10 of the list, but we still are sorting the whole list.
We can get rid of this **O(n log n)** to something that almost scales linearly.

To do this, we make use of a PriorityQueue to sort the elements, but are only 
retrieving 10 elements from this PriorityQueue.
This way we reduced the time complexity from 
**O(n log n)** to **O(n + 10 log n) = O(n)**. The building of the PriorityQueue costs 
**O(n)**
and then we retrieve an element ten times **O(log n)**. 

This code for the sorting was inspired from __[this StackOverflow answer](https://stackoverflow.com/a/45443751/8477066)__.

### Dataframe based

#### Serialization

Serialization is one of the most important factors to take into consideration when
executing distributed big data applications. Slower serializers are often known to 
have an adverse impact of the performance of an application that is extremely network 
intensive or requires storage and retrieval of large bytes of data.

By default Spark uses the Java Serialization, which is quite slow and leads to large 
serialized formats of classes. We overcame this by implementing _Kryo Serialization_.
We did this by overriding the Spark serializer in `SparkContext`, and setting the 
`spark.serializer` to `org.apache.spark.serializer.KryoSerializer`. Additionally, 
we registered the Kryo classes we were using in our implementation using the 
`registerKryoClasses` method of `SparkContext`.

## Effect of more machines, cores and data

To get the best results, we first wanted to assure ourselves that one of 
our implementations (RDD or Dataframe) is the best of the two. So we performed
some tests to see how well these implementations scale.

### More machines

First we tested the effect of the amount of machines on the runtime.

![](https://i.imgur.com/V0V77Mp.png)

We can see that the runtime does not decrease with linear behavior with the runtime. 
You would expect the runtime to decrease linearly, but the overhead
of distributing the data and collecting the results shows to be significantly 
if you have a lot of machines.

We also see that at first the Dataframe implementation looked faster, but
in the end the RDD was more efficient.

### More cores

By the rule of thumb, more cores in a machine equals more tasks being distributed among 
all available cores and executors on those cores. We decided to test how increasing the 
number of cores had an effect on the overall run time of the application, and consequently, 
how the costs of running an application scaled accordingly. We performed the test on the 
effect of having additional cores by keeping the number of segments, and the class of 
machines fixed and tabulated the results.

The parameters to run this test were:

Number of Segments: 2875 (using the glob pattern **201604\***)

Class of Machines: m4

| Machine Type  | Number of vCores |
| ------------- | ------------- |
| m4.large | 4 |
| m4.xlarge  | 8 |
| m4.2xlarge | 16 |
| m4.4xlarge | 32 |

![](https://i.imgur.com/OeGekIy.png)

We can see that the runtime improves linearly when we use increase the number of 
virtual cores from 4 to 8, reducing the execution time by almost half for the same 
number of segments. However, on adding more cores, with the fixed amount of segments, 
the difference in execution time decreases as the overhead involved in data distribution 
and collection increases with the increase in the number of cores.

From the graph we also notice that our RDD implementation performs slightly better 
than our Dataframe Implementation

### More data



#### Comparing RDD and Dataframe

For the increasing amount of data, we expect the runtime to increase linearly.
Despite the shuffle operation becoming more compute intensive with more data, 
we expect the sorting to become the biggest important bottleneck.

![](https://i.imgur.com/HuDdh0J.png)

As we expect, the runtime increased linearly with the runtime. We also see
that for a dataframe there is a higher constant in the derived 
runtime formula compared to the RDD 
(Dataframe: 18.46; RDD: 0.60). 
This is because the SQL optimization needs some time for the 
Dataframe implementation.
Despite that, the Dataframe implementation is not better than the RDD 
when there is more data. The linear behavior also suggest this will not 
improve with even more data, as the slope of the Dataframe is higher
than the slope of the RDD (Dataframe: 0.121; RDD: 0.113).

#### Running on the big machines

To prepare for running the code on all data, we tested the code for a smaller
numer of machines on part of the data with the big machines we plan to use
for all the data. 
(We used c5.9xlarge, as c4.8xlarge were less available 
(we got oversubscribed errors)) 
As previous tests already indicated our RDD implementation is faster 
than the Dataframe implementation, so this test was only run with RDD.

![](https://i.imgur.com/ylAFsr3.png)

This test shows that we still have a linear behavior of the runtime versus
the amount of data, even though the group operation is more compute 
intensive. 

We can now also extrapolate the expected runtime to the whole dataset size 
of 160762. We expect this to take **y = 0.004 \* 160762 + 130.52 = 773.048** seconds.
This is 12 minutes,
which is already well within the target of half an hour. For the intended
20 machines we can expect it to be done in **773.048 / 4 = 193.262** seconds. 
This estimation is probably too low, as more machines will cause 
some more overhead in the distribution.

### Deciding between RDD and Dataframe

We picked RDD to use on the whole dataset. Although, we expected Spark to 
have better optimizations for the Dataframe implementation
because it could make use of the 
SQL optimization give by Catalyst, we didn't see this in our tests. 

Even when we added Kryoclasses to the dataframe implementation it did not 
result in anything faster than the RDD implementation.

Either Catalyst (The SQL query optimizer) 
couldn't really optimize the execution plan any further, 
and the minute overhead of the optimization made Dataframes look 
slower than RDD,
or we didn't do something quite right in the code of the Dataframe 
making it not as fast as the RDD.

## Other options

### Tuning cluster configurations

We tried to improve the performance of our implementation by tuning the 
_Number of Executors, Number of Cores per executor_ and the _Amount of memory per executor_.
This was done by adding the options `--num-executors`, `--executor-memory` and 
`--executor-cores` to our `spark-submit` command on the cluster.

We executed the program with the configurations using the following cluster and 
segment setup, and compared the results of the run with the configurations and 
without the configurations.

| Description  | Value |
| ------------- | ------------- |
| Type of Node | c5.9xlarge |
| Number of Cores per Node  | 36 |
| Node Memory | 72 GB |
| Number of Nodes | 4 |
| Number of Segments | 65197 |

To find out the optimal values for the above mentioned options, we performed calculations 
as follows:
We start by taking the value for `executor-cores` to be **5**. We take this value, as this 
is the optimal value for executor cores to obtain a good throughput in the HDFS.

We continue, by taking the number of cores per node in our cluster. We reserve 1 node for 
the Hadoop/YARN daemons, and multiply the remaining with the number of nodes in our cluster.
We get, **(36-1) x 4 = 140**.

Next, we find the number of available executors by dividing the total number of cores by 
the number of executor cores. So we get, **140/5 = 28**.

We now reserve 1 executor for the Application Manager, and we have **27** executors which 
become the value for `--num-executors` option.

Next, we find the number of executors per node by dividing the value for number of executors 
by the number of nodes in our cluster,. We get **28/4 = 7**. Using this value we divide the 
memory of each node by the number of executors per node. We get **72/7 = 10 GB**.

We reserve 7% of this memory for the heap overhead, and we get a memory of 9 GB per executor.

Using the values we found above we add the options as:
`--num-executors 27 --executor-cores 5 --executor-memory 9g`

However, on executing with the above options, we noticed that our implementation without 
the options (352 secs) performed slightly better than when running with the above options (378 secs).

We tried different configurations of `--num-executors,executor-cores` and 
`executor-memory`. However, the resulting execution time for the implementation
 without options always performed better than the latter.

This implementation was based on __[this Github Blogpost](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html)__.

### Using Spark maximizeResourceAllocation

We used the AWS EMR specific option for spark `maximizeResourceAllocation` on the cluster 
configuration used in the previous section to configure the executors to maximize resource 
utilization on each node in the cluster. We did this by adding the following JSON configuration 
while creating and setting up the cluster. 

```
[
  {
    "Classification": "spark",
    "Properties": {
      "maximizeResourceAllocation": "true"
    }
  }
]
```

On executing the step with the above classification however, we noticed, using the `YARN Resource Manager` 
that the number of virtual cores used in this configuration was significantly less than the execution 
without using the option, as were the number of executors. The resultant runtime of the application was 
significantly higher as well.

This implementation was based on __[this AWS EMR Documentation](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html#Using%20maximizeResourceAllocation)__.

### More data in memory using `.persist()`

One way to get better performance is to use more persistent RDDs. Making your
RDDs more persistent will load more of the that RDD into the RAM. This is 
usefull if you intend to make a lot of use of that RDD. 

So, to test out if this would help us making the execution faster we adjusted
our code and called `.persist()` on our RDD. You can see the test results 
of Ganglia here below. 

![](https://i.imgur.com/HniAPg2.png)

In this figure the last run is done with the `persist()` method called, and the 
first three are done without. We ran this with 5 c5.9xlarge on a dataset size 
of 65197 (pattern: 201{5,6}\*) (except the second run that was done with 
a different size). You can see that calling `persist()` definitly increased 
the amount of RAM used. However in the end it did not decrease the runtime, 
but increased the runtime from 352 to 428. As it seems, loading the whole
RDD in RAM with force will not help. Spark seems to already make optimal 
use of what to put in RAM and what not. 

## Running the whole GDELT dataset

Our attempts with the configurations of more fancy optimizations did not 
yield in any faster runtime. Our code as is was already very optimized. 
So, we just proceeded to run with the code as it was, with the default
options.

As last we ran the whole GDELT dataset with 20 c5.9xlarge workers and 1 
c5.9xlarge master using the RDD implementation. The result of this
test is below. 

![](https://i.imgur.com/V5EjsY0.png)

As you can see, the whole dataset was processsed within five minutes (294 sec).
As the cost of an c5.9xlarge machine is $0.659/hr, this process costs us
**21 * 0.659 * (294 / 3600) = 1.13 $**, a bit more than a dollar.

There was one configuration we had to change however, and that was the 
driver memory. With the whole dataset the driver was running out of memory
so that at least on configuration we had to change. 

The ganglia overview graphs show how well we made use of our resources. 
NB. What you see is two runs, so don't be confused.

![](https://i.imgur.com/R8jw4G3.png)
![](https://i.imgur.com/FT7nU7g.png)

Interestingly, the graphs show roughly a 3 step progression. In the first 
step the processors run on a bit more than 50 %, than the load drops to rise
quickly again to more than 90 %. Likely, the drop is caused by the shuffle
operation making the machines wait for data to redistributed. This makes the
first step mostly being the data being read into memory from s3 filtering
out the unneeded information. The last step and steep rise in load and
memory usage can be attributed to the sorting and string building, 
probably mostly by the sorting.

As can be seen, the processing power is only a bottleneck in the final step.
But the first step is much longer and is therefore more the bottleneck than 
the last step. The lower load in the first step is likely cause by the 
machines having to wait for the data to arrive. The largest unused resource
is the memory that is now only used by about half. As we have seen by 
implementing `persist()`, our application would not benefit much for more 
memory usage, so for the next step in optimizing
it would be best to pick cheaper machines
that are having less RAM.

## Conclusion

We have seen that with properly written code, you can have a very efficient
Spark application that can progress a relative complex metric from the
GDELT dataset within 5 minutes for a bit more than 1 dollar.
