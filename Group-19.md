**Lab2 Report- Group No.19**

**Lang Kang**

**Hong Lin**

**INTRODUCTION**

In lab 2, we analyzed an entire GDelt 2.0 Global Knowledge Graph (GKG)
data set and identify a way of processing it efficiently using Apache
Spark and the Amazon Web Services (AWS). We used this data to construct
a histogram of the topics that are most popular on a given day. Based on
the program performance, we also analyzed the effect of different code
design, spark configuration, choice of machines etc, trying our best to
make the program achieve a balance between time and cost.

**CODE DESIGN AND CONFIGURATION**

In order to extract the 10 most popular topics per day from 3.7T GDelt
dataset within half an hour, making the best of CPU and memory resources
is highly important for us to ensure the efficiency of spark program. In
addition, we must make the wide-dependency operations in our program as
less as possible, which means the data to shuffle should be at its
minimum quantity. Based on these necessary requirements, we design our
code and cluster as follows.

• Cluster Structure

In this lab, We choose to use c4.8xlarge as our EC2 instance. C4.8xlarge
has 36 vCPU, 60 GiB memory. It is optimized for compute-intensive
workloads and is also very cost-effective, providing high performance at
a low price. There are two types of deploy modes in spark, which are
client mode and cluster mode. The former one will launch the driver
outside the cluster while the later one launch driver inside
cluster[<sup>1</sup>](#fn1). In order to fully utilize our computing
resource, we choose to deploy client mode due to an extra worker node.

• Spark Configuration

As mentioned in the beginning of this section, it is highly significant
for us to assign per job to the all available resources in the cluster.
Here, spark resource tuning is essentially a case for it. In our design,
we add very important spark configuration parameters to the cluster,
which is
“\[{"classification":"spark","properties":{"maximizeResourceAllocation":"true"}}\]”.

Creating the cluster using the maximizeResourceAllocation property set
to true means automatically tuning our clusters to use the most
resources available[<sup>2</sup>](#fn2). As mentioned before, each
c4.8xlarge instance has 36 vCPUs and 60GiB of RAM available for use.
Since we are going to leave 1 vCPU per node free as per the initial
issue, this gives us a total cluster vCPU resources of: 20 x 35 vCPUs =
700vCPUs. For c4. x8large instance types, the maximum amount of RAM
available for each node is controlled by the property
“yarn.nodemanager.resource.memory-mb” located in the
/etc/hadoop/conf/yarn-site.xml file, located on the master instance
node. It is set by default to 53248 (even with the
maximumResourcesAllocation enabled). This allows for some RAM to be left
free on each node for other tasks such as system procedures, etc. (20 x
53248MB RAM) / 1024 (to convert to GiB) = 1040GiB RAM.

Since each executor requires some memoryOverhead to account for things
like VM overheads, interned strings, other native overheads,
etc[<sup>3</sup>](#fn3).\[2\] and the actual maximum memory set by
executor-memory is typically 80% of this value, it is not a reasonable
way for us to manually set a maximum value for each node. Therefore,
setting maximizeResourceAllocation property set to true will help us
utilize all resources, including the 720vCPUs and the total 1040GiB RAM,
at their maximum extent automatically.

• Code Design

Our job is divided into three stages:

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image1.png)

**Figure 1. Stages of Our Job (DAG)**

In the first stage, we filter the dataset to remain data that includes
both *date* and *topics*. When a word shows in the article, we only
count it once, so we cut the count column of data and then use flatmap
to generate proper records. In the second stage, using reduceByKey we
count the number of times topics showed in one day. In the last stage,
we combine all the topics by date and select the top 10 records of each
day.

Shuffle is the most significant contributor to distributed program’s
time and space cost. It leads to data repartition, which involves disk
IO and Internet IO (huge time cost). As a result, shuffle should be
avoided as much as possible by using less wide-dependency operations
like *groupBy .* At the beginning, we used GroupByKey in stage 3. This
operation would cause data re-partition, which is ok when we test the
program only on one month data, but intolerant when it comes to the
whole dataset.

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image2.png)

**Figure 2. Stage Condition Using groupByKey and one day’s data**

After using combineByKey and treeSet to maintain data’s order, our
program performance gets tremendous improvement.

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image3.png)

**Figure 3. Stage Condition Using combineByKey and one day’s data**

As we can see, the quantity of shuffle writing reduce from 96.3MB to
13.9MB when program running on 956 segments.

**LAB RESULT AND ANALYSIS**

Running on 1 c4.8x master and 20 c4.8x cores, our program took only 10
minutes to do calculation on the entire GDelt dataset and output the 10
most popular topics in everyday as several json files. Figure 1 shows
the 3 stages in our spark program and Figure 2 shows the details for
every stage.

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image4.png)

**Figure 4. Performance of Our Spark Program**

In the first stage, the program spent 6.4 minutes in reading data and
mapping each record in dataset into the “((date, topic), 1)” format.
This stage contained totally 126285 tasks, inputting 3.7T data and
shuffle writing 71.9GB data.

Then in the second stage, the program spent 3.5 minutes in reducing the
dataset by key “(date, topic)” and mapping each record in the reduced
result into “(date, (topic, count))” format. Here, “reduceByKey” is a
wide-dependency operation and it made the program do shuffle read 71.9GB
date and shuffle write 1562.2MB.

Finally it took the program just 8 seconds to finish all tasks in the
last stage, including combining records in the stage 1 result by key
“date”, mapping the dataset into “(date, the 10 most popular topic
list)” format and writing the final result into json files in S3. Here,
the total output json file is 463.1KB and the wide-dependency operation
“combineByKey” cost 1562.2MB space to do shuffle reading.

The performance of our final spark program is much better than previous
ones. Figure 5 and Figure 6 shows the performance of another two edition
of our spark program. As mentioned in Code Design section, by comparing
the DAG in Figure 1 with that in Figure 5(a) and comparing the
performance in Figure 4 with that in Figure 6(a), we find that if we
keep on using “groupByKey” -\> “map” -\> “sortBy” like Lab1, the
quantity of shuffle writing and reading would still keep on a high
level. The major reason that our current program edition could achieve a
low shuffle quantity (86.9GB -\> 71.9GB) is that we replace the space
and time cost operation “groupByKey” and “sortBy” into a less expensive
operation “combineByKey”. And another interesting discovery from the
comparison among Figure 1, 4 and Figure 5(b), 6(b) is that we could not
write the 10 most popular topics per day in the entire dataset into a
single json file because the “repartition(num=1)” operation would cause
all data to be moved to a single machine and make that machine break
down due to out of memory. What’s worse, the “repartition” operation
also added a new stage into the whole DAG, which also caused the program
to spend more time in finishing all its tasks. All the above
deficiencies in our previous spark program encourage us to modify our
program. And finally, our current edition of spark program achieved
pretty satisfied performance.

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image5.png) ![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image6.png)

**Figure 5. DAG of two previously bad-performed spark programs**

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image7.png) ![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image8.png)

**Figure 6. Performance of Two Previously Bad-performed Spark Programs**

Apart from running our current spark program on regular settings (1
c4.8x master and 20 c4.8x cores) and on the entire dataset, we also do
some experiments on different size of data and on different number
cores. Here are some interesting conclusions we discovered from the
additional experiments.

**Table 1. Relation between Number of Cores and Program Duration**

|                 |                   |
| --------------- | ----------------- |
| Number of vCore | Total Duration(s) |
| 4\*2            | 426               |
| 8\*2            | 207               |
| 16\*2           | 117               |
| 32\*2           | 61                |

• Relation between Number of Cores and Program Duration

From Table 1, we notice that the number of cores and the total duration
time of spark program are nearly in a negative linear relationship. It
means that if the core number increases x percentage, then the time for
the program to finish its task would almost decrease x percentage.

**Table 2. Relation between Number of Cores and Stage
Performance**

|          |                 |             |      |        |        |              |               |
| -------- | --------------- | ----------- | ---- | ------ | ------ | ------------ | ------------- |
| Stage ID | Number of vCore | Duration(s) | Task | Input  | Output | Shuffle Read | Shuffle Write |
| 2        | 4\*2            | 2           | 16   |        | 3.8KB  | 921.3KB      |               |
|          | 8\*2            | 2           | 32   |        | 3.8KB  | 1454.3KB     |               |
|          | 16\*2           | 1           | 64   |        | 3.8KB  | 2.2MB        |               |
|          | 32\*2           | 1           | 128  |        | 3.8KB  | 3.5MB        |               |
| 1        | 4\*2            | 22          | 16   |        |        | 219.8MB      | 921.3KB       |
|          | 8\*2            | 13          | 32   |        |        | 226.5MB      | 1454.3KB      |
|          | 16\*2           | 8           | 64   |        |        | 243.0MB      | 2.2MB         |
|          | 32\*2           | 5           | 128  |        |        | 265.1MB      | 3.5MB         |
| 0        | 4\*2            | 402         | 956  | 22.6GB |        |              | 219.8MB       |
|          | 8\*2            | 192         | 956  | 22.6GB |        |              | 226.5MB       |
|          | 16\*2           | 108         | 956  | 22.6GB |        |              | 243.0MB       |
|          | 32\*2           | 55          | 956  | 22.6GB |        |              | 265.1MB       |

**Table 3. Relation between Size of Data and Program Performance**

|                |              |                      |
| -------------- | ------------ | -------------------- |
| Segment Number | Size of Data | Program Duration (s) |
| 9748           | 231.6GB      | 52                   |
| 8792           | 213.5GB      | 40                   |
| 956            | 22.6GB       | 11                   |
| 4              | 129.2MB      | 9                    |

• Relation between Number of Cores and Number of Shuffle Task

From Table 2, we discovered that the number of shuffle task (stage 1 and
stage 2) is twice the value of the number of all available cores.

• Relation between Number of Cores and Quantity of Shuffle Data

Also from Table 2, it is interesting to notice that the quantity of
shuffle data increases with the number of all available cores. The
reason for this phenomenon is that the more cores the program can use,
the more partitions it will make, and then the more data need to be
shuffled.

• Relation between Size of Data and Program Performance

Based on Table 3, we ensure the negative relationship between size of
data and the program duration time. But their relation seems not to be
linear.

**CODE BOTTLENECKS AND IMPROVEMENT**

Although our program has already achieved pretty satisfied performance,
we still notice some bottlenecks and improvable things in it.

• Evaluation metric --the balance between time and cost (Machine Tuning)

From lab 1, we design a metric to evaluate the balance between time and
cost, which is money cost / program duration time.

Currently, we utilized totally 21 (1 master+20 cores) c4.8xlarge
machines to run our program on entire GDelt dataset. Although the time
it cost was just 10 minutes, the value of our evaluation metric designed
in lab 1 seems not to be the best. The following equation calculates the
cost of machine we request:

Cost=program duration\* price per time \* number of machine

If we assume that all machines we request for are the same (which means
the vCores numbers in all machine are equal) and the number of machines
decreases x percentage, then the program duration will correspondingly
increase x percentage according its negative linear relation between the
number of available vCores. So we get the following equation to
calculate new money cost:

New\_Cost=(1+x)\*program duration\* price per time \* number of
machine\*(1-x)

Then we know that, when we ensure the total available memory and CPU
satisfy our big data analysis requirement (which means the decrease in
machine number won’t lead to out of memory errors, etc), we can try to
reduce the number of machine to make the money cost per time as low as
possible. In addition, as long as the total requested machine memory and
CPU could ensure the success of our program running, we can also try to
use other low cost machines to achieve a better balance between time and
money cost.

• I/O, CPU and memory consumption (Apache Ganglia)

In this lab, we run into some troubles at the beginning. Figure 7
records our failed attempt. It can be seen that the internal load of
several nodes exceeded the warning ratio, which means the tasks were
imbalanced distributed. We extracted this fragment from log -- “
org.apache.spark.shuffle. FetchFailedException: Failure while fetching
StreamChunkId { streamId = 1219422856078 , chunkIndex=0} :
java.lang.RuntimeException: Executor is not registered
(appId=application\_1540058558531\_0001, execId=38)”. And after several
times’ retry, stages finally crushed and the nodes with higher workload
were terminated. We analysed the reason might be that “reduceByKey”
caused data skew(Data with certain key is much larger than the other. As
a result, the task assigned to proceed those partitions can easily
become overloaded). This would lead to JVM crush and the attempt to
shuffle read become a failure, then the executor would be lost. At the
same time, some nodes were “blue”, indicating they didn’t have too much
work and had to wait for the “busy nodes” finishing their job. Although
it’s not a common scene during our experiment, we still come up with
some ideas about how to solve it:

First, try to reduce the size of data. We tried to use kryo serializer,
trading time for space. But sadly the result was not profitable.

Second, increase executor’s memory by assigning spark.executor.memory a
higher value.

Third, solve the data skew problem directly. It’s still a working
progress. Null value may cause this problem, but after filtering the
null records, problem remains. We are now thinking proceed the biased
part separately(which is hard cause we can’t get it’s information before
processing it) or optimize the partition strategy.

![](media/image9.jpg)![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image10.jpg)

**Figure 7. Server Load Distribution When Facing The Upcoming Stage
Failure**

![](media/image11.jpg)![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image12.jpg)

**Figure 8. Internal Load and CPU Consumption of Heavy-loaded Machine**

After properly modifying our design, we successfully got the analysis
result from entire GDelt dataset. And the IO, CPU and memory performance
on all c4.8xlarge machine was pretty well. Figure 9 shows the balanced
task distribution among all machines. Figure 10 demonstrates the overall
performance on CPU, IO and memory of the whole cluster. Our program made
the best use of machines CPU and memories. Cluster load during the whole
running period kept in an acceptable quantity. At the meantime, there
were much free memory space left. It motivates us to request for cheaper
machines with lower memory without impacting program performance. The
big difference between network input and output within a short time
further proved the efficiency and utility of our spark program.

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image13.png)

**Figure 9. Balanced Task Distribution**

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2019/media/image14.png)

**Figure 10. CPU, IO and Memory Performance**

From our point of view, our program has already achieved pretty
desirable CPU and IO consumption. The first thing we need to do in the
future is to find some more suitable machines to make the useless and
free memory space decrease a bit, and thus saving us more money without
program duration increasing too much.

• Tuning Yarn/Spark configuration flags to best match the problem

When we started to run our program on the entire dataset, we have ever
tried to configure the spark and yarn into “maximumResourceAllocation”
mode manually. What we did at that time is calculating the total
availble vCores and memory size of 20 c4.8xlarge machines and then
adding parameter “--executor-cores 35 --executor-memory 37g --conf
spark.dynamicAllocation.maxExecutors=20 --conf
maximizeResourceAllocation=true --conf
spark.dynamicAllocation.enabled=true --conf
spark.yarn.am.memoryOverhead=1g” into spark-submit. As mentioned in the
Spark Configuration section, it is unreasonable to do that due to the
unknown usage of vCores and memory in each machine.

Therefore, we tuned the yarn/spark configuration flags into the single
one, “maximumResourceAllocation=true”, when creating cluster. And this
modification helped us to run our program on any kinds of machine and
any size of GDelt
    data.

<div class="section footnotes">

-----

1.  
    
    <div id="fn1">
    
    [<span class="underline">https://spark.apache.org/docs/latest/cluster-overview.html</span>](https://spark.apache.org/docs/latest/cluster-overview.html)[↩](#fnref1)
    
    </div>

2.  
    
    <div id="fn2">
    
    Configure Spark (EMR 4.x Releases):
    [<span class="underline">http://docs.aws.amazon.com/ElasticMapReduce/latest/ReleaseGuide/emr-spark-configure.html\#spark-dynamic-allocation</span>](http://docs.aws.amazon.com/ElasticMapReduce/latest/ReleaseGuide/emr-spark-configure.html#spark-dynamic-allocation)[↩](#fnref2)
    
    </div>

3.  
    
    <div id="fn3">
    
    Running Spark on yarn:
    [<span class="underline">http://spark.apache.org/docs/1.6.1/running-on-yarn.html</span>](http://spark.apache.org/docs/1.6.1/running-on-yarn.html)[↩](#fnref3)
    
    </div>

</div>