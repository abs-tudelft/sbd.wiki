# Assignment 2 Blog
## Code improvements
### Initial improvements
We decided to go with the Dataframe implementation, since the results of Lab 1 indicated that the Dataframe implementation is faster than the RDD (with ~100+ segments). We noticed several issues with our current implementation. The first one was when to sort.

In our final implementation of lab 1, we ordered the entire dataset before grouping by date. After attending one of the supercomputing lectures, this turned out to be bad. Grouping by key is a shuffle operation and there is no guarantee that the order remains the same. Therefore, we decided to sort at the last possible moment. The dataframe is first grouped by date and then sorted by topic counts. A speed improvement is expected as well, since the topics are sorted for each date instead of for all dates. We expect that Spark can do this way faster since it can make use of parallelization. The speed improvements are displayed in [this table](#speed-improvements).

The second improvement was to utilize the columns in Dataframes in a more efficient way. In our implementation, we first put the date and all topics corresponding to that date in the first column. We decided to split this that column into two. The result of this can be seen in the following image. The thought behind this is that Spark can now optimize operations, such as grouping or aggregating, more efficiently. 

![Column optimization](./Group%2026/images/column_optimization.png)

In the spark history server we notice the improvement clearly. The first two images are the 2 jobs necessary for the first implementation without the initial improvements. This involved two different jobs and was very convoluted. The last image shows the DAG diagram after implementing the initial improvements.
 

![Old Job 1](./Group%2026/images/dataframe_old/old_job1_graph.png)

*Before improvement, job 1*



![Old Job 2](./Group%2026/images/dataframe_old/old_job2_graph.png)

*Before improvement, job 2*

![Mew Job](./Group%2026/images/dataframe_new/new_job1_stages.png)

*After improvement*

We can see that after the improvement the call graph is a lot more structured and smaller. After the improvement, only 2 shuffles were needed (initially 4!). Less shuffles significantly reduces the execution times, which we saw in Lab 1.


### Process everything before collect
The second improvement we did was to remove a map operation that was done after the collect call. The only use of this map function was to take the first 10 items from each item. The collect call returns a scala object, which means that the map operation is consequently processing a Scala list. This means that Spark’s ability to split the work across multiple nodes efficiently is not used. Additionally, Spark includes several optimizations that can’t be used with scala operations. When this is done on a small number of segments it works just fine. However, on a large scale this could lead to a performance decrease. That is why we moved the collect call to the very end and to perform all operations using Spark.

### Filtering
The final optimization we did was to remove any items with a very low count from the process. It is highly unlikely that a topic that appears less than 3 times is in the top 10 of the most frequent topics of a day. That is why we thought it was reasonable to remove those topics using a filter. More topics can be removed, but we did not want to corrupt the result in any way, so we chose to only remove topics that have a count less than three. In our test, the extra filter results in a dataset that is 10 times smaller. This has as consequence that less data has to be shuffled and sorted, which results in a faster execution.

![Count filter](./Group%2026/images/count_filter.png)

*Showing the decrease of processed data using the filter.*


## <a name="speed-improvements"></a>Configuration improvements
We tested all configuration improvements on 11 `c4.8xlarge` spot instance machines (1 master, 10 core instances) with all segments of 2015 (30,107 segments). For each improvement of the section “Code Improvements”, we collected several statistics. These can be seen in the table below. A thing to notice is that our initial optimizations turned out to be failing on AWS. We tested it locally and it was fine, but the application ran into trouble with more segments. The failing occured around the collect step. After the collection step, several other operations were performed (slicing the data to get 10 topics per date). We had the idea to fix this by slicing the data before the collection, and therefore utilizing the Spark optimizations for Dataframes. This turned out to work perfectly, as can be seen in the results of “Collect as Last Step”. The time is measured in seconds, average and top CPU percentage is based on the Ganglia graphs and the load distribution is visually checked in Ganglia (in “Server Load Distribution”).

|                   | Lab 1    | Initial Optimizations | Collect as Last Step | Filtering Topic Count > 3 |
|-------------------|----------|-----------------------|----------------------|---------------------------|
| Time (s)          | 358.5996 | Fails (memory issues) | 118.6409             | 111.9642                  |
| Top CPU %         | 60       | 63                    | 68                   | 63                        |
| Average CPU %     | 30       | 45                    | 53                   | 56                        |
| Load Distribution | YES      | YES                   | YES                  | YES                       |

*Several implementations ran on 1 master and 10 core `c4.8xlarge` instances with 30,107 segments.*

The next step was to measure our final implementation (Filtering ```Topics Count > 3``` in the table) with more segments. We added all segments of 2016 (35,090 segments) for a total of 65,197 segments. It completed in 283.2740 seconds. If we calculate the slope (in thousands of segments), it is ```(283.2740 - 111.9642)/(65.197 - 30.107) = 4.882```. The equation between the points is: ```seconds = 4.882*segments - 35.0182```. There are 143,435 segments in total, so the expected time is 665 seconds, which is around 11 minutes. To us, this looked like a promising result (using only 11 c4.8x machines!). 

Now, let’s see what happens with twice the `c4.8xlarge` machines. The next results are ran on 1 master 20 core and `c4.8xlarge` machines, using all segments of 2015 and 2016 (65,197 segments). It ran in 163.1344 seconds (almost twice as fast as 10 core and 1 master  `c4.8xlarge` machines, which was 283.2740 seconds). 

The main bottlenecks and bugs are probably solved, so we started to run on the entire dataset. Unfortunately, we ran into memory issues when we tried to run our final implementation on the entire dataset. After some research, we found out that our master node had memory issues at the start. To fix this, we ran the application with the additional spark-submit arguments: ```--executor-memory 2g --driver-memory 2g``` (the default is 1g each).

The entire dataset ran in 274.1692 seconds. The results look all right, as it includes all years (and the counts are high). It is a bit faster than we expected. 

We tried to increase the driver and executor memory, since Ganglia showed that a lot of memory was unused. However, this introduced a bottleneck somewhere, since the result was ~1 minute slower. YARN mode also turned out to be slower (```--master yarn``` as spark-submit argument). Unfortunately, all the tweaks to the parameters turned out to result in a slower result. In the end, we kept with the ```--executor-memory 2g --driver-memory 2g``` configuration arguments. Below are some Ganglia results of our runs using the entire dataset (5 runs in total).

![Load distribution](./Group%2026/images/final_load_distribution.png)
![CPU usage](./Group%2026/images/final_cpu.png)
![Memory usage](./Group%2026/images/final_memory.png)
![Aggregated load](./Group%2026/images/final_load.png)


