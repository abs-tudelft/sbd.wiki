
# SBD Group 35 Report 



Abdul Arkhan (5135028) 

Andrea Nardi (5180120) 

Andrew Gold (4995902) 





---



# Algorithms

We implemented in total 4 algorithms:

* [**Windower**](lab1/src/main/scala/Windower.scala): uses the `Window` functionality to sort and take the most frequent `allNames` elements
* [**Merger**](lab1/src/main/scala/Merger.scala): Implements a `UserDefinedAggregateFunction` to sort only for the top `10` elements of the instances using a hybrid of insertion sort and merge sort. The algorithm, because it is sorting only for the top 10 elements, the time complexity of the algorithm is `O(10n) -> O(n)`  
* [**SingleShuffle**](lab1/src/main/scala/SingleShuffle.scala): Uses one single shuffle to aggregate by dates, and takes the top 10 elements using a sorting algorithm
* [**QuickSelecter**](lab1/src/main/scala/QuickSelecter.scala): Uses one single shuffle to aggregate by dates, and takes the top 10 elements by using the quick select algorithm which takes on average time complexity `O(n)`


# Setup and Evaluation 

We began with our implementation of the assignment utilizing DataFrames over RDD's, as our implementation of `lab1` was more efficient with DataFrames than RDD's.

At this stage, we conducted primary testing of several algorithms on very small numbers of documents (<= 1000) to determine 
if there was any significant discrepancy between our various implementations. We have 4 primary algorithms, and 1 serialized 
version of each algorithm (via Kryo), totaling in 8 implementations. 

### Initial Tests

Plotting the runtime of every non-serialized algorithm, we get the following runtimes. We can observe that for at least a small set of instances, Windower is the fastest algorithm.![index](./Group%2035/lab2/index.png)

The estimated runtimes for 1000 files as compared to 10,000 files are below:

![1000_vs_10000_reg_v1](./Group%2035/lab2/1000_vs_10000_reg_v1.png)


Here we can see that even for 1000 files, the runtime is far too high - the maximum number of seconds is 1800 (30 minutes) and we're blowing past that with less than 1% of the total files needed to run. Therefore, something is going wrong. We also see that the predicted runtimes for 10000 files for each algorithm are too high, so we needed to evaluate where bottlenecks and inefficiencies were occurring. Our initial thought was to see if serialization of our data structures would lead to an increase in efficiency, so we implemented a serialized version of our selected algorithms via the Java framework Kryo.

Kryo is a serialization framework for Java that translates data structures/objects into a format that is easily stored and/or transmitted across a network for later reconstruction. Because Kryo is designed for the Java environment, it also works for Scala. Due to the distributed nature of the Spark environment, we thought that serialization might help improve efficiency when working with the entire dataset. 


### Scaling Up


For a number of files between 1000 and 20000, it seemed as if the runtime did indeed scale linearly. Our linear 
regression predicted that at this rate, for the full number of files (143435) in the GDELT dataset, our implementation 
would not run in the required time frame. However, after testing 30,000 files, there seemed to be a dropoff in runtime, 
indicating a possible logarithmic growth in runtime. Even if this logarithmic growth squeezed our runtime underneath the threshold, we encountered another problem. We noticed via the Ganglia interface that roughly the first 10 minutes of the .jar execution was spent loading the files, so we needed a more efficient approach to loading files before computation begins. This led us to discover globbing, which allowed us to load the files in a significantly more efficient manner. 



# File loading

We use tested two approaches to load files.

* Passing a list of files to process
* Using glob

## Passing a list of files to process

This approach consists of using the command 

```bash
$ aws s3 ls s3://gdelt-open-data/v2/gkg/ | awk '{print "s3://gdelt-open-data/v2/gkg/"$4}' | head -n $n
```

to get the first `$n` files from the `s3://gdelt-open-data/v2/gkg/` bucket. Then passing those as a list to spark to load

### Pros

* Can pass an exact number of files
* The command is fast enough for low number of file

### Cons

* It is very slow to wait for the command to be completed for a large number of files
* Spark loads slower a list of files over a single glob

## Using glob

This approach consists of using the glob rules to select a specific number of files.

This code generates a glob that aggregates all files between the timestamps `2015/02/18 23:00:00` and `2015/02/18 23:00:00 + n * 0000/00/00 00:15:00 `

```scala
    def recursive(first : Array[Int],
                  second : Array[Int],
                  increment : Array[Int],
                  lengths : Array[Int],
                  str : StringBuilder) : StringBuilder = {
        if (first.size <= 0 ) {
            return str
        }
        var result = str
        if (((second(0) - first(0))/increment(0)) > 0) {
            result ++= "{"
        }
        if (((second(0) - first(0))/increment(0)) > 1 && first.size > 1) {
            result ++= "{"
        }

        result ++= (first(0) until second(0) by increment(0)).map(i => {
            ( "%0" + lengths(0) + "d" ).format(i)
        }).mkString(",")

        if (((second(0) - first(0))/increment(0)) > 1 && first.size > 1) {
            result ++= "}"
        }

        if (((second(0) - first(0))/increment(0)) > 0) {
            for ( i <- 0 until lengths.drop(1).sum ) {
                result ++= "?"
            }
            result ++= ","
        }
        result ++= ( "%0" + lengths(0) + "d" ).format(second(0))
        if (((second(0) - first(0))/increment(0)) > 0) {
            result = recursive(Array.fill(first.size - 1)(0), second.drop(1), increment.drop(1), lengths.drop(1),result)
        } else {
            result = recursive(first.drop(1), second.drop(1), increment.drop(1), lengths.drop(1),result)
        }
        if (((second(0) - first(0))/increment(0)) > 0) {
            result ++= "}"
        }
        result
    }
    def get_file_glob(n : Int) : String = {
        if (n < 1) {
            return ""
        }
        val calendar = Calendar.getInstance()
        calendar.set(2015, 2, 18, 23, 0, 0)
        val first = Array(calendar.get(YEAR), calendar.get(MONTH), calendar.get(DAY_OF_MONTH), calendar.get(HOUR), calendar.get(MINUTE))
        calendar.add(MINUTE,15*(n-1))
        val second = Array(calendar.get(YEAR), calendar.get(MONTH), calendar.get(DAY_OF_MONTH), calendar.get(HOUR), calendar.get(MINUTE))
        var result = new StringBuilder()
        result = recursive(first, second, Array(1,1,1,1,15), Array(4,2,2,2,2), result )
        result.toString + "00.gkg.csv"
    }
```

Example of the output of the function is:

```scala
scala> get_file_glob(35000)
res0: String = {2015????????,2016{{00,01}??????,02{{00,01,02,03,04,05,06,07,08,09,10
,11,12,13,14,15,16}????,1700{00,15,30,45}}}}00.gkg.csv
```

This approach would be optimal, if all the files in the dataset are in increment of 15 min, but the dataset is missing some files.

### Pros

* Spark loads faster files using a glob over a list of files
* The glob generation is very fast 

### Cons

* We can only specify an approximate number of files. However, our specification returns roughly 99% of the number of files requested, which we deem a negligible sacrifice. **Note that when we run the full dataset, we are indeed globbing 100% of the files in the GDELT dataset.** It is only for subsets that we get near approximations of the number of files. 

### Final decision

After preliminary testing, we realized that globbing files was more than enough to bring our runtime into the acceptable range. We then ran both sets of algorithms, with and without Kryo, and compared runtimes. 





## Configuration
For our experiments, we configured the boolean configuration parameter in Spark as `maximizeResourceAllocation: TRUE`. This parameter simply bases the default properties of the Spark application based on the hardware configuration, allowing us to get the most out of our chosen configuration of 1 master and 20 worker `c4.8xlarge` nodes. 


# Results

### Configuration Notes

Due to time constraints, we were unable to evaluate performance across various numbers of worker nodes to see how our implementation scaled upwards or outwards. Therefore, all experiments were done with 1x `c4.8xlarge` Master node and 20x `c4.8xlarge` Worker nodes. However, due to our ability to run the entire dataset in far under the 30 minute threshold, we were relatively happy with our results.

## Runtime Comparison

After preliminary testing, we realized that globbing files was more than enough to bring our runtime into the acceptable range. We then ran both sets of algorithms, with and without Kryo, and compared runtimes:

![runtime_comparison.png](./Group%2035/lab2/runtime_comparison_2.png)


The QuickSelector algorithm timed out on file chunks greater than 20,000, hence their absence from the iteration over the full GDELT dataset. 

We can see here though that the runtime seems to grow logarithmically, contrasting from our original linear projections. This is highly likely due to the fact that our runtime predictions were based on <1% of the total dataset, which would be an irresponsibly low number of samples to make such sweeping predictions. 

The biggest surprise was that our non-optimized serialization actually perform marginally better than the optimized serialized versions. We believe the reasons for this to be due to the fact that there were not enough `shuffle` operations to justify the initial increase in overhead in serializing our data structure. 

We can also observe that the `Merger` algorithm is slower then the `Windower` algorithm, but the trend of the algorithm seems to be faster for a dataset of roughly 200000 files. This might be due to the `O(n)` algorithm of `Merger`, compared to the `Windower` algorithm, which sorts the entire dataset, which has time complexity `O(n log(n))`

# Optimizing for cost

Thanks to Amdahl's law, we know that the the theoretical speedup 
$$
S_{latency}(s) = \frac{1}{(1-p)+\frac{p}{s}}
$$
From that we can derive that the cost is proportional to 
$$
cost(s) = \frac{s}{(1 - p) + \frac{p}{s}}
$$
The function $ cost(s) $ grows with the increase of $ s $, therefore, to optimize the function $ cost(s) $, we need to keep the number of $ s $ as small as possible. By testing we found out that having 1 master and 4 core nodes that are `c4.8xlarge`, therefore having $s=5$, allows us to do the computation within 26 minutes, which is a reasonable enough time.





