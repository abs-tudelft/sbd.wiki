# Adventures in deploying Spark to Amazon Web Services

Over the course of the past couple of weeks we have been working on deploying a previously written Spark application to Amazon Web Services. The goal of this application is to count daily topics in the news for the entire GDelt dataset which consists of terrabytes of data containing well over a trillion individual records. As you may imagine this takes both a lot of computing power and a well optimized process. Here we will explain to you how we managed to do it in just 11 minutes and 19 seconds.


## Initial tests
Before deploying any application to a cluster it is worth running it locally to see how it runs. We did this to test which one of our three implementations was the fastest on 200 segments of the dataset, which is about 5 GB of data. In doing so we ran into an error in two of our implementations as we had forgotten to properly filter the input and were ending up with nullpointers as a result of it. After having resolved this minor issue we got the following results in seconds:

| RDD A | RDD B | Dataset |
| ----- | ----- | ------- |
| 38    | 48    | 119     |

RDD A and B were two similar implementations based on Spark's RDD, while Dataset is based on Spark's dataset datastructure.

After this test it was time to scale up and move to the cluster. We decided to test both RDD A and Dataset on two small clusters and run them on 956 segments. We did this because we were not completely sure about the relative scaling behaviour of Sparks dataset and RDD.

| Cluster        | RDD A | Dataset |
| -------------- | ----- | ------- |
| 3 m4.large     | 15:46 | 29:09   |
| 5 m4.large     | 6:55  | 12:47   |

However, as we can see the Dataset does not appear to catch up with RDD A as a result of horizontal scaling, we therefore decided to move on with the implementation RDD A. Note that these clusters have two nodes reserved as master and driver, which is why the cluster with five machines is nearly three times as fast as the one with three.

## Disaster and recovery
At this point we were confident that all we had to do was increase the size of the cluster and processing the full dataset would be possible, and so we moved on to testing on 8650 segments. Given the previous times we estimated that we could process these segments in roughly 63 minutest on the same cluster of five m4.large machines. When we ran it, however, we noticed that near the end of execution YARN started killing our nodes because of physical memory errors. Not deterred we moved to a larger cluster of ten machines in hopes that this would fix the issue, unfortunately it did not as we once again encountered the same problem. What caught our attention though is the fact that in the later stages of the execution only one node was active. After some searching we found that the `coalesce()` function we were using does not run in parallel by default, but that this could be fixed by telling it to shuffle the data with `shuffle = true`. Having fixed this issue the code ran significantly faster than we had expected completing the 8650 segments in just 21 minutes and 39 seconds.

While we thought we had solved the issue we once again ran into a physical memory error when we tried to run the full dataset on twenty c4.8xlarge machines. It appeared we had not solved the problem yet. The problem became apparent when we looked at the DAG and saw that we were caching the RDD that resulted from cleaning and parsing the data. As you can imagine this was an enormous datastructure that was eating up all our RAM, and so we quickly got rid of it. With caching disabled we were finally able to process the full dataset in just 16 minutes 23 seconds. We later found that replacing `coalesce` with `repartition` improved performance even further to 14 minutes 54 seconds.

## Implementation 2.0
While our results so far were certainly good enough we did not really like the way our RDD A worked, but it was faster than RDD B and so thats what we used. So now that we had a time to beat we tried combining the ideas behind RDD A and B to create an even better implementation. This resulted in RDD C which managed to complete the main part of the analysis in just five lines of code.

    val data = rawData.map(_.split("\t"))
              .filter(_.length > 23)
              .map(list => (list(1).take(8).toInt, parse_names(list(23))))
              .reduceByKey(_++_)
              .map{case (time, ns) => (time,ns.groupBy(identity).mapValues(_.size))}

Even better news came when we ran RDD C locally where it completed the same 200 segments in 30 seconds, 22% lower than RDD A. Running RDD C on the full dataset also yielded a significant improvement, reducing the time to 13 minutes 2 seconds.

After some more searching we found out that AWS has an option to set `maximizeResourceAllocation` which enables Amazon EMR to automatically configure `spark-default` properties according to the selected cluster setup. With this option enabled the entire dataset could be processed in just 11 minutes 19 seconds, 30% faster than our first successful run on the full dataset.

## Conclusion
Going into this we had assumed that running the code we already had on a cluster would be a simple thing to achieve. However, we ran into a number of issues along the way which took a lot longer to fix than we had anticipated. Now that everything works and runs much faster than we had initially anticipated we are pleased with the results.
