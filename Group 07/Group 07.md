# Supercomputing for Big Data - Lab 2
___
##### Ingimundur Vilhjalmsson, 4911326
##### Jacob Hejderup, 4899849
##### Group 7
***

For the second lab we are required to make optimizations on our code from the first
lab such that it runs within 30 minutes on 20 instances of the AWS c4.8xlarge cores,
or under one hour using 10 instances of the same cores.

__Our method for improving the code is based on these four steps:__
  - Making a profile of our code to identify bottlenecks in the program. This is done by running it in stages where each stage starts from the same point, the beginning, up to a certain point. The execution time is measured and noted in a table.
  - With a profile of the code we look for ways to implement optimizations that deal with the bottlenecks.
  - After implementing the optimization the application is executed on AWS where different metrics are collected from Apache Ganglia.  This provides us with another perspective on how the code could be improved. That is, in terms of CPU utilization, memory usage, and network bandwidth.
  - Lastly, the design score is calculated using a formula with these aforementioned metrics in consideration. This formula will be discussed further in the next section.

This method is done in iterations until an optimal code has been reached.

__Formula  to rate implementations:__
A simple formula was made to come up with a rating for how an implementation performs in terms of factors such as execution time, CPU utilization, memory usage, network bandwidth, and cost.

*score = execution_time * mem_use * network_bandwidth * cost / CPU_util*

The goal is to minimize the score of the implementation, since needing less of each aspect is beneficial except for the CPU utilization.

## Iteration 1
____
In our first iteration we took the RDD implementation from lab 1 and made the necessary changes so the code would work in the AWS EMR environment. The base version would read in the files split them based on the tabs. Then it would split the “AllNames” column both on semicolons and commas, the split elements is then mapped with a flatmap. Those elements get mapped with the date from column 1. 

An integer is added to every topic and forms a tuple. After that, the next step is to count the topics, which is done with a ***reduceByKey***. To extract top ten for each date, the unique dates were extracted from the date column with the instruction ***distinct***. 

Finally for each unique date it filtered out for that date and results were stored in a text file. An overview of the flow of the program can be seen in the following diagram:

![alt text](http://ingimundur.pythonanywhere.com/static/main/iteration1.jpeg)



Running one year of data was extremely slow because ***distinct*** is a shuffle operation, which is not optimal or necessary for this application. 

The measurements for this iteration was done on 22.6 GB of data, processed on 4 m4.large cores. This ended up taking 352 seconds, or about 6 minutes. We were able to confirm that using ***distinct*** did slow down the execution, but we also saw that our use of ***sortBy*** had a negative impact as well.

We decided to restructure the code and our algorithm.
## Iteration 2
____
For the second iteration we removed the ***distinct*** operation and restricted the final organization and extraction of the final results. The data was first reduced and re-structured so that the dates would be the keys and value would be a tuple of topic and count. A ***groupByKey*** was used and the top ten was extracted for every date. This improved performance somewhat, however the CPU utilization, after a while, would go from around 80% down to 50%. 

The ***groupByKey*** is also one of the slower operations of the shuffle operations, because it shuffles the data over network, while ***reduceByKey*** or ***combineByKey*** works locally before shuffling over the network. This iteration was somewhat on the performance limit (20 c4.8xlarge cores in 30 min or 10 c4.8xlarge cores in 60 min). During this process we thought of a way trying to get rid of the ***groupByKey*** and replace it with a more optimal shuffle operation, we also realised that we could better optimize how we split the data. 

In this iteration every topic has a date, but it is also possible to split the "AllNames" column to an array with only one date attached to it. We decided to reiterate the code and try with this approach. A clear depiction of the structure of our code for this iteration can be seen in the following figure:
![alt text](http://ingimundur.pythonanywhere.com/static/main/iteration2.jpeg)

The measurements for this iteration was done on 883.9 GB of data, processed on 9 c4.8xlarge cores. This ended up taking 860 seconds, or 14.3 minutes. This would barely meet the timing requirement of 1hr for 10 c4.8xlarge cores. 


## Iteration 3
____
In the third iteration we split the data so that every key is a date and every value is an array of tuples with topic and count. The array is then converted to a **scala.collection.mutable.map**. The ***reduceByKey*** takes the keys of one map and adds to the original map. So it has a similar structure to a ***groupByKey*** operation would do, without the slow performance of it. Then the top ten was extracted and written to file. The spark driver memory was increased from 500mb to 2gb because of a memory error, this fix resolved the problem. This improved performance a lot and made it possible to meet the basic requirement. 

It took 10 minutes to run through the whole dataset with 10 c4.8xlarge instances. But since the CPU utilization was not that high there was still some improvement that could be made. Because this iteration successfully ran through the whole dataset it will therefore have a score according to the formula mentioned previously. The flow of this iteration’s code can be seen in the following figure:

![alt text](http://ingimundur.pythonanywhere.com/static/main/iteration3.jpeg)

The aim of the next iteration is to increase the CPU utilization.

## Iteration 4
____
The fourth iteration was primarily focused on investigating why the CPU utilization was around 50% instead of at least 80%. We started with checking how many of the virtual core were used in the resource manager. It seems that for 10 c4.8xlarge, it has a total of 360 cores, but only 211 were used. We also tried running on 10 c4.4xlarge, which has a total of 160 cores, but only 90 were used. Our guess is that this depends on what resource calculator YARN is using. It seems that the default calculator only uses memory information and not CPU information. This can be enabled by switching the resource calculator to the Dominant Resource Calculator, which will consider the CPU utilization. However, this setting did not seem to resolve the problem of the unused vCPUs. We then tried to increase the level of parallelism in the spark configuration.

This did not seem to resolve the issue. We started with researching different instances offered by AWS and we decided to try with r4.8xlarge. The R4 series is optimized towards applications that are memory intensive, which is the application in our case. This greatly increased the CPU utilization from 50% to 80% and the execution time decreased from 600 seconds to 532 seconds. The on-demand costs of the R4 machines are a bit higher than C4, but the metric formula gives the R4 a better score in consideration to all of the metrics.

The next iteration involves trying different repartition methods to reduce the amount data that needs to be shuffled over the network.

## Iteration 5
____
In the fifth iteration we tried to reduce the amount data shuffle over the network with the  ***reduceBykey***. This was done by experimenting with different repartition methods.

We began with a range partitioner before the ***reduceByKey*** operation, this made the performance worse, leading us to try different ways of repartitioning data. Passing a partition argument to **sc.textFile** did not seem to affect the performance of the application. The only repartition that had positive impact was repartitioning before saving the results to a text file. Which can be seen in this figure:

![alt text](http://ingimundur.pythonanywhere.com/static/main/Difference_between_repartition.jpeg)

The one on the right has the repartitioning, while one of the left does not have it. The low CPU utilization shows that it's mostly performing IO operations. 


## Iteration 6
____
The sixth iteration focused on trying to reduce the size of serialization by using the kryo serializer instead of the default. This is supposed to increase the speed and reduce memory usage, which would yield a better score according to our formula. We did not see a large impact, but that can be because we did not configure the kryo serializer correctly. 

## Final Application and Cluster Configuration
___
The final application code is from iteration three and we decided to take cluster configuration 8 r4.8xlarge instances. Only designs from iteration 3 and on forward were only considered, because the previous iteration did not meet the basic requirement. These tables contain execution data on designs that we ran with the whole dataset and their final score.
![alt text](http://ingimundur.pythonanywhere.com/static/main/10c48xlargeTable.png)

![alt text](http://ingimundur.pythonanywhere.com/static/main/10c42xlargeTable.png)

![alt text](http://ingimundur.pythonanywhere.com/static/main/10r48xlargeTable.png)

![alt text](http://ingimundur.pythonanywhere.com/static/main/20r5d4xlargeTable.png)

![alt text](http://ingimundur.pythonanywhere.com/static/main/20r48xlargeTable.png)

![alt text](http://ingimundur.pythonanywhere.com/static/main/8r48xlargeTable.png)

As can be seen the final cluster configuration is 8 r4.8xlarge instances, because it has the lowest score, which according to our formula is the best design overall. The configuration is the slowest of the 6 designs, but it utilizes the CPU well and other resources such as memory and network bandwidth. This is also the second cheapest design, which is a great advantage. The R4 series performed well when it came to CPU utilization, one reason is that the instance was also designed to work with memory intensive applications, which fits our application.

## Future Work
____
Future work would be to find the optimal YARN settings so the cluster would use all the vCPUs. This would require some more analysis so that the container sizes matches the problem and the cluster. We would also like to investigate why YARNs dominant calculator did not have the desired effect. These optimizations would help us to reach our goals according to our metric formula.

## Appendix
____
Here are some Ganglia screenshots of our configurations presented in the final application section.
10 instances of c4.8xlarge:
![alt text](http://ingimundur.pythonanywhere.com/static/main/10c48xlargeGanglia.png)

10 instances of c4.2xlarge:
![alt text](http://ingimundur.pythonanywhere.com/static/main/10c42xlargeGanglia.png)

10 instances of r4.8xlarge:
![alt text](http://ingimundur.pythonanywhere.com/static/main/10r48xlargeGanglia.png)

The DAG of the final program:
![alt text](http://ingimundur.pythonanywhere.com/static/main/DAGStages.jpeg)

