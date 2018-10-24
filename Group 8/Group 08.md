Group 8

Authors: Lars van Leeuwen & Lars Wijtemans

# Introduction
As you all most likely experienced yourself, Apache Spark and Amazon EMR can be quite opaque systems. Finding ways to improve the code, and finding out why bits of code do or do not work can be a frustrating exercise. Fortunately, we did find multiple avenues of optimization, and can happily report that we ended up optimizing our metric (the product of cost and time) to a satisfying degree. In this small blog post, both the basic code structure and the ways in which that coded was improved are discussed.

# General Approach
The high level view of the application is pretty simple:

1. The raw data has to be read from the source (Amazon S3 in this case);
2. The input data has to be parsed;
3. A few transformations are applied to filter and group the data in the desired way;
4. The data can be reduced by an aggregation function;
5. A top ten per day is extracted;
6. The data has to be sorted correctly
7. The output has to be molded into the required JSON representation.

This can be solved with Spark dataSets or RDDs.
We choose the dataSet solution over the RDD solution, because the dataSet solution offered higher performance by virtue of not requiring the data to be brought into the Java heap space, in addition to having more readable code (up to debate, having SQL experience probably helps).

Step 1 can be performed by the Hadoop file system library that is shipped with Amazon EMR by simply giving one of the file input functions an S3 path as an argument.
The input data is a text file with tab separated fields, similar to a CSV file.
To parse this input (step 2), we used the CSV parser of the Spark [DataFrameReader][1].
The CSV parser needs the schema, which can be provided with a Scala case class, and a few format options.
This results in a Spark DataSet.

The next big step (3) is transforming the data into something we can perform the desired grouping and filtering operations on.
Since the field of interest consists of a list of tuples represented as a single string, it can not be processed directly.
With the help of a Scala function and a Spark flatMap operation, we explode the data into multiple rows; one row for each element in the list.
This gives us a Dataset with in the rows: an article identifier, the date, a single topic, the topic count which is always "1".
Note that there will exist a row for each mention of a topic in a article.
Filtering out undesired topics at this point (like "Type ParentCategory") is trivial.
The data is then grouped on the date and the topic, after which the `sum` aggregate function will provide the total amount of mentions per topic per day.

Extracting the top ten per day turnout to not be trivial.
One of the possibilities is to collect the entire list of topics to the driver and extract the top ten with some sorting in Scala lists.
However, this approach didn't seem so clean, as it requires the entire list of topics to be transferred and deserialized to the Java managed heap.
A second approach is to use an SQL [window function][3] to add an additional column with the ranking of each topic per day.
Although this will require an extra shuffle, this load will be spread out over all the nodes in the cluster, instead of only the single driver node, and it will execute without the data being deserialized to the Java heap space.
When the column with the ranking exists, it is simple to apply a filter to return only the top ten topics per day.

The top tens are then converted into Scala case class objects, so that the DataSet JSON writer will produce the correct output.

[1]: https://spark.apache.org/docs/2.3.1/api/scala/index.html#org.apache.spark.sql.DataFrameReader@csv(path:String):org.apache.spark.sql.DataFrame "Spark SQL DataFrameReader"
[3]: https://databricks.com/blog/2015/07/15/introducing-window-functions-in-spark-sql.html "Introducing window functions in spark sql"

# Optimizations
Because the basic implementation of the application was working pretty quickly, plenty of time was left to research how to optimize the application for fast and cheap execution. All our avenues of optimizations will be briefly discussed.

## Code
A major optimization was found in avoiding (de)serialization of the input rows. Avoiding use of Scala (lambda) functions in favor of the SQL functions provided by the Spark API meant the input did not have to be converted into Java objects. Instead, the function could be directly applied to the Dataset without being loaded into the Java heap space. These SQL functions could be used for exploding and splitting the allNames column in the GDELT database. Summing the counts of the topic occurrences was sped up using the `count` function.

## Resource Allocation
As mentioned in the introduction, Apache Spark and Amazon EMR in general can be quite opaque. YARN might be the worst offender of them all. Finding out why and how YARN allocates its resources, and in what way that affects the execution time of the application was frustratingly hard. After lots of testing, it was determined that there was little that could be done to significantly improve the execution time by meddling with resource allocation. The only notable change was using YARN's *DominantResourceCalculator* instead of the default one, which caused YARN to allocate 37 of 40 vCores at start-up on our test cluster instead of 10 out of 40 vCores. Amazon's *maximizeResourceAllocation* flag did not seem to have desired effects as it caused one of the worker nodes to not join in on calculating the result. Manually setting resource allocation via spark-submit flags such as `--num-executors`, `--executor-memory`, and `--executor-cores` did not have significant effects on execution time unless they were set to extreme values, which caused slowdowns.

## S3 Ingestion
One very interesting optimization avenue was the way Spark loads data from S3. As you might have noticed, providing a list of segment files or a segment file path wildcard to the `textFile` or `csv` functions could cause the application to wait for a minute or more before actually being able to start downloading data from S3. [Apparently][2], S3 is not build as a fast directory based file system. A consequence of this is that Spark needs to wait a long time before S3 can find and send all the metadata concerning the listed files. In order to skip this waiting period the list of segments to be downloaded was converted to an RDD, after which the work of querying S3 for these segments was divided amongst all the worker nodes like it would be with other RDDs. The segments were then downloaded using HDFS library functions. This approach had surprisingly good results, saving more than a minute on the start-up time of the application. Unfortunately, downloading/processing the data was now slightly slowed down, but not enough to cancel out the time gained by skipping the start-up period. Curiously, the above mentioned optimization caused a significant garbage collection overhead. In the hope of getting processing speed back up to prior levels a lot of time was spent trying to optimize this, but we were unsuccessful in reducing garbage collection time.

[2]: https://garrens.com/blog/2017/11/04/big-data-spark-and-its-small-files-problem/

## Instance Selection
Optimizing for both cost and time requires selecting a suitably cheap and fast instance type. Testing showed our application to be CPU bound, so we focused our efforts on compute optimized C4/C5 instances. The *c5.18xlarge* instance type had the lowest cost per ECU. Using Amdahl's law (testing showed *p* to be higher than 0.998), the optimal cluster configuration for our metric of "time x money" was found to be roughly between 14 and 28 *c5.18xlarge* instances. 

# Results
Multiple runs of the full GDELT database were done. Using the the cluster configuration of 20 *c4.8xlarge* instances mandated by the exercise an execution time of 7.5 minutes was measured. The fastest run was with 29 *c5.18xlarge* instances at only 3.6 minutes. This was also the run that scored that best at our metric of "time x money", costing $2.51 for the full run of 3.6 minutes.

# Conclusion
We are very satisfied with our results. A lot of time was spent playing around with Spark which was sometimes frustrating, but a lot was learned in the process. The only thing we regret is not being able to solve the large garbage collection overhead. We will be reading your blog posts to see if somebody else did solve this problem.