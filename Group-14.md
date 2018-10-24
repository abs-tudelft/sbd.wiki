**ET4310 Supercomputing for Big Data - Lab 2**

**Students:** Nikolaos Tzounakos, Vasileios Bouzas

**Code Improvements (RDD Implementation)**
- _Spark Session_ → _Spark Configuration_
The first improvement we had to do on our code was the part of its initialization. In order for
the code to be executable online, we had to change from Spark Session into Spark
Configuration. While the former initiates an instance locally, the latter is needed when a
Spark application is going to be created, as is our case when running the code in AWS. This
is also mentioned in Apache’s documentation on Spark, found at
https://spark.apache.org/docs/1.5.0/api/java/overview-summary.html.

- _Read .csv files_ → _From S3 bucket_
Furthermore, the files necessary for the application to run are no longer stored locally, as in
Lab 1. Instead, they are already online, stored in Amazon’s online cloud storage service, S3.
As such, the paths for file input and output were converted so that they function with the
online file locations. The next is an example of the syntax that retrieves a file from the online
storage: “ _s3n://gdelt-open-data/v2/gkg/201*.gkg.csv_ ”. The “ _s3n_ ” file indicates the Native
FileSystem path to the “GDELT” bucket. According to Amazon
(https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-file-systems.html),
this prefix is not used as much nowadays, but was functioning in our case, while the “ _s3_ ”
prefix was not. In the case of the output, the path works with just the “ _s3_ ” prefix.

- _Zip_ → _Mapping_
Another improvement had to do with some minor fine-tuning on the code. One such case
was the use of the “zip” command. While this command allows for fast tuple creation by
matching elements of two RDD lists, there is the case that these two lists do not maintain the
same sequence of lines (the observations). Thus, zip-joining two RDDs that might not be
ordered could pose a problem. A result in that case could be mixing data from separate
lines. To ensure that this does not happen, we modified the code so that the two columns of
interest are now kept by applying mapping on the RDD, based on the element’s column
index.

- _Remove coalesce from writer_
In the previous version of the RDD implementation, we coalesced the results into one RDD
which we then export in .csv format as an output of our application. Although the application
outcome is not of extreme memory size, we still considered the possibility that scaling the
application to the entire dataset may result in transferring the outcome of our processing to a
single node thus overloading it and leading to execution failure. In that respect, the safest
approach is for each node to unload the results into a common folder and then, further
process the content of this folder if necessary.

**Optimization / Testing**
For Lab 2, the main goal is to have our application run with 20 nodes of the above type, and
complete the process within 30 minutes. The actual result was that our application **can** run
under 30 minutes. Actually, the whole execution process just took a bit over 14 minutes. The
output folders are saved online, on our bucket. We observe that they have the exact
formatted contents as in Lab 1.

We believe that the cost of an instance configuration - which is a function of the execution time - is
the most representative performance indicator. For example, it may be possible to configure
a cluster that requires more execution time than others but still the total usage cost is much
lower - of course, it is always up to the user to define a threshold where execution time can
still be considered acceptable. As such, our proposed way of measuring the performance is
by minimizing the result of the function below:

![figure1](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2014/figure%201.PNG)

where ci : the cost of each purchased core, translated into money per hour
texec: the time it takes for the cluster to complete the cluster

In respect to that criterion, we started testing a number of possible solutions in order to
minimize cost and achieve the maximum performance possible. These solutions fall into
three categories: cluster configurations, code optimization (which we have already described
in the respective section) and spark configuration options. In the following subsections, we
briefly described our efforts to optimize performance though cluster and spark
configurations.

_Cluster Configurations_
To test different clusters, we primarily focused on clusters based on c4.8xlarge cores and
tested different number of instances. By steadily degrading the instance number, we lowered
the cost till we reached a plateau after which the cost starts increasing rather than keep
decreasing.

![figure2](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2014/figure%202.PNG)

Cost & Time per instance number (c4.8xlarge)

In the above graphs, we observed that this plateau is achieved between clusters of 13-
c4.8xlarge instances. For example, a 12-instance cluster is actually more expensive than 15-
instance due to the significant increase to execution time - 19.5 and 15.5 minutes
respectively. At the same time, we observe that the execution time increases with a much
higher rate as the number of instances drops down.

_Spark Configuration_
One of the major problems we observe in our configurations that only one fourth of the total
cores in every node are used. To raise this number, we tried a number of actions.

A first attempt was by giving as input during the cluster configuration the
“ _MaximizeResourceAllocation_ ” command. The result from this was that the memory used by
each core was raised. However, during execution with this setting, only one core per node
was actually used. Thus, this was not deemed an improvement.

A final attempt was made by managing the distribution of executors, cores and memory. This
setting was supposed to separate and distribute cores from each node into executors, which
could handle separate tasks. In this case, we defined inside the spark-submit options the
number of executors, how many cores are assigned to each executor, as well as the amount
of memory assigned to each executor (by performing calculations according to
https://spoddutur.github.io/spark-
]notes/distribution_of_executors_cores_and_memory_for_spark_application.html). This time,
two cores per node were observed to be used during the execution process, so still this was
not considered a better option.

**Reference List**
1.https://spark.apache.org/docs/1.5.0/api/java/overview-summary.html
2.https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-file-systems.html
3.https://aws.amazon.com/ec2/instance-types/
4.https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html

