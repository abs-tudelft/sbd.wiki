# Supercomputing for Big Data: Processing the GDelt Database on Amazon AWS
## Introduction
In this post we cover our work on processing the most popular topics in the GDelt GKG2.0 database. The objective was to create a top-10 list of subjects for each day in the database and process the entire dataset within 30 minutes on a cluster with 20 `c4.8xlarge` nodes.
We already had a local version of the code working after the first lab, but it had to be adapted to work on an Amazon AWS EMR Cluster. 

## Changes and improvements
A few changes had to be made to the program to make it run on Amazon's clusters and process large amounts of data. The first change was to remove the part of the code that made the program run locally as it would now run on a cluster consisting of multiple machines. This can be done by removing the `.config("spark.master")` property from the SparkSession variable in the source code. 

Next, instead of providing the GDelt data segments from a local storage folder, the program instead has to download the data it needs directly from an Amazon S3 bucket. This was accomplished by replacing the argument of `sc.TextFile()`, Spark's file loading function, with an S3 link instead of a local file path.

We also had to choose a Master setting for Spark. This setting decides where the `driver`, a piece of software required by Spark, resides. In `cluster` mode this driver is ran on one of the computing nodes, while in `client` mode it is ran directly on the master node.

All was going well, until we tried processing more than one year worth of data at once. Suddenly we were running into java out-of-memory errors. We eventually found out that configuring the cluster with an extra argument, `maximizeResourceAllocation` set to `true`, sets the maximum available memory of Spark to the total of all worker nodes combined. Setting this argument on cluster creation fixed the problem.

The final adjustment didn't really have to do with processing itself, but with monitoring: Using software called `Ganglia`, which was already present on the nodes, the cluster's resource usage could be monitored in order to identify potential bottlenecks. 
The problem was that this software runs on the nodes themselves, and their web interface is by default not accessible through the internet. 
In order to mitigate this, a link to the cluster had to be set up via SSH (using `PuTTY` on Windows or directly in a terminal in Linux) to create a proxy to the relevant address, and then using a browser plugin for automatic proxies (`FoxyProxy`) to access the actual web interface of `Ganglia`.
For more detailed information on how to set this up, see https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-web-interfaces.html

## Results
Because of the changes, the size of the dataset to be processed could now be set using wildcards in the argument of spark's load funcion. For instance by using `s3://path/2018*.gkg.csv`, we could process all data collected in 2018. 

As for the Spark master, we ended up opting for `client` mode, because this would make the driver run on the master node, instead of claiming a worker node for itself and basically making that node idle for 99.9% of the time. The master node was fast enough to make the effect of running the driver on it unnoticeable while freeing up one extra node for computing.

Finally, by using setting the `maximizeResourceAllocation` property of Spark to `true`, all of our memory issues disappeared and the cluster never used more than 75% of its maximum available memory.

Regarding our final result: we were able to run the entire dataset in 18 minutes on just 10 `c4.8xlarge` nodes, while the benchmark to beat was 30 minutes on 20 of those same nodes. A result of less than 2/3 of the time required with half of the processing power is something we are very satisfied with.

[//]: # ("Remember to like, comment and subscribe for more informative #Blogposts #Supercomputing #BigData")
[//]: # ("Niels Versluis 4227646, Hans Okkerman 4290453")