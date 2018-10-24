Implementation and Approach
===========================

First we had to choose between the RDD implementation and dataframe/dataset implementation. We ran an experiment with around 24 GB of data (999
segments) to find out which implementation we should use. We used 3
m4.large machines (1 master and 2 core nodes). For this experiment we used the
deploy-mode ”client”, which launches the driver program locally (in the master
node). The following table shows that the RDD implementation was faster by 2
minutes so we chose the RDD implementation.

+------------------------+-----------+
| Type of implementation | Time(min) |
+------------------------+-----------+
|  RDD                   | 14        |
+------------------------+-----------+
|  Dataframe             | 16        |
+------------------------+-----------+

Cluster Implementation
======================

From `Spark tuning
<http://blog.cloudera.com/blog/2015/03/how-to-tune-your-apache-spark-jobs-part-2>`_
we found that the optimal number of cores per executor for better HDFS I/O
throughput is 5. We used this number in the spark-submit when we created the step
for our application.

In Linux the OOM killer will sacrifice processes that take up large amount of
memory in order to free resources for the system, so we cannot assign 100%
of the resources of every node in the cluster for our executors. This will
probably result to losing some of our executors during the runtime which is
going to slow down the cluster. We decided to leave 2GB unallocated for the
executors so that the system has enough for its processes. Also we decided to
let one of the machine's cores free for the OS and other processes that are
running to the nodes (HADOOP daemons).

Furthermore, the ``--executor-memory`` argument in ``spark-submit`` controls only
the executor's heap size but Yarn also introduces some memory overhead to every
memory executor. From Spark's documentation we have the following:


+------------------------------------+-----------------------------------------+--------------------------------------------------------------+
|Property Name                       |  Default                                | Meaning                                                      |
+------------------------------------+-----------------------------------------+--------------------------------------------------------------+
| spark.yarn.executor.memoryOverhead | executorMemory * 0.10, with minimum of  | The amount of off-heap memory (in megabytes)                 |
|                                    | 384MB                                   | to be allocated per executor. This                           |
|                                    |                                         | is memory that accounts for things like VM overheads,        |
|                                    |                                         | interned strings, other native overheads, etc.               |
|                                    |                                         | This tends to grow with the executor size (typically 6-10%)  |
+------------------------------------+-----------------------------------------+--------------------------------------------------------------+

From all of the above we have:

* A cluster of 20 (1 Application master + 1 Driver + 18 workers) c4.8xlarge
  (36 vCPUs, 60GB RAM) VMs.

* 1 core per node for the OS and other daemons and 5 cores per executor. So,
  (36 - 1)/(5) = 7 executors per machine
* 2 VMs were not used for calculations, so (20 - 2) * 7 = 126 executors totally

* 2GB for the OS and 10% for Yarn's memory overhead. So, (60-2)(7) * (1 - 0.1) = 7.45GB per executor


So the Spark step was created with the following command::

``spark-submit --deploy-mode cluster --master yarn --executor-cores 5 --num-executors 126 --executor-memory 7G --class main.ExampleSpark s3://bd.bucket.team10/lab1-solution_2.11-0.1.0-SNAPSHOT.jar``


We have also set ``maximizeResourceAlocation`` to ``true`` for our cluster. This
EMR-specific option calculates the maximum compute and memory resources
available for an executor on an instance in the core instance group and it sets
the corresponding ``spark-defaults`` using this information. We observed that this
option may slighlty change some of the options that we provided in the previous
command.


Results
=======

Our application processed the whole dataset (3.7TB) in 9 minutes.
