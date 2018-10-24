# Code improvements from Lab 1

  - removing some redundant mapping and filtering operations from the
    original implementation

  - changing the DATE column to dateFormat, thus allowing easier
    handling

  - replacing selection and filtering of DATE and AllNames columns by an
    SQL query which is performed faster by Spark SQL (SQL)

  - changing the default Spark SQL optimizer - there is not much to
    optimize (CBO-Optimizer)

  - removing the rank column from the top-10 per date final DataFrame -
    however, Ints stored in the rank column do not have a large
    footprint compared to counts and DATEs (NoRank)

  - find another way of retrieving the top-10 per date, avoiding window
    functions and the required partitioning - unfortunately we didn’t
    find a simpler way to do this

  - caching - it is more expensive than the operations we perform on the
    data (Caching)

  - converting the DATE column to Ints - the join operations needed to
    correlate Ints and their corresponding DATES are more expensive than
    handling DATES (IntsIDs)

  - after testing, only the top 3 points were incorporated in the
    implementation

  - the table below presents execution time in minutes, for
    incorporating just one potential optimization. Implementation with
    removed redundant operations serves as the baseline. A cluster of 5
    c4.8xlarge worker nodes and a m4.large master node was utilized and
    run in client
mode

| \#Segments | Baseline | NoRank | CustomEncoder | Caching | IntsIDs | CBO-Optimizer | SQL |
| :--------: | :------: | :----: | :-----------: | :-----: | :-----: | :-----------: | --- |
|     1k     |   3.0    |  3.0   |      3.0      |   2.8   |   3.3   |      2.7      | 3.0 |
|    10k     |   4.3    |  4.7   |      4.5      |   5.6   |   5.8   |      4.7      | 4.4 |

# Spark tuning

  - Data serialization - used a custom Kryo encoder, no effect as Spark
    runtime probably generates the same (CustomEncoder)

  - Memory tuning - using only primitive data types and avoiding nested
    data structures

  - Garbage collection - we mitigated garbage collection, by reducing
    the memory allocated to each executor (as suggested in this
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html),
    too much memory leads to excessive garbage collection delays)

  - Configuring number of cores, executors and executor memory -
    critical to fully utilize the deployed cluster. For a very good
    overview of the method we used for this step, you may refer to this
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html).
    Basically, each executor is a JVM and the number of cores per
    executor corresponds to the number of tasks the executor will
    concurrently execute. Keep in mind that only the worker nodes need
    to be considered in the calculations (refer to the previous
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html)).
    The following table presents the measured execution time in minutes
    for different confugurations of the deployed cluster of 5 c4.8xlarge
    worker nodes and a single m4.large master
node

|    Type    | \#workers | segments | num\_cores | num\_executors | Memory(GB) | Time(min) |
| :--------: | :-------: | :------: | :--------: | :------------: | :--------: | :-------: |
| c4.8xlarge |     5     |    1k    |     5      |       34       |     7      |    3.3    |
| c4.8xlarge |     5     |   10k    |     5      |       34       |     7      |    4.9    |
| c4.8xlarge |     5     |    1k    |     8      |       21       |     13     |    3.3    |
| c4.8xlarge |     5     |   10k    |     8      |       21       |     13     |    5.3    |
| c4.8xlarge |     5     |    1k    |     32     |       4        |     54     |     3     |
| c4.8xlarge |     5     |   10k    |     32     |       4        |     54     |    5.5    |

  - Configuring number of shuffle partitions and level of parallelism -
    we changed the default partition size from 64MB to 128MB to reduce
    scheduler delays, whereas the level of parallelism was configured by
    considering 2 tasks per physical CPU core in the cluster

# Cluster configuration

  - Always run in client mode, to utilize all the deployed worker nodes

  - All scalability experiments, including the aforementioned ones for
    code optimizations and tuning Spark, but also the final program’s
    behavior, for processing 1000 and 10000 segments, were performed on
    two clusters:
    
      - single m4.large as a master node and 5 c4.8xlarge worker nodes
    
      - 10 m4.large instances, one as the master and rest as worker
        nodes

  - Proposed solutions
    
      - cluster of 20 c4.8xlarge worker nodes and a single m4.large
        instance as a master node, utilized with Spark’s default as well
        as with our own configuration. Processed the entire dataset in
        approximately 8 minutes leading to a respective Cost Per Segment
        (CPS) of \(1.1\cdot 10^{-5} \$\). For the extraction of CPS we
        used the EC2 spot pricelist; mulitplied the price per hour for
        each instance with the execution time and divided by the number
        of segments. Regarding our own configuration, we set the number
        of cores to 5 to maximize throughput, the number of executors to
        139 and the allocated memory per executor to 7GB. Additionally,
        the number of shuffle partitions were set to 28906 for a
        partition size of 128MB and the level of parallelism to 1440 (2
        tasks per CPU core)
    
      - cluster of 20 c4.4xlarge worker nodes and a single m4.large
        instance as a master node. Processed the entire dataset in 14
        minutes, leading to a respective CPS of \(9.5\cdot10^{-6} \$\).
        Hence, lower cost per segment but still processing time below
        the aim of 30 minutes. Number of cores were again set to 5,
        number of executors to 59, the memory per executor to 9GB.
        Shuffle partitions were kept the same, whereas the parallelism
        was adjusted to 640 (2 tasks per CPU core)

![Figure 1: Cluster overview comparison for processing the entire
dataset, for the first proposed solution - first component of each graph
corresponds to Spark’s default configuration and second to Spark’s
tuning we applied. Despite having the same execution time, the reduced
cluster’s workload is prominent, achieved by increasing the intra-JVM
parallelism](https://i.imgur.com/uy31kzC.png)

# Conclusion

We tried all possible optimizations proposed in Spark’s Tuning guide and
other online sources, but only a handful of them proved successful. This
fact leads us to believe that having a good enough implementation is
difficult to improve upon. However, there are some things that we did
not had time to complete and may boost performance. These are making
sense of advanced garbage collection statistics, Spark’s dynamic
allocation and the optimal operations that perform a group by Date and
return the top 10 topics per group based on count.

# Code improvements from Lab 1

  - removing some redundant mapping and filtering operations from the
    original implementation

  - changing the DATE column to dateFormat, thus allowing easier
    handling

  - replacing selection and filtering of DATE and AllNames columns by an
    SQL query which is performed faster by Spark SQL (SQL)

  - changing the default Spark SQL optimizer - there is not much to
    optimize (CBO-Optimizer)

  - removing the rank column from the top-10 per date final DataFrame -
    however, Ints stored in the rank column do not have a large
    footprint compared to counts and DATEs (NoRank)

  - find another way of retrieving the top-10 per date, avoiding window
    functions and the required partitioning - unfortunately we didn’t
    find a simpler way to do this

  - caching - it is more expensive than the operations we perform on the
    data (Caching)

  - converting the DATE column to Ints - the join operations needed to
    correlate Ints and their corresponding DATES are more expensive than
    handling DATES (IntsIDs)

  - after testing, only the top 3 points were incorporated in the
    implementation

  - the table below presents execution time in minutes, for
    incorporating just one potential optimization. Implementation with
    removed redundant operations serves as the baseline. A cluster of 5
    c4.8xlarge worker nodes and a m4.large master node was utilized and
    run in client
mode

| \#Segments | Baseline | NoRank | CustomEncoder | Caching | IntsIDs | CBO-Optimizer | SQL |
| :--------: | :------: | :----: | :-----------: | :-----: | :-----: | :-----------: | --- |
|     1k     |   3.0    |  3.0   |      3.0      |   2.8   |   3.3   |      2.7      | 3.0 |
|    10k     |   4.3    |  4.7   |      4.5      |   5.6   |   5.8   |      4.7      | 4.4 |

# Spark tuning

  - Data serialization - used a custom Kryo encoder, no effect as Spark
    runtime probably generates the same (CustomEncoder)

  - Memory tuning - using only primitive data types and avoiding nested
    data structures

  - Garbage collection - we mitigated garbage collection, by reducing
    the memory allocated to each executor (as suggested in this
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html),
    too much memory leads to excessive garbage collection delays)

  - Configuring number of cores, executors and executor memory -
    critical to fully utilize the deployed cluster. For a very good
    overview of the method we used for this step, you may refer to this
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html).
    Basically, each executor is a JVM and the number of cores per
    executor corresponds to the number of tasks the executor will
    concurrently execute. Keep in mind that only the worker nodes need
    to be considered in the calculations (refer to the previous
    [article](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html)).
    The following table presents the measured execution time in minutes
    for different confugurations of the deployed cluster of 5 c4.8xlarge
    worker nodes and a single m4.large master
node

|    Type    | \#workers | segments | num\_cores | num\_executors | Memory(GB) | Time(min) |
| :--------: | :-------: | :------: | :--------: | :------------: | :--------: | :-------: |
| c4.8xlarge |     5     |    1k    |     5      |       34       |     7      |    3.3    |
| c4.8xlarge |     5     |   10k    |     5      |       34       |     7      |    4.9    |
| c4.8xlarge |     5     |    1k    |     8      |       21       |     13     |    3.3    |
| c4.8xlarge |     5     |   10k    |     8      |       21       |     13     |    5.3    |
| c4.8xlarge |     5     |    1k    |     32     |       4        |     54     |     3     |
| c4.8xlarge |     5     |   10k    |     32     |       4        |     54     |    5.5    |

  - Configuring number of shuffle partitions and level of parallelism -
    we changed the default partition size from 64MB to 128MB to reduce
    scheduler delays, whereas the level of parallelism was configured by
    considering 2 tasks per physical CPU core in the cluster

# Cluster configuration

  - Always run in client mode, to utilize all the deployed worker nodes

  - All scalability experiments, including the aforementioned ones for
    code optimizations and tuning Spark, but also the final program’s
    behavior, for processing 1000 and 10000 segments, were performed on
    two clusters:
    
      - single m4.large as a master node and 5 c4.8xlarge worker nodes
    
      - 10 m4.large instances, one as the master and rest as worker
        nodes

  - Proposed solutions
    
      - cluster of 20 c4.8xlarge worker nodes and a single m4.large
        instance as a master node, utilized with Spark’s default as well
        as with our own configuration. Processed the entire dataset in
        approximately 8 minutes leading to a respective Cost Per Segment
        (CPS) of \(1.1\cdot 10^{-5} \$\). For the extraction of CPS we
        used the EC2 spot pricelist; mulitplied the price per hour for
        each instance with the execution time and divided by the number
        of segments. Regarding our own configuration, we set the number
        of cores to 5 to maximize throughput, the number of executors to
        139 and the allocated memory per executor to 7GB. Additionally,
        the number of shuffle partitions were set to 28906 for a
        partition size of 128MB and the level of parallelism to 1440 (2
        tasks per CPU core)
    
      - cluster of 20 c4.4xlarge worker nodes and a single m4.large
        instance as a master node. Processed the entire dataset in 14
        minutes, leading to a respective CPS of \(9.5\cdot10^{-6} \$\).
        Hence, lower cost per segment but still processing time below
        the aim of 30 minutes. Number of cores were again set to 5,
        number of executors to 59, the memory per executor to 9GB.
        Shuffle partitions were kept the same, whereas the parallelism
        was adjusted to 640 (2 tasks per CPU core)

![Figure 1: Cluster overview comparison for processing the entire
dataset, for the first proposed solution - first component of each graph
corresponds to Spark’s default configuration and second to Spark’s
tuning we applied. Despite having the same execution time, the reduced
cluster’s workload is prominent, achieved by increasing the intra-JVM
parallelism](https://i.imgur.com/uy31kzC.png)

# Conclusion

We tried all possible optimizations proposed in Spark’s Tuning guide and
other online sources, but only a handful of them proved successful. This
fact leads us to believe that having a good enough implementation is
difficult to improve upon. However, there are some things that we did
not had time to complete and may boost performance. These are making
sense of advanced garbage collection statistics, Spark’s dynamic
allocation and the optimal operations that perform a group by Date and
return the top 10 topics per group based on count.
