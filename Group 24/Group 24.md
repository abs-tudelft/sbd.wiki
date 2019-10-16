# Supercomputing for Big Data - Lab 2
#### Bianca Iancu (4930509), Gabriele Mazzola (4815505)


## Implementation Specifications

For scaling our application using the AWS cluster, we decided to use the Datasets and Dataframes implementation over the RDD one. The reason behind this choice is that, when processing up to about 60 GB in the previous lab, we noticed how the Dataset solution was definitely more efficient that the RDD one. Hence, since we are going to process 4.5 TB of data, we are confident that this choice is more optimal.



## Ganglia Setup

One of the initial steps carried out was setting up the SSH connection to the master node of the cluster, so that we could monitor the execution through the Apache History Server as well as the Ganglia dashboard.

The steps performed to setup the connections are as follows:

1. Adding inbound rule for SSH (port 22) to the security group.

2. Setting up an SSH tunnel to the master node using  dynamic port forwarding by following the instructions provided in the following guide: <https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-ssh-tunnel.html>

3. Configuring Proxy Settings for viewing websites hosted on the master node by following the instructions provided here: <https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-connect-master-node-proxy.html>

4. Once these steps were carried out, the different ports of the master node could be easily accessed through the Chrome browser in which we installed the FoxyProxy extension.

## JAR parameters and scaling technique
In order to be able to able to run our application within the EMR cluster, we upload the **.jar** file (packaged with **sbt**) containing our code to a **s3** bucket, so that it can be accessed by our Spark application. This **jar** takes as input two arguments, namely two **S3** paths:
- The path to the GKG data, hosted on an **s3** bucket.  
- The path to an **s3** bucket for writing the output in **.json** format. 

These arguments are provided when creating a Spark Application Step within the EMR cluster.

In order to scale our application, we make use of wildcards when passing the first argument to the application. Since this contains the date and time for the data files, we can extract multiple files by replacing an exact date with the "**?**" wildcard. For example, consider the following two instances in the "**yyyyMMddhhmmss**" format:
1. `20150218??????`
2. `201502????????`

By using the "**?**" wildcard, in the first case we consider the data files only from 18th February 2015 (from all the hours). On the other hand, in the second case, we consider the data files from all the days from February 2015. Of course, using `20????????????` we can scale to the full dataset.


## Experiments
First of all, it is important to note that all the experiments presented in this section were run as a Spark Application in 'Cluster' mode. Additionally, for all the experiments, the cost was computed using the following formula: **(spot_instance_cost_per_hour/60) * elapsed_time * number_of_instances**.

For extensive visual results from Ganglia regarding the carried out experiment, refer to the Appendix.

We noticed that when we ran the application with an amount of data greater than the memory of the driver node, the application would fail. We figured out that this was due to the fact that in our initial code from lab 1 we used a 'collect' which was gathering the entire data in the driver node. Thus, to allow for the scalability of our application, we removed this line and allowed each node to save the JSON results in a distributed fashion into the S3 bucket.

For our initial experiments, in order to test whether our application scales well before running it on the entire dataset, we decided to experiment with **2 core nodes and one master**, all three of type **m4.large**. We chose this configuration because we were not working with large amounts of data and we did not see the necessity of using bigger and more expensive machines yet. The time periods we considered were 1 day, 2 days and 10 days (all from February 2015). The experimental results are included in the table below. 


The **m4.large** machine on AWS has the following characteristics:
- Spot instance hourly price: $0.019
- 2 vCPU
- 8 GiB memory
- 32 GiB storage

| Machines                                     | Time Period             | Input Size | Elapsed Time | Matching String for Data Path Files | Total Cost |
|----------------------------------------------|-------------------------|------------|--------------|-------------------------------------|------------|
| 1 master (m4.large),  2 core nodes (m4.large) | 1 day (February 2015)   | 135.5 MB   | 1.3 min      | `20150218??????`                    | $0.0012    |
| 1 master (m4.large),  2 core nodes (m4.large) | 2 days (February 2015)  | 5.5 GB     | 3.4 min      | `2015021???????`                    | $0.0032    |
| 1 master (m4.large),  2 core nodes (m4.large) | 10 days (February 2015) | 48.4 GB    | 20 min       | `201502????????`                  | $0.019     |

After testing the scalability of our application with a small number of machines and a lower amount of data, we performed further experiments while scaling at the same time both the amount of data, the number of machines and the complexity of the machines. The following table summarizes our experiments.

| Machines                                        | Time Period     | Input Size | Elapsed Time | Matching String for Data Path Files | Total Cost |
|-------------------------------------------------|-----------------|------------|--------------|-------------------------------------|------------|
| 1 master (m4.large) 4 code nodes (c4.8xlarge)    | ~ 1 year (2015) | 864.3 GB   | 4.8 min      | `2015??????????`                    | $0.0963    |
| 1 master (c4.8xlarge) 10 core nodes (c4.8xlarge) | All data        | 4.5 TB     |           **FAILED**   | `20????????????`                    |          **FAILED**  |
| 1 master (c4.8xlarge) 20 core nodes (c4.8xlarge) | All data        | 4.5 TB     | **FAILED**      | `20????????????`                    | **FAILED**    |

When running the above experiments we observed that the execution failed, both when using 10 and 20 core nodes of type c4.8xlarge. The reason was that the container was running beyond physical memory limits, as it can be seen below:
> Failing this attempt.Diagnostics: Container [pid=15660,containerID=container_1569915262030_0002_02_000001] is running beyond physical memory limits. Current usage: 1.4 GB of 1.4 GB physical memory used; 3.6 GB of 6.9 GB virtual memory used. Killing container.

After additional research, we have discovered that this was caused either by the number of cores per executor or by the size of the executors memory. In general, the problem had to do with how the application was using the machine's memory and cores resources. 

In order to deal with this and to use all the resources available in a cluster, we included the following configuration, which sets the `maximizeResourceAllocation` parameter to true:
> [
> {"classification":"spark","properties":{"maximizeResourceAllocation":"true"}}
> ]

As specified in the AWS documentation, this option "calculates the maximum compute and memory resources available for an executor on an instance in the core instance group. It then sets these parameters in the `spark-defaults` settings" [1].

After setting this parameter, we ran again the experiments with 10 and 20 c4.8xlarge core nodes. The results are recorded in the table below.

| Machines                                        | Time Period | Input Size | Elapsed Time | Matching String for Data Path Files | Total Cost |
|-------------------------------------------------|-------------|------------|--------------|-------------------------------------|------------|
| 1 master (c4.8xlarge) 10 core nodes (c4.8xlarge) | All data    | 4.5 TB     | 15 min       | '20????????????'                    | $0.8140    |
| 1 master (c4.8xlarge) 20 core nodes (c4.8xlarge) | All data    | 4.5 TB     | 8.2 min      | '20????????????'                    | $0.8495    |

As it can be observed, the requirements of the assignment (namely, running the application using 20 c4.8xlarge core nodes under 30 minutes and with less than 12 dollars) are met. However, in the next sections, we will discuss additional optimizations that we have performed.




## 'Cluster' and 'Client' execution modes
After running the execution of the program using the whole dataset (4.5 TB) we noticed, using Ganglia, how there was always a certain core node which was not using as many resources as the other 9 core nodes. We tried two different runs (which completed with the same exact runtime) and we verified again the same situation: 1 out of the 10 core machines (not necessarily the same exact machine across the different runs) was not using its resources for the computations. This can be seen in the following images, where we highlighted in purple the core node which did not fully use its resources.

![](https://i.imgur.com/6m9Oj6Z.png)


Therefore, we investigated and we found an answer in the deploy mode of spark, which can be either "**cluster**" or "**client**". 
> Source: https://www.quora.com/What-are-spark-deployment-modes-cluster-or-client
- **Cluster** mode: the driver daemon is run inside the cluster. 
Here you will have to reserve some resources for the driver daemon process as it will be running in your cluster.
	
- **Client** mode: the driver daemon runs in the machine through which you submit the spark job to your cluster. 
	In client mode you don't want to reserve any resource from your cluster for the driver daemon.
	
For this reason, we understood the reason behind the "idle" core node was the fact that we were running the spark application in "cluster" mode. Therefore, we decided to try to run it as "client" to fully use all the resources of the 10 core nodes.

> Source: https://aws.amazon.com/blogs/big-data/submitting-user-applications-with-spark-submit/

According to the AWS documentation, only when running the application in **cluster mode** is it allowed to point to the **.jar** file using a **s3** URL. In the case of running in **client mode** it is required to store the **.jar** file locally on the master node, and then point to it using a local path. 

We list here the steps we followed:

1. Establish an SSH connection to the master node, as explained previously in this blog post.
2. Copy the packaged jar file into a folder which will be visible from the spark application:
    - By investigating the output of a couple of erroneous runs, we understood a good path for our jar files would be `/mnt/var/lib/hadoop/jar_files/`, where we manually created the final "**jar_files**" directory.
    - Once we navigated to the above-mentioned location (using the SSH terminal), we imported the **.jar** file from our **s3** bucket to the location by running: `aws s3 cp s3://<path-to-jar-folder>/<jar-file-name>.jar ./`
3. Launch the job using the following command:
`spark-submit --deploy-mode client --class mazzolaiancu.sbd.lab1.DsDf ../../jar_files/jar_with_args.jar s3://<path-to-data> s3://<path-to-s3-bucket>/<path-to-result-folder>`   , composed of the following arguments:
    - `--deploy-mode client`: run the application in **client mode**.
    - `--class mazzolaiancu.sbd.lab1.DsDf`: specify which class is to be run
    - `../../jar_files/jar_with_args.jar`: master node local path to the **.jar** file of the application, which we stored on the master node through an SSH terminal.
    - `s3://<path-to-data>`: specify the **s3** bucket where the data lies. `<path-to-data>` is the string containing question marks to match a specific pattern of input files.
    - `s3://<path-to-s3-bucket>/<path-to-result-folder>`: specify the **s3** bucket where to write the json output files.
    
After setting up, we ran again the configurations with both 10 and 20 c4.8xlarge executors in 'Client' mode. The results are presented in the following table.

| Machines                                        | Time Period | Input Size | Elapsed Time | Matching String for Data Path Files | Total Cost |
|-------------------------------------------------|-------------|------------|--------------|-------------------------------------|------------|
| 1 master (c4.8xlarge) 10 executors (c4.8xlarge) | All data    | 4.5 TB     | 14 min       | `20????????????`                    | $0.7597    |
| 1 master (c4.8xlarge) 20 executors (c4.8xlarge) | All data    | 4.5 TB     | 7.9 min      | `20????????????`                    | $0.8184    |

In the image below, we show the load of the 11 machines when running in **client** mode. We no longer have our "idle" core machine, and this also results in an improvement of both runtimes, as it can be seen from the table above.

![](https://i.imgur.com/NOJNlgl.png)


## Intermediary Evaluation
As defined in the first assignment, our evaluation metric is the **price-performance ratio**: `price/performance = price * runtime`.
If we had to choose the best configuration so far according to this metric, that would be the configuration with 20 cores of type c4.8xlarge ran in 'Client' mode. It is important to notice how if we had only optimized for the cost, the configuration with 10 cores ran in 'client' mode would have been better, as it costs $0.7597 compared to $0.8184 for the 20 core nodes. 
However, considering our metric and taking into account the runtime as well, we can find out that the configuration with 20 cores is actually the most optimal one so far, as:
    - 10 executors: price * runtime = 0.7597 * 14 = **10.6358**
    - 20 executors: price * runtime = 0.8184 * 7.9 = **6.46536** 
    
## Number of Executors Optimization
The first thing we noticed by looking at the resources usage in the previous runs was that we were not fully using the CPU. In fact, the CPU usage was around 70% in the worker nodes. Intuitively, we wanted to try to increase the number of executors, so that we would use more CPU in each node, leading to a shorter runtime.
By accessing [2] we got an understanding of how the executor memory is organized. As explained in [2], there are multiple memory compartments in the executor container. Thus, in order to run the tasks efficiently, these compartments should be properly configured. By using the calculations explained in [2], we obtained the following values for the configuration parameters:
    - Number of virtual cores to use for the driver and the executors (`spark.driver.cores`, `spark.executor.cores`): 5
    - Size of memory to use for the driver and the executors (`spark.executor.memory`, `spark.driver.memory`): 7 GB
    - Size of the memory overhead for the driver and the executors (`spark.yarn.executor.memoryOverhead`, `spark.yarn.driver.memoryOverhead`): 1 GB
    - Number of executors (`spark.executor.instances`): 139
    - Default number of partitions in resilient distributed datasets (`spark.default.parallelism`): 1390
    
Therefore, considering these parameters values, we have used the following configuration:
>[ 
>   { 
>      "classification":"spark",
>      "properties":{ 
>      "maximizeResourceAllocation":"false"
>      }
>   },
>{ 
>      "Classification":"spark-defaults",
>      "Properties":{ 
>         "spark.dynamicAllocation.enabled":"false",
>         "spark.driver.memory":"7000M",
>         "spark.executor.memory":"7000M",
>         "spark.executor.cores":"5",
>         "spark.executor.instances":"139",
>         "spark.yarn.executor.memoryOverhead":"1000M",
>         "spark.yarn.driver.memoryOverhead":"1000M",
>         "spark.default.parallelism":"1390"
>      }
>   }
>]


The results obtained by using this configuration are represented in the table below:
| Machines                                        | Time Period | Input Size | Elapsed Time | Matching String for Data Path Files | Total Cost |
|-------------------------------------------------|-------------|------------|--------------|-------------------------------------|------------|
| 1 master (c4.8xlarge) 20 executors (c4.8xlarge) | All data    | 4.5 TB     | 6.5 min      | `20????????????`                    | $0.6807    |

As it can be observed from the runtime, this is our best achieved performance.

In the figure below we show the load of the 21 machines when running with the aforementioned configuration. Indeed, by looking at the corresponding charts in the Appendix, we increased the CPU usage from 70% to 80%, which explains our shorter execution time.

![](https://imgur.com/631ceUg.png)

## Final Evaluation

Considering that by optimizng the number of executors we have obtained our best performance, we can now analyze our final evaluation.

The value of our considered evaluation metric for 20 core instances with optimized number of executors is the following: price * runtime = 0.6807 * 6.5 = **4.4246**

This value is indeed smaller than the ones obtained in the intermediary evaluation, concluding that using 20 core instances with optimized number of executors results in the configuration with the best performance.


## References
[1] AWS Documentation. Accessed on 07.10.2019. Retrieved from: https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/
[2] AWS Documenation. "Best practices for successfully managing memory for Apache Spark applications on Amazon EMR". Accessed on 12.10.2019. Retrieved from: https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/


## Appendix

### Ganglia charts for 10 core nodes (**CLUSTER** mode)

#### All Machines
![](https://i.imgur.com/qlVtg7q.png)


---

#### Master node
![](https://i.imgur.com/sNNOcam.png)



---

#### 'Idle' Core Node
![](https://i.imgur.com/GmIQqrl.png)



---

#### 'Normal' Core Node
![](https://i.imgur.com/oux2u8W.png)



---
#### Aggregated Chart
![](https://i.imgur.com/vfp4Fkz.png)






---

### Ganglia charts for 10 core nodes (**CLIENT** mode)

#### All Machines
![](https://i.imgur.com/zjMZq1R.png)



---

#### Master node
![](https://i.imgur.com/JCMeP2F.png)



---
#### 'Normal' Core Node
![](https://i.imgur.com/yhLLHIF.png)




---
#### Aggregated Chart
![](https://i.imgur.com/u5y5BoR.png)

### Ganglia charts for 20 core nodes (with optimized number of executors)
 
#### Master Node

![](https://imgur.com/R2Hb1VK.png)

#### Core Node

![](https://imgur.com/qkTlDRc.png)

#### Aggregated Chart

![](https://imgur.com/ctNjQV5.png)