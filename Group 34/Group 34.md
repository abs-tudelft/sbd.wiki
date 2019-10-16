# Supercomputing for Big Data Lab 2

Vincent van Rijn, 4961471 and Ryan van Leenen, 4453530

The entire dataset should be processed in under 30 minutes using 20 c4.8xlarge instances. We decided to use our DataFrame implementation as it was likely to be the fastest one of our two implementations (read\_csv is supposedly a lot faster than TextFile). After some testing on smaller subsets of the entire dataset, we ran our application on the entire GDELT dataset. This resulted in 25 minutes of total processing time. Although we were already happy with this, as it is under 30 minutes, we set out to optimize this processing time, which eventually resulted in an execution time of 7 minutes.

**General Setup:**

The hardware usage during our initial run looked like this (graphs are from Ganglia):

It is clear that the hardware is not optimally used, as CPU usage is at around 10% and memory usage way below the total available memory. We made the following changes to the parameters passed:

![img1](https://i.imgur.com/QSGdJBY.png)

![img2](https://i.imgur.com/Edwb89I.png)


- We set the amount of executors per core to 3, with one still having 2 for the application master, since that one needs some resources its own tasks.
- We set the amount of executor cores to 12, since we had a total of 60 executor and we wanted 5 executors per core, since we expected that amount of parallelism. This increased network throughput as well.
- We set the amount of memory for the executors to 16GB, and for the driver to 10GB. This is because we had 60GB per node, for 3 executors per node means 20GB per executor. This should also include some overhead so we took 16GB, with some extra space in the driver since it requires resources of its own.

This was done following the guide here: [https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/](https://blog.cloudera.com/how-to-tune-your-apache-spark-jobs-part-2/). We tried tuning these parameters plenty of times but the settings mentioned above seemed to be optimal. This reduced the running time from 25 minutes to 11 minutes. The CPU usage graph started to look much better already, as is shown in the following figure.

![img3](https://i.imgur.com/YA2RmJg.png)

The next optimization we applied was using the KryoSerializer package instead of the standard Java Serializer, since it is supposed to be significantly faster and more compact. We decided to apply this optimizer because most of the time was consumed by downloading and reading in data (as indicated by a high network usage and still relatively low CPU/IO usage). Using the KryoSerializer we were able to bring down total running time to only 7 minutes. We got this performance improvement idea from [https://spark.apache.org/docs/latest/tuning.html](https://spark.apache.org/docs/latest/tuning.html)

That same guide also mentions the potential benefits of caching data. Optimizing cache usage in general is a good idea, we thought. We then however realized that our operations is just one sequence of operations, never reusing any old data, making it impossible to improve performance using a cache.

**Current bottlenecks**

Upon closer inspection of the Ganglia graphs, we noticed that the application has an almost constant amount of network activity and as soon as the network activity starts dropping, the application finishes really quick. This means that most of the time, the application is still only retrieving the data from a server, and that this data-transfer is the bottleneck of the application. Other options to further increase the application performance would be to provision instances with a higher bandwidth cap, as c4.8xlarge instances have a maximum network bandwidth of 10Gbit/s.

![img4](https://i.imgur.com/xrF4lKP.png)


We tried deploying a cluster with c5n.4xlarge instances, as these instances have a higher maximum network bandwidth, but unfortunately these instances either never got provisioned, or got almost as soon as they were provisioned. Then, after around 1.5 hours of trying to provision instances for the cluster, AWS terminated the entire cluster altogether with a bootstrap failure. After this incident, the same bootstrap failures occurred whenever we tried to deploy a cluster with c4.8xlarge instances. This made it impossible for us to either verify our suspicion of being able to reach lower total time using instances with a higher network.

**Conclusion**

We have spent quite a lot of time tweaking parameters, only to find out they have no effect at all on the performance. Another thing we have spent quite some time on is waiting for AWS to start up clusters (as described in the bottlenecks section, it sometimes took over an hour only for AWS to fail the entire cluster) and waiting for AWS to write the output of our application a file. Things to possibly look further into would be optimizing the YARN configuration (optimizing cluster resource allocation) and reducing garbage collection overhead (as described in the Spark performance tuning guide), but overall we are pleased with our total running time of 7 minutes.