# Lab 2 Assignment 
## Group 18 : André Reis and Inês Gomes

The goal of this second assignment was to scale up the first assignment application using Amazon Web Services to process the entire GDelt dataset.

### The code

Since our RDD implementation was the most efficient at the the first lab, we decided to scale it now. Our only change to the initial code was to replace *lists* by **arrays**. This change was very important because *arrays* are more efficient as they are easy to deserialize and easy to use with distributed systems. Since *arrays* use *MemCopy*, the deserialization will be quicker and more efficient. As *lists* are *linked lists*, the application will proceed to execute all operations on the same node, losing all the idea of a distributed system.

### The cluster

Our cluster had 1 master core node of the type **m4.large** and 20 slave core nodes of the type **c4.8xlarge**, as expected.

### Optimizations

All type of optimizations that we tried weren't good enough to apply to our solution. However, we'll explain what kind of optimization we've tried and why they did not work.

1. Deploy mode

Although we're supposed to use the *cluster* deploy mode at this lab, we tried to deploy in *client* mode in order to verify if it had any advantage, mainly concerning the *bandwidth* bottleneck. However, we did not succeed as we'd errors on AWS. 

2. Tuning Yarn/Spark configuration flags

We tried to do some flags combinations in order to optimize our cluster and improve our costs. The flags tried were:

* *num-executors* : controls the number of executors requested;
* *executor-cores*: controls the number of cores to use on each executor;
* *executor-memory*: controls the amount of memory to use per executor process.

These flags were used with calculated options according to our cluster. However, none of these flags optimized our application performance as it took more time to execute and it brought more bottlenecks, i.e. CPU and memory were not fully used and most of the time master was working alone.

### Blotlenecks

We thought that our only final solution *bottleneck* was the **bandwidth** in order to execute the *reduceByKey*.

### Final Results

Our final application ran in **12 minutes** with an approximated cost of **2$**.
