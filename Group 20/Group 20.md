_ET4310 - Group 20 - Matti Dreef & Pim Verton_

# The algorithm in question
The core of the program contains 3 narrow map operations and 2 wide reduce and group operation. The code shown below is from the RDD implementation for its readability, while the DataSet implementation has been used in most benchmarks for its performance.

        val rddCount = rddNames
            .flatMap(x => x._2.map(n => ((x._1, n), 1)))  // Flatten input, use (date,name) as key
            .reduceByKey(_ + _)                           // Count unique (date,name) pairs
            .map(x => (x._1._1, (x._1._2, x._2)))         // Remap to (date,(name,count))
            .groupByKey()                                 // Group by date
            .map(x => (x._1, x._2                         // Sort (name,count) pairs on count
                .toSeq                                    // // https://alvinalexander.com/scala/how-to-sort-map-in-scala-key-value-sortby-sortwith
                .sortWith(_._2 > _._2)                    // Sort descending
                .take(10)                                 // Take top 10
            ))


# Scaling up and out

After failing a few initial attempts, the first benchmarks have been done using 2 `m4.large` nodes for processing. Analyzing the whole month of February 2015 (954 segment files) took 11 and 9 minutes for the RDD and DataSet implementation, respectively. Seemingly having everything set up and working properly, we were ready to scale up to more powerful processing nodes.

The goal was to use the beefy `c4.8xlarge` machines. However, attempting to use these resulted in an unwelcome message: "Service role EMR_DefaultRole has insufficient EC2 permissions." And indeed, as the AWS Educate FAQ states there is a limited selection of machines, which does not include the `c4.8xlarge`. To still be able to get some idea of possible performance, the `c4.xlarge` machine was used. Based on its name and specifications, this is simply 1/8 of the required machine, in the ideal case delivering 1/8 the performance (or even slighty more, due to reduced overhead).

Still analyzing February 2015, 2 `c4.xlarge` computation nodes reduced the computation time to 4.7 minutes. Scaling out to 3 and 4 nodes recuded this further to 2.7 and 2.0 minutes, respectively. Trying to scale to 5 processing nodes resulted in yet another unwelcome message: "The requested number of spot instances exceeds your limit." Where exactly this limit comes from is unknown, as most documentation mentions a maximum of 20 machines.

Having (apparently) reached our allowed limits, we figured a support ticket could help us out, as also suggested on multiple occasions. Here however, we received a final unwelcome message:

![An error occured when we tried to process your request. You don't have the
necessary IAM permissions to view that support case. Please view the Support
documentation to address this issue.](./Group%2020/support_error.jpg)


# An estimation attempt

Failing to obtain the necessary resources for the complete benchmark, we can still make a ballpark estimate by scaling the current results. Assuming that the `c4.8xlarge` nodes do indeed deliver 8x the performance of the `c4.xlarge` nodes, the complete configuration can be estimated to be, under ideal circumstances, (20&ast;8)/(4&ast;1) = 40x faster.

Meanwhile, while increasing the segment count on the working configuration, an interesting observation was made.

| Segments | Time (min) | Segments/min |
| -------- | ---------- | ------------ |
| 954      | 2          | 477          |
| 2974     | 5.9        | 504          |
| 8651     | 15         | 577          |

The performance actually increases with an increasing segment count! This superlinear scaling is promising for scaling to the full dataset, which consists of a total of 143435 segments. With the current highest performance, the full dataset would take just over 4 hours. However, there is a potential 40x speedup using the required hardware. With ideal scaling, this cluster could potentially analyze the whole dataset in a mere 6 minutes. Real-world performance would likely be lower due to limited scaling performance

# Hardware trade-offs

Within the space of available hardware, a few different setups were tried. Each was made to process first a small, then a larger dataset. Each had the same master node, an `m4.large`. The results are below.

|    Cores      | Time for 954 segments | Total cost ($) | Segments/min | Time for 8651 segments | Total cost ($) | Segments/min |
| -----------   | --------------------- | -------------- | ------------ | ---------------------- | -------------- |------------- |
| 2 `c4.xlarge` | 4.7                   | 0.016          | 203          | 43                     | 0.150          | 201          |
| 3 `c4.xlarge` | 2.7                   | 0.013          | 353          | 22                     | 0.108          | 393          |
| 4 `c4.xlarge` | 2.0                   | 0.013          | 477          | 15                     | 0.095          | 577          |

It can be seen that the two-core setup did not have a significant increase in segments processed per minute. This is a good indication that that setup is data-saturated already at a problem size of 1k segments, while the 3 and 4 core setups aren't.

When comparing just the larger problem size(8651 segments), the following table can be made to get a view of their total cost.

|    Cores      | Cost ($/h) | Processing time (min) | Total cost ($) | Segments/min | Cost &ast; delay ($ &ast; min) |
| ------------- | ---------- | --------------------- | -------------- | ------------ | ------------------------------ |
| 2 `c4.xlarge` |   0.210    | 43                    | 0.150          |  201         | 6.47                           |
| 3 `c4.xlarge` |   0.295    | 22                    | 0.108          |  393         | 2.38                           |
| 4 `c4.xlarge` |   0.380    | 15                    | 0.095          |  577         | 1.43                           |

Obviously, there's a trade-off between two main cost components: the time taken to process a certain number of segments, and the cost in amazon credits to occupy a certain hardware configuration for that amount of time.
An easy way to take both into account is by multiplying them together. This generates a single, convenient number to compare different hardware setups. We call this number the cost-delay product. Generally, the lower this number, the better the hardware setup.

From this data, it can be seen that the more cluster cores we use, the better the cost-delay product. Presumably, this will start to level out at some point where adding more nodes to the cluster simply decreases processing time proportionally to the increase in cost.
As the number of nodes increases, so would the required overhead in terms of the master node's processing power and the network's throughput. This would likely cause the cost-delay product to start to increase again, creating an optimum at the minimal cost-delay product.

# Closing comments

While the required benchmarks have not been run, we have still attempted to produce a meaningfull performance estimate. It is of course very unfortunate that we have not been able to fulfill the requirements, but we had only limited control over the problems we encountered. While performance scaling can be unpredictable with the limited measurements we have, we believe that based on the current observations and assumptions the estimate is a low but realistic time. However, whether this will also be the most cost-effective method remains a point of discussion.

---

# Post scriptum

Being denied access to the required hardware on our own accounts, an account provided by the TAs has been used instead. On this account, the required hardware (20x `c4.8xlarge` machines) could be obtained and the application could run unmodified up to the second to last benchmark, at which point memory issues were encountered. First we tried to fix this by modifying the code to use less memory, however this did not result in any improvements. Next, configuration options for `spark-submit` were changed, and in the end changing the `spark.driver.memory` option from 1G to 2G let the final complete benchmark run as well, in a mere 5.1 minutes! Coming back to our initial doubt on the cost-effectiveness of further scaling, we can now say that the superlinear scaling observed for the smaller clusters continues all the way up to the final benchmark. A satisfying result after all!

| Cost ($/h)   | Total cost ($) | Segments | Time (min) | Segments/min | Cost&ast;Delay ($&ast;min) |
| ------------ | -------------- | -------- | ---------- | ------------ | -------------------------- |
|	12.04      | 0.18           | 2974     | 0.9        | 3244         | 0.17                       |
|	12.04      | 0.22           | 8651     | 1.1        | 7865         | 0.24                       |
|	12.04      | 0.36           | 30107    | 1.8        | 16726        | 0.65                       |
|	12.04      | 1.02           | 143435   | 5.1        | 28125        | 5.22                       |
