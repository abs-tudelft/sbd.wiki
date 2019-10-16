# Group 2
[![Config !](https://img.shields.io/badge/Base%20Config-1x%20c4.8xlarge%2019x%20c4.8xlarge-1abc9c.svg)]() [![Runtime](https://img.shields.io/badge/Runtime-4:13-orange.svg)]() [![Cost](https://img.shields.io/badge/Cost%20Per%20Hour-$31.82-orange.svg)]() [![Metric](https://img.shields.io/badge/Custom%20Metric-134.690-orange.svg)]()
[![Config !](https://img.shields.io/badge/Chosen%20Config-1x%20c5.2xlarge%2040x%20c5.4xlarge-1abc9c.svg)]() [![Runtime](https://img.shields.io/badge/Runtime-3:33-<COLOR>.svg)]() [![Cost](https://img.shields.io/badge/Cost%20Per%20Hour-$27.54-<COLOR>.svg)]() [![Metric](https://img.shields.io/badge/Custom%20Metric-94.724-<COLOR>.svg)]()
## DataFrame
According to the results obtained during lab 1, we found that the DataFrame implementation shows better scaling abilities, which is most likely due to the under-the-hood optimizations and memory management improvements offered by the Spark API. For this reason, we chose our DataFrame implementation to be the experiment vehicle in Lab 2.
## Target Metric
In Lab 1 we have chosen our metric to be (total execution time[minutes])*(total cost in USD), so it reflects both execution time and cost in a healthy way, resulting in solutions that are "best bangs for the buck".

## Optimizations Strategies
Regarding the cloud execution there are two possible ways to optimize the overall efficiency of the application. By optimizing the application itself and by optimizing the cluster.

Since we've chosen the DataFrame implementation, trying new serializers (like Kryo) or new shuffling algorithms was off the table. On the other hand, the shuffled data was insignificant (44GiB) compared to the whole dataset (4.1TiB), so even with significant reduction in the shuffled data wouldn't result in significant decrease in execution time.

We focused mostly on the cluster configuration at AWS, because we were satisfied with the overall performance of the DataFrame implementation and with the available tools it was straightforward to spot the potential bottlenecks of the utilized computing cluster. According to our target compound metric and the identified bottlenecks, key areas were recognized where improvements could be made in perspective of the baseline configuration.
## AWS Configurations
### Baseline Configuration (20 x c4.8xlarge)
As shown in the table below, the average CPU utilization of the cluster was around 70\%, and the peak network utilization was 23.2GB/s. Since the memory was not fully utilized (~30\%) and there was no permanent storage usage, we concluded that the setup might have a network IO bottleneck.

|                        | Base Configuration       |
|------------------------|--------------------------|
| Master Instance        | 1x c4.8xlarge            |
| Core Instance          | 19x c4.8xlarge           |
| # CPU's                | 36 x 19 = 684            |
| Memory                 | 60 x 19 = 1140 GB           |
| Network                | 10 Gb/s               |
| Network per Core       | 0.278 Gb/s            |
| Execution time         | 4:13 seconds                    |
| CPU Utilization        | Avg. 80%                 |
| Network Utilization    | 184 / 190 * 100 = 97%    |
| Memory Utilization     | 0.4T / 1.14T * 100 = 35% |
| Price Per Hour (Master/Core)        | $1.591/$1.591                   |
| Target Compound Metric | 4.217 * 20 * 1.591 = 134.690    |

### Network Optimized Configuration (10 x c5n.18)
AWS offers compute optimized nodes that have increased networking capabilities (c5n.*). Since we suspected a network bottleneck, we tried some of these.

|                              	| Base Configuration                	|
|------------------------------	|-----------------------------------	|
| Master Instance              	| 1x c5.2xlarge                     	|
| Core Instance                	| 10x c5n.18xlarge                  	|
| # CPU's                      	| 72 x 10 = 720                     	|
| Memory                       	| 192 x 10 = 1920 GB                   	|
| Network                      	| 100 Gb/s                       	|
| Network per Core             	| 1.39 Gb/s                      	|
| Execution time              	| 3:28 seconds                             	|
| CPU Utilization              	| Avg. 86%                          	|
| Network Utilization          	| 224 / 1000 * 100 = 22%            	|
| Memory Utilization           	| 0.3T / 1.8T * 100 = 17%           	|
| Price Per Hour (Master/Core) 	| $0.34/$3.88                       	|
| Target Compound Metric       	| 3.47 * 10 * 3.88 + 0.34 = 134.976 	|

For the full dataset we first tried 10 c5n.18 instances that have the parameters listed in the table. These nodes have significantly higher network speed per CPU core values.
From the results though it can be seen that the peak network usage was 27.7GB/s which resulted in 22.16GB/s on each node. Since the instances have dedicated 100Gb/s networking, this is only ~25\% utilization. It looks like that there's no networking bottleneck anymore, but the CPU and the RAM are still not fully utilized.
There's no network bottleneck on the instance side, but as Amazon claims, the network speed between the S3 storage service and EC2 is "up to 25Gb/s", and this is exactly where our test runs saturated.
Based on this measurement we can conclude that for the best performance we have to find an instance type that has dedicated 25Gb/s networking and a network speed/cpu core measure that matches the application or nodes with slower networking, but higher network speed/cpu core measure than the baseline configuration.

From the c5n (network optimized) instances, the possible candidates are c5n.large -> c5n.4xlarge, however none of these have dedicated 25Gb/s interfaces, thus the interface is shared between multiple instances that are running on a particular node, and these nodes have a CPU bottleneck according to our measurements. In case of c5n.4xlarge instance with 16 cores, the CPU was saturated and network was underutilized. The next instance type in the list is c5n.9xlarge with 36 cores, however this one has a 50Gb/s dedicated network interface which would be underutilized because of the limitations of S3, thus it is not worth the extra price. According to the results the best instance type for our workload would be one with 25Gb/s network and 24 cores, but unfortunately it does not exist.

### (10 x c5.18xlarge)
|                              	| Base Configuration                	|
|------------------------------	|-----------------------------------	|
| Master Instance              	| 1x c5.2xlarge                     	|
| Core Instance                	| 10x c5.18xlarge                   	|
| # CPU's                      	| 72 x 10 = 720                     	|
| Memory                       	| 144 x 10 = 1440 GB                  	|
| Network                      	| 25 Gb/s                        	|
| Network per Core             	| 0.35 Gb/s                      	|
| Execution time              	| 3:31 seconds                              	|
| CPU Utilization              	| Avg. 84%                          	|
| Network Utilization          	| 184 / 190 * 100 = 97%             	|
| Memory Utilization           	| 0.3T / 1.135T * 100 = 26%         	|
| Price Per Hour (Master/Core) 	| $0.34/$3.06                       	|
| Target Compound Metric       	| 3.51 * 10 * 3.06 + 0.34 = 107.746 	|

After we exhausted all the network optimized options, we found that in the compute optimized batch there are instance types that have more network bandwidth per CPU core than the baseline configuration and comparable in price with the same core count.

Using c5.18xlarge instances resulted in considerably faster executions time, thus reducing our compound cost metric. In this case all of the resources are well utilized, except the memory, but there are no instances available with less memory, same CPU core count and network speed.

### (40 x c5.4xlarge)
|                              	| Base Configuration               	|
|------------------------------	|----------------------------------	|
| Master Instance              	| 1x c5.2xlarge                    	|
| Core Instance                	| 40x c5.4xlarge                   	|
| # CPU's                      	| 16 x 40 = 640                    	|
| Memory                       	| 32 x 40 = 1280 GB                   	|
| Network                      	| Up to 10 Gb/s                 	|
| Network per Core             	| Up to 0.625 Gb/s              	|
| Execution time              	| 3:33 seconds                             	|
| CPU Utilization              	| Avg. 88%                         	|
| Network Utilization          	| 216 / 400 * 100 = 54%            	|
| Memory Utilization           	| 0.35T / 1.2T * 100 = 29%         	|
| Price Per Hour (Master/Core) 	| $0.34/$0.68                      	|
| Target Compound Metric       	| 3.47 * 40 * 0.68 + 0.34 = 94.724 	|

During the experimentation we found a solution that was able to further reduce our metric. Using smaller nodes, but with still higher theoretical network speed per CPU core than the baseline one. In this case the 10Gb/s network interface is not dedicated, thus the network utilization measurement might not be accurate.
It can be seen that the CPUs are well utilized, the execution time is comparable to the cluster using c5.18xlarge instances, but the overall cost is lower. This configuration proved itself to be the most efficient according to our metric.

## Conclusion
In Lab 2 we were able to run our chosen DataFrame implementation on the whole dataset with slight modifications and optimizations. Our baseline run was well within the execution time limit.
Also, by optimizing instance types that were used in the cluster, we were able to reduce the execution time by ~20\% and our compound metric by almost 30\%.
