# ET4310 - Lab2 - Group11
We present our experimental results and conclusions on using Apache Spark Dataframes (via an AWS EMR cluster) on the GDELT dataset

## 1. Experimental Results

### 1.1 Instance Type
In the first-stage of our experiment, we report runtimes from the Spark-History server for EC2 instances of types _c4.xlarge_, _c4.4xlarge_ and _c4.8xlarge_ on datasets of various sizes. In all our experiment, the driver and worker nodes are always assigned the same EC2 instance type.

#### 1.1.1 Small-size Dataset (20161*)

| ID | Worker Nodes | Network Time | Total Time |
| :-: | :-: | :-: | :-: |
| 1 | 2 x Core (c4.xlarge) | 53min | 1hr |
| 2 | 2 x Core (c4.4xlarge) | 5.3min | 9.1min |
| 3 | 2 x Core (c4.8xlarge) | 2.9min | 6.2min |

 - This dataset has 8823 files with a size of 3.9GB

#### 1.1.2 Medium-size Dataset (2016*)
| ID | Worker Nodes | Network Time | Total Time |
| :-: | :-: | :-: | :-: |
| 1 | 10 x Core (c4.xlarge) | 23min | 29min |
| 2 | 10 x Core (c4.4xlarge) | 4.2min | 8.5min |
| 3 | 10 x Core (c4.8xlarge) | 2.4min | 6.5min |

 - This dataset has 35090 files with a size of 302.2GB

#### 1.1.3 Full-size Dataset (20*)
| ID | Worker Nodes | Network Time | Total Time |
| :-: | :-: | :-: | :-: |
| 1 | 20 x Core (c4.xlarge) | 40min | N/A |
| 2 | 20 x Core (c4.4xlarge) | 8.3min | 14min |
| 3 | 20 x Core (c4.8xlarge) | 7.1min | 13min |

 - This dataset has 143345 files with a size of 4.1TB.
 - The results presented here are with the _maximizeResourceAllocation_ parameter set to true for the clusters.
 - The N/A refers to a failed application run.

#### 1.1.4 Notes
We make the following conclusions with the above tabulated results
- **Effect of instance type** - The runtimes indicate that there are massive gains to be made by using compute intensive instances like _c4.8xlarge_ (36cores) over _c4.xlarge_(4cores)
- **Application scalability** - Analysing the runtimes of the small and medium size dataset shows that given appropriate compute resources, our application can scale well to full dataset.
- **Full dataset runtime** - While analysing the effect of instance types, we do not modify the cluster parameters. Due to this our cluster configuration on the full dataset fails. To counteract this, we adopt two techniques:-
    - **_maximizeResourceAllocation_** -  setting this parameter to _true_ while creating the cluster allows us to successfuly complete a run on the full dataset. Although, a runtime comparison between _20 x c4.4xlarge_ and _20 x c4.8xlarge_ on the full dataset (14min vs 13min) shows that we are unable to extract maximum performance from the latter cluster. This prompted us to the second stage of our experiments where we analyze cluster parameters.
    - **Manual Cluster Parameter Tuning** - We experiment with 4 parameters - _num-executors_, _executor-cores_, _executor-memory_ and _driver-memory_. The parmeters are chosen to stay inline with the number of available processors (_#executors x #cores ~ #processsors_)

------
### 1.2 Cluster Parameters

#### 1.2.1 Small and Medium Sized Instances
| ID | Worker Nodes | num-executors | executor-cores | executor-memory | driver-memory | Network Time | Total Time |
| :-: | :-: | :-: | :-: | :-: |:-: |:-: |:-: |
| 1 | 20 x Core (c4.xlarge) | 20 | 3 | 2GB | 3GB | 38min | N/A |
| 2 | 20 x Core (c4.4xlarge) | 40 | 4 | 4GB | 5GB | 7.6min | 13min |
| 3 | 20 x Core (c4.4xlarge) | 60 | 5 | 4GB | 5GB | 7.4min | 12min |

#### 1.2.2 Large Instances
| ID | Worker Nodes | num-executors | executor-cores | executor-memory | driver-memory | Network Time | Total Time |
| :-: | :-: | :-: | :-: | :-: |:-: |:-: |:-: |
| 1 | 20 x Core (c4.8xlarge) | 80 | 4 | 4GB | 10GB | 4.0min | 8.8min |
| 2 | 20 x Core (c4.8xlarge) | 80 | 4 | 8GB | 10GB | 4.8min | 9.7min |
| 3 | 20 x Core (c4.8xlarge) | 80 | 8 | 4GB | 10GB | 3.8min | 9.0min |
| 4 | 20 x Core (c4.8xlarge) | 80 | 8 | 8GB | 10GB | 4.5min | 9.1min |
| 5 | 20 x Core (c4.8xlarge) | 160 | 4 | 4GB | 10GB | 4.1min | 9.1min |
| 6 | 20 x Core (c4.8xlarge) | 160 | 4 | 8GB | 10GB | 5.0min | 9.6min |
| 7 | 20 x Core (c4.8xlarge) | 320 | 2 | 4GB | 10GB | 4.9min | 10.0min |
| 8 | 20 x Core (c4.8xlarge) | 320 | 2 | 8GB | 10GB | 7.8min | 12.0min |

#### 1.2.3 Notes
 - **Default cluster parameters** - As can be seen from [table 1.2.1](#1.2.1-Small-and-Medium-Sized-Instances), the runtime for _20 x c4.4xlarge_ (7.4min) with tuned cluster parameters can be better than that of a _20 x c4.8xlarge_ cluster (13mins) with _maximizeResourceAllocation_ set to _true_
 - **_num-executors_** - Setting the executor (or processes) count to a very high or very low value automatically deteriorates runtimes performance for the full GDELT dataset.
 - **_executor-memory_** - For a fixed _num-executors_ and _executor-cores_ setting, we achieve better runtimes with 4GB when compared to 8GB. We weakly hypothesize that this may be due to garbage collection issues.
 - **Conclusion** - on varying the parameters as seen in table 1.2.2(#1.2.2-Large-Instances), the runtimes vary between 8.8min to 12min which is a relatively small difference. There is no outstanding trend to be noticed with respect to the parameters apart from the points documented above.

------
### 1.3 Lab1 Metric
We now fix the cluster parameters that gave us the best runtime (_num-executors_=80,_executor-cores_=4,_executor-memory_=4GB) and attempt to find the most optimal hardware configuration for the cluster. Here we define optimality in context of the proposed Lab1 metric where we set τ=30min and C=$12, being inspired from the assignment requirements:-
<p align="center">
  <img src="./Group%2011/ET4310_Cost.png">
</p>
<!-- ...![Lab1 Metric](ET4310_Cost.png) -->

| Type | Worker Nodes | Network Time | Total Time | Normalized Cost [USD] | Lab1 Metric |
| :-: | :-: | :-: | :-: | :-: | :-: |
| c4.4xlarge | 10 | 16min | 23min | 0.63 | 0.62 |
| c4.4xlarge | 20 | 7.8min | 13min | 0.68 | 0.36 |
| | | | | |
| c4.8xlarge | 5 | 16min | 22min | 0.66 | 0.6 |
| c4.8xlarge | 10 | 8.5min | 14min | 0.77 | 0.39 |
| c4.8xlarge | 20 | 4min | 8.8min | 0.92 | 0.25 |
| | | | | |
| c5n.9xlarge | 5 | 9min | 15min | 0.53 | 0.41 |
| c5n.9xlarge | 10 | 4.9min | 10min | 0.64 | 0.28 |

 - **Network Runtime** - time required to download the data onto the cluster scales linearly with the number of worker nodes. This can be viewed by instance type (_different instance types have different maximum bandwidths_) in the table above.  (e.g - _5 x c4.8xlarge_ has 16mins of network time and _20 x c4.8xlarge_ has 4 mins of network time). More details for network downloads speeds of various instance types can be found in [Appendix A.2](#A.2-AWS-EC2-Spot-Prices)
 - **Total Runtime** -  the total runtime (excluding network time) does not increase proportionally when running with smaller or less number of worker nodes (for e.g.  - _5 x c4.8xlarge_ has processing time of 6 mins and _20 x c4.8xlarge_ has processing time of 4.8 mins).
 - **CPU** - We notice that for _c4.4xlarge_ and _c4.8xlarge_, the CPU usage always hovers around 50% except towards the end where it peaks at 80%. We hypothesized that it may be since the CPU is waiting on the network to give it more data. To validate this we run an experiment with _c5n.9xlarge_ which has considerably faster network speeds and we notice that the CPU usage always stays around 80%. A visual representation of this can be found in [Appendix A.1](#A.1-Idle-CPU-Analysis) for a worker node of instance type _c4.8xlarge_
 - **Memory** - irrespective of the number of servers or type of servers we see the memory usage stay around 10GB with a peak at the end towards 30GB. This is probably because we did not change the number of executors or cores in this phase.

------

## 2. Conclusion
We conclude on the following points
 - **Assignment Criterion** - Our dataframe application successfully satisfies the runtime limit of 30 mins for a variety of cluster configurations and not just _20 x c4.8xlarge_.
 - **Runtime** - This assignment points to a fact that one needs to consider network time as a major part of the total runtime. Experiments revealed that during the data-load phase, the CPU utilization of various cluster configurations hovers around or below 50%, which is less than optimal for a distributed application. Thus, optimization steps should consider on how to reduce network time since we observed that it is inversely proportional to the number of worker nodes.
 - **Lab1 metric** - We defined a metric that gives more importance to runtime below a pre-determined threshold,since it might be important from a commercial perspective to get results faster even at slightly high monetary cost. Our best cluster configuration with _20 x c4.8xlarge_ achieves the best score on this metric.  On the other hand we believe that this is not an optimal configuration for this dataset due to idle CPU and memory.
 - **Cluster Parameters** - We initially use the _maximizeResourceAllocation_ parameter and notice that there are not significant gains to be made from it. Thus, one should always use this only as a baseline since better runtime results can be obtained as shown by our experiments.
- **Instance Types** - For the given dataset, instances with faster network times are preferable since one then maximizes their CPU and memory utilization. It should also be noted that master nodes do not have to be of the same configuration as  worker nodes, especially in our applicationsince it does not read much data from the dataframes. We also noticed that CPU/memory were not limiting factors in the runtime of the application.

------

## Appendix

### A.1 Idle CPU Analysis
The figure below contains three graphs -- _network\_report_, _cpu\_report_ and _memory\_report_ arranged in a vertical order for a worker node of instance type _c4.8xlarge_. One can notice that the moment the network is done downloading all the data, there is a spike in the CPU and memory usage of the worker node. This indicates that network I/O is slower than the data processing speeds and is a potential bottleneck in improving the performance of the application.
<p align="center">
  <img src="./Group%2011/c48large-5-network-cpu-mem.png">
</p>


### A.2 AWS EC2 Spot Prices
The table below highlights the spot prices of the EC2 instances along with other properties such as number of virtual CPUs, total memory and the observed network speeds.

| Type | #VCores | Mem[GB] | Network | Cost [USD]/hr |
| :-: | :-: | :-: | :-: | :-: |
| c4.xlarge | 4 | 7.5 | +- 100MB/s | 0.04 |
| c4.4xlarge | 16 | 30 | +- 600MB/s | 0.15 |
| c4.8xlarge | 36 | 60 | +- 1GB/s | 0.30 |
| c5n.9xlarge | 36 | 96 | +- 2GB/s | 0.35 |
