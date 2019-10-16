## ET4310 Supercomputing for Big Data 2019
### Koen Mesman & Jan Maarten Buis

#### Implementation
For the second lab assignment we decided to use the Dataframe-based implementation over the RDD-based implementation. This was because in the first lab assignment, we saw that the Dataframe-based implementation scaled better for larger datasets. The application is optimized by reducing wide dependencies as much as possible. The initial application from the previous lab included a join, which has now been omitted by using a different structure. The .csv files are now directly accessed with the spark.read command. The option for this read has been adjusted from "FAILFAST" to "DROPMALFORMED" to ensure that there are no failures when malformed data is read.

#### Testing & Scaling
Initially, the application was run on a 3 r4.large instances cluster (1 master, 2 slave) to run for a single file. This executed correctly in about a minute. Running for the dataset of Feb. 2015 (11 segments) took about 9 minutes. Scaling the cluster to 5 r4.large instances (1 master, 4 slaves), it was able to run the application for the Feb. 2015 dataset in 3-4 minutes.
By using a cluster consisting of 5 c4.2xlarge instances (1 master, 4 slaves) the application for Feb. 2015 could be run in approximately a minute. An attempt was made to run the application for the entire 2016 dataset and this completed with a runtime of 25 minutes.
Considering the scaling of runtime for larger clusters, it could be possible to run the entire database in about half an hour in 20 instances. Also, scaling from .large to .2xlarge made significant improvements to the runtime. Expected is that similar scaling could be reached by using .x8large instances.
Scaling for different vCPU sized was not tested, as only size 8 was available and more requested instances were not returned.
Unfortunately scaling to the entire dataset was not possible, as our instances were limited to 5 instances of 2xlarge. An request for a larger limit was submitted, but not resolved on time.

| size (instances) | master/slave | instances  | dataset           | runtime (min) |
|------------------|--------------|------------|-------------------|---------------|
| 3                | 1/2          | m4.large   | 1 segment         | 1             |
| 3                | 1/2          | m4.large   | 2015/02 (11 seg.) | 9             |
| 5                | 1/4          | m4.large   | 2015/02 (11 seg.) | 3-4           |
| 5                | 1/4          | c4.2xlarge | 2015/02 (11 seg.) | 1             |
| 5                | 1/4          | c4.2xlarge | 2016              | 25            |