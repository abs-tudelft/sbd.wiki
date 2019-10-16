
# Group 40


## Optimizing the application
After we figured out the basics of AWS S3 and EMR, we first started debugging our current application from lab 1 using 1 *m4.large* master and 2 *m4.large* core on 1 day of data. During this phase we changed the application in two ways:
  
 - Removing all Spark configurations that were aimed at local development and monitoring.
 - Like noted in the manual, we could not use default file IO. Therefore we changed from outputting a file to printing the table to stdout with the ```.show``` function. We could then validate the output in the log files.
- The application we created in our first lab assignment used a UDF to process the strings. Since UDF's are a black box for Spark, it is better to use build in SQL functions for this purpose. We therefore moved this functionality to the build-in SQL functions ```.lower``` ```.translate``` ```.regex_replace``` and ```.split```. This gave Spark the opportunity to optimize these operations using Catalyst. This improvement lead to a big 2.73x speed increase when ran locally for 10 segments: from 39.4s to 14.4s.


We validated that the output in the AWS logs was correct and then moved on to validating performance in terms of speed by checking runtimes for 1 month GDELT data using 2 c4.8xlarge nodes with a m4.large master. 

In this stage we found out that in the ``dataframe.show(numrows=dataframe.count.toInt, truncate=false)`` command we were using, both a .count and a .show were performed on the same dataframe. We could gain some performance by using ```.persist``` on this dataframe. In the image below you can see a lot of tasks can be skipped because of the ```.persist``` method. This lead to a decreased the runtime from 3 to 2 minutes on one month of data.

![Stage skipping](./Group%2040/skipping.png)

## Memory issues and fixes

With this in mind we calculated that with 10 times as many nodes we should be able to process about 10 months of data every 2 minutes or 150 months in half an hour minus some overhead. At this point we were confident enough to start a run with 20 c4.8xlarge instances on 1 year of data, which went smoothly. We validated that cluster load was equal using Ganglia, which it was as can be seen below.

![Server load diagram](./Group%2040/server-load.png)

We then continued to do a run on the whole GDELT dataset. Unfortunately, at this point we ran into a memory error and our cluster terminated once the application started. After digging in the logs we found this error.

```Failing this attempt.Diagnostics: Container is running beyond physical memory limits.```

We suspected that this had to do with the large number of GDELT path strings loaded into memory, so we first upgraded the master node to a more powerful instance, but this lead to the same error after which we downgraded the master node again.
We figured that since running the program on a year of data worked fine, we could work around this problem by processing multiple smaller dataframes, each containing one year of data. This approach seemed to be working and the year by year dataframes were clearly visible in Ganglia.

![Year by year in Ganglia](./Group%2040/year-by-year.png)

However after processing 3 years of data, the application crashed again with the same error. Re-approaching the problem made us realize that we had not configured memory in Spark itself at all. We found [this](https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html) blogpost on this topic which was very useful. Partially loading the data only delayed the real problem which turned out to be a lack of driver memory. This led us to increase the driver's memory to 8GB with the command --driver-memory 8G. Re-running the program with this configuration proved to work: it finished in 7.9 minutes.

![Final Runtime](./Group%2040/final-runtime.png)

With this configured we could once again load the entire dataset into one dataframe, which took away the spiky nature of the CPU loads and improved runtime.

![Ganglia final load](./Group%2040/final-load.png)


## Lessons learned 
In conclusion, we have learned that using the Spark API in the right way is important, since it can speed up your application significantly. We also found that debugging faults in the way your cluster is configured can be very hard, since you are flooded with a lot of logs and data, which makes it hard to find where to look. Even if your application seems to scale correctly, tasking it to process more data can lead to issues. Critically thinking about the defaults you are using implicitly by not defining them (e.g. executor and driver memory) can be a good starting point to solve the problem.


