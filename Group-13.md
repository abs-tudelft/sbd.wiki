
# AWS EMR The GDelt Project Topic Analysis

ET4310 Supercomputing for Big Data
> Group 13 Lab 02 Assignment :
- Mohammad Ammar Faiq 
- Daan van Bilsen

## 1. Code improvement

For Lab 2, we attempted a full dataset analysis via both, the RDD implementation as well as the Dataframe implementation. Although we were quite happy with the results provided by the Dataframe implementation, our RDD code had to improve drastically. With the help of Dorus, we managed to get the RDD implemention of thirty segments down from 77 seconds to just 4 seconds (locally).

The main improvements to make were to do with inefficient code-writing. The RDD implementation in the previous lab was based on the code used for the Dataframe implementation specifically, we read the data and filter the NaN values using dataframe implementation and then use convert it to RDD for further operation. Also too little attention was paid to performing the code in the right order and using more efficient commands. By filtering the initial data before performing our analysis (false positive words), a lot less data would have to be analyzed. On top of that, these improvements got us thinking more about when to use wide and narrow dependency structures, and we managed to get the code running much more efficiently in general.



```scala
// Initial RDD implementation

val rdd_cased = ds_01.map(r => (r.getDate(0).toString,r.getString(1)))
                     .rdd
                     .reduceByKey(_+";"+_)
                     .map( x => DateResult( x._1, x._2.split(";").map(x => (x.split(",")(0), 
                                                                            x.split(",")(1).toInt))
                            .filterNot(pairs => pairs._2.contains("Casehandling")) 
                            .filterNot(pairs => pairs._2.contains("ParentCategory")) 
                            .groupBy(_._2) 
                            .mapValues(seq => seq.reduce{ (x,y) => AllNames(x._1,x._2 + y._2)}._2)
                            .toList.sortBy(-_._2).take(10)))
```


```scala
// Improvements of RDD implementation 

val rdd_cased = sc.textFile("data/segment/")
                  .map(x => x.split("\\\t",-1))
                  .filter(_.length > 23)
                  .map((b) => (b(1).substring(0,8), b(23)))
                  .flatMapValues((b) => b.split(';').map((_.split(',')(0)))) // (date, (topic, count))
                  .filter(pairs => !pairs._2.contains("ParentCategory"))
                  .filter(pairs => !pairs._2.contains("Casehandling"))
                  .map{case (date, topic) => ((date, topic), 1)} //
                  .reduceByKey(_ + _)
                  .map{case ((date, topic), count) => (date, (topic, count))}
                  .groupByKey.mapValues(_.toList.sortBy(-_._2).take(10))

                  rdd_cased.repartition(1).saveAsTextFile("ResultRDD")
```


```scala
// Dataframe Implementation

val df_cased = spark.read.schema(schema)
                    .option("sep", "\t")
                    .csv("data/segment/")
                    .filter(_.length > 23)
                    .select("DATE","AllNames")
                    .filter(!$"AllNames".contains("ParentCategory"))
                    .filter(!$"AllNames".contains("Casehandling"))
                    .na.drop()
                    .map((b) => (b.getString(0).substring(0,8),
                                 b.getString(1).split(";").map((_.split(",")(0)))))
                    .withColumn("_2", explode($"_2"))
                    .groupBy("_1","_2").count
                    .map{ case (x) => (x.getString(0),(x.getString(1),x.getLong(2)))}
                    .groupByKey(_._1)
                    .mapGroups{case(k, iter) => (k, iter.map(x => x._2).toList.sortBy(-_._2).take(10))}

    df_cased.coalesce(1)
            .write.mode("overwrite")
            //.option("bucket","s3://sbd-group13/Result/Try01DF")
            .option("ResultDF")
            .option("fileType","txt")
            .save("Try01DF.txt")

```

## 2. Initial Deployment into Amazon Web Services

As we were waiting for our AWS credits, We thought about how data would be distributed, organized, sent out, calculated, sent back and eventually analyzed. However, after we got our script running in the end, we found out that AWS as provider of the Infrastructure as a Service, would already do this for us. This showed the advantage of using AWS for analyzing large datasets – the entire infrastructure is already organised for you.

Before we launch our application using the entire dataset, we tried to use our application (RDD Implementation) to processed from our local bucket around 3 GB. Two adjustments were made : 

- Changing local directory to S3 bucket directory that we use

- Removing .config(“spark.master”, “local”) in our spark application code

Arguments that we use to run our spark application in AWS were also need to be changed, these are :

- --class rdd_gdelft.RDD_GDelft --master yarn-cluster

Bottleneck of the our code :

- Our RDD spark application could not overwrite the existing folder. The whole process will fail if there is exact directory name when writing the output into the S3 bucket. Solution : delete S3 output directory before running spark application

## 3. Scalable Datasets Deployment in the Amazon Web Services

After our application works nicely with local S3 directory, we tried to work on the real data folder directory which is “s3://gdelt-open-data/v2/gkg/”. To check if our program (RDD Implementation) works for the stable for entire dataset, we tried to run it with scalabe file size which is :

- "s3://gdelt-open-data/v2/gkg/2015021*" =  ~ 2.76 GB in 2 m4large for 2 - 4 minutes
- "s3://gdelt-open-data/v2/gkg/201502*" =  ~ 28.68 GB in 2 m4large for 14 - 20 minutes
- "s3://gdelt-open-data/v2/gkg/20150*" =  ~ 644.67 GB in 20 c4.8xlarge for 2 - 4 minutes
- "s3://gdelt-open-data/v2/gkg/2015*" =  ~ 904.20 GB in 20 c4.8xlarge for 4 - 6 minutes

> Figure 1. Ganglia results when running a smaller dataset ( 28.68 GB )

![Ganglia results when running a smaller dataset ( 28.68 GB ](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/1.png)


> Ganglia results when running a smaller dataset ( 904 GB - the first hill graph)

![Ganglia results when running a smaller dataset ( 904 GB the first hill 2)](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/2.png)

## 4. Entire Dataset implementation in the Amazon Web Services

After we confident with our application, we tried to run our aplication with the entire dataset, that have approximately 3.7 TB. We experience a lot trouble when running the entire dataset and we tried a lot of different things to make it work, these were :

### 4.1 Dataframe Approach

This approach actually managed to process the entire dataset within 7 minutes. However, upon inspecting the results, we could not find a way to make our script save the results in the Amazon Bucket, despite the script working smoothly when it is run locally. We believe this occurred because Spark write function does not write directly to non-distributed storage and its inability to locate paths and even finalize implementations using the dataframe approach (StackOverflow, 2018). Collect function probably needed to make it work for dataframe implementation, but considering collect function is quite computing expensive and prone to typesafe error (Clapper, B., 2016), we decided it is safer to use our RDD implementation.


```scala
// Dataframe spark application source code 
package dataframe_gdelft

import org.apache.spark.sql.types._
import org.apache.spark.sql._
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.functions._
import org.apache.spark.storage._


object Dataframe_GDelft {
    val schema =
        StructType(
            Array(
                StructField("GKGRECORDID", StringType, nullable=false),
                StructField("DATE", StringType, nullable=false),    
                StructField("SourceCollectionIdentifier", IntegerType, nullable=false),
                StructField("SourceCommonName", StringType, nullable=false),
                StructField("DocumentIdentifier", StringType, nullable=false),
                StructField("Counts", StringType, nullable=false),
                StructField("V2Counts", StringType, nullable=false),
                StructField("Themes", StringType, nullable=false),
                StructField("V2Themes", StringType, nullable=false),
                StructField("Locations", StringType, nullable=false),
                StructField("V2Locations", StringType, nullable=false),
                StructField("Persons", StringType, nullable=false),    
                StructField("V2Persons", StringType, nullable=false),
                StructField("Organizations", StringType, nullable=false),
                StructField("V2Organizations", StringType, nullable=false),
                StructField("V2Tone", StringType, nullable=false),
                StructField("Dates", StringType, nullable=false),
                StructField("GCAM", StringType, nullable=false),
                StructField("SharingImage", StringType, nullable=false),
                StructField("RelatedImages", StringType, nullable=false),
                StructField("SocialImageEmbeds", StringType, nullable=false),    
                StructField("SocialVideoEmbeds", StringType, nullable=false),
                StructField("Quotations", StringType, nullable=false),
                StructField("AllNames", StringType, nullable=false),
                StructField("Amounts", StringType, nullable=false),
                StructField("TranslationInfo", StringType, nullable=false),
                StructField("Extras", StringType, nullable=false)
            )
        )

  def main(args: Array[String]) {

    Logger.getLogger("org.apache.spark").setLevel(Level.WARN)

    val spark = SparkSession
      .builder
      .appName("GDELFThist")
      //.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()
   
    val sc = spark.sparkContext 

    import spark.implicits._

    val df_cased = spark.read.schema(schema)
                    .option("sep", "\t")
                    .csv("s3://gdelt-open-data/v2/gkg/")
                    .filter(_.length > 23)
                    .select("DATE","AllNames")
                    .filter(!$"AllNames".contains("ParentCategory"))
                    .filter(!$"AllNames".contains("Casehandling"))
                    .withColumn("DATE", $"DATE".cast(DateType)).na.drop()
                    //.persist(StorageLevel.MEMORY_AND_DISK_SER)
                    .map((b) => (b.getString(0).substring(0,8),
                             b.getString(1).split(';').map((_.split(',')(0)))))
                    .withColumn("_2", explode($"_2"))
                    .groupBy("_1","_2").count
                    .map{ case (x) => (x.getString(0),(x.getString(1),x.getLong(2)))}
                    .groupByKey(_._1)
                    .mapGroups{case(k, iter) => (k, iter.map(x => x._2).toList.sortBy(-_._2).take(10))}
                    .map{case (x) => (x._1, x._2.mkString(","))}

    df_cased.coalesce(1).write.mode("overwrite").option("bucket","s3://sbd-group13/Result/Try01DF").option("fileType","txt")
.save("Try01DF.txt")

    spark.stop
  }
}
```

### 4.2 Memory Tuning

In our RDD implementation, we thought that the main factors of failure that we made was related to the inability of AWS spark application to utilize fully the memory of the cluster by the defult settings causing the memory overload inside the node. Improvements were made by changing the spark serialization configuration  **Serialization** and  **Persistence**.

- ** Serialization ** and ** Persistence **

>The choice of using the RDD-approach to analyze our data has advantages as it allows data to be cached in memory and reused when required, allowing for significant performance improvements compared to reading and writing from disk (Koliopoulos et al., 2016). However, the problem is that it consumes much more space than the raw data. When working with large data sets, not all data can be stored within the memory. This means that data will be written to disk which takes a lot more time. We therefore decided to serialize our data. According to Apache Spark (n.d.) serializing can better be done using Kryo instead of the standard Java serializer as it works a lot faster. However, we did not find any improvements of using Kyro when running our analysis. Even more so, more node failures seemed to arise when running larger data sets, meaning that recomputing would take more time. Despite our attempts, we therefore decided not to serialize our data.

> Aside from serialization, we also considered to use persistence in our data. In a review written by Man (2017), he states it is important to “look into the total calculation time and compare it with the network read bytes (divided by an average network throughput) to see if it is worth while to persist.” Several attempts were made at running the data with persistence but we were unsuccessful in making the process any faster. We therefore found it not worthwhile to use persistence. Figure 3 below shows how we attempted our serialization and persistence. The text is indicated in **Green** *comment section* (showing that we are not running it in our code anymore).



```scala
package rdd_gdelft

import org.apache.spark.sql.types._
import org.apache.spark.sql._
import org.apache.log4j.{Level, Logger}

import org.apache.spark.storage._


object RDD_GDelft {
  
  def main(args: Array[String]) {


    Logger.getLogger("org.apache.spark").setLevel(Level.WARN)

      val spark = SparkSession
      .builder
      .appName("GDELFThist")
      //.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    import spark.implicits._

    val sc = spark.sparkContext

    val rdd_cased = sc.textFile("s3://gdelt-open-data/v2/gkg/")
            .map(x => x.split("\\\t",-1))
            .filter(_.length > 23)
            .map((b) => (b(1).substring(0,8), b(23)))
            .flatMapValues((b) => b.split(';').map((_.split(',')(0)))) 
            .filter(pairs => !pairs._2.contains("ParentCategory"))
            .filter(pairs => !pairs._2.contains("Casehandling"))
            .map{case (date, topic) => ((date, topic), 1)}
            //.persist(StorageLevel.MEMORY_ONLY_SER)
            .reduceByKey(_ + _)
            .map{case ((date, topic), count) => (date, (topic, count))}
            .groupByKey.mapValues(_.toList.sortBy(-_._2).take(10))

    rdd_cased.repartition(1).saveAsTextFile("s3://sbd-group13-daan/Result/TryAll")

    spark.stop
  }
}
```

### 4.3 Manually tuning the number of executors

Using the general convention of core selection (Grover, 2016; SparkNotes, n.d.), the following nodes were eventually selected:

- Take 5 cores per executor (as a rule of thumb)

    > **--executor-cores = 5**

- Assuming we use C4.8large, with 36 vCores , 60 GB of memory
    > We have a total of 36 cores per node, leave 1 core per node:  36 - 1 = 35 cores per node
    
    > Total available cores in the cluster = 35 * 20 = 700 available cores in the cluster
    
    > Total number of available executors: (total cores / num-cores-per-executor) = 700 / 5 = 140 
    
    > Leave 1 executor for ApplicationManager = 140 - 1
    
    > **--num-executors = 139**

- Number of executors per node: 

    > 140 / 20 = 7

- Memory per executor:  

    > 60 GB / 7 = 8.57 GB 

- Account for off-heap overhead: 

    > 7% of 8.57 GB leaves
    
    > **--executor-memory = 8 G**

Although allowed for better higher usage of server load, our runs continued to fail. The CPU usage and data transfer occurred in short bursts, we could still not achieve a stable analysis run as we could with a smaller dataset.


### 4.4 Set Spark Application Configuration by maximizeResourceAllocation

The maximizeResoureAllocation function is a function in Amazon Web Services where the maximum memory resources available for an executor are automatically calculated. The manual tuning of the number of executors calculated above is thereby done automatically. In order to enable this function, a JSON file was created and uploaded when creating a cluster, as described by Amazon Web Services (n.d.).

```json
[
  {
    "Classification": "spark",
    "Properties": {
      "maximizeResourceAllocation": "true"
    }
  }
]
```

Using this setup, we manage to run our RDD implementation on the entire dataset ( ~ 3.7 TB ) with 20 c4.8xlarge and 1 m4.large for 12 minutes.

 

## 5. Performance Review

### 5.1 Performance metrics

Metrics we used to measure the performance of our application and settings 
- $ Performance = Cost \: * \: Time $
- $ Performance \: {($)} \: = \, Spot \, Price \, (\frac{$}{node \,* \, hour}) \,*\, Number \, of \, Nodes \, (nodes) \,*\, Time \, Completed \, (seconds)\,*\, 1/3600 \, (hour/second)$

Based on Lab 2 assignment description, The application should run the entire dataset with **less than half hour** for 20 C4.8xlarge , therefore we set our benchmark as follows:

- $ Benchmark \, Performance \, = \, 0.3 \, * \, 20 \, * \, 1800 \,*\, 1/3600 = {$} \, 3.00 $

Therefore, our application should run for the entire GDelt dataset for **under $ 3 **

### 5.2 Performance analysis

- 20 c4.8xlarge and 1 m4.large (Succesful)
> $ First \, Setup \, Performance \, = \, 0.3 \, * \, 20 \, * \, 685 \,*\, 1/3600 = {$} \, 1.14 $

We managed to attain the initial benchmark of performing the analysis in under 30 minutes (within 12 minutes). We initially tried to reduce our time further using more powerful machines.

> Figure 3. Ganglia Performance First Successful attempt with Text files output

![Ganglia Performance First Successful attempt](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/3.png)
![Ganglia Performance First Successful attempt output](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/Output%20sample.png)

- 19 m4.10xlarge and 1 m4.large (Failed)
> The more powerful nodes actually take more time and are a lot worse than our initial run of C4.8xLarge. However, it the bytes/second transfer did not reach above 10 GB/second. More powerful machines are therefore not always better than the slower ones in terms of performance as there seems to be a maximum transfer limit - and for an unknown reason it gives errors, causing the machines to reboot completely. We therefore looked at slower machines to see whether there could be a performance win by taking cheaper nodes and less of them, while allowing for more time. We therefore chose for 15 M4.4xLarge and 15 C5.9xLarge clusters.


- 15 C5.9xLarge and 1 m4.large (Failed)
> Also these clusters ended up failing. However, we observed that there is no significant speed difference at which the ‘workers’ are processing the 3.7 TB. We subsequently suspected that the errors come from the M4.large master node. At last we attempted our initial 20 C4.8xLarge experiment again using only 15 nodes instead of 20, but using a m4.xlarge master node. In our calculation, we assume 2 cents per hour difference is negligible.


> Figure 4. Ganglia Performance Failed Attempt with Higher Nodes Specification

![Ganglia Performance First Failed Attempt](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/4.png)

- 15 c4.8xlarge and m4.xlarge (Failed)
> For unknown reasons every attempted cluster clusters (except for the completed 20 C4.8xLarge run) finish their initial stage steadily. Then, there are several failures in the second map stage, eventually causing a full restart of the entire step. Therefore we identified that some machines get stuck in the following part of the code (line 10-12):

        10 |    .reduceByKey(_ + _)
        11 |    .map{case ((date, topic), count) => (date, (topic, count))}
        12 |    .groupByKey.mapValues(_.toList.sortBy(-_._2).take(10))


> Figure 5. Ganglia Performance Smaller Nodes Specification

![Ganglia Performance Second Failed Attempt](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2013/5.png)

## 6.Conclusion

Due to a lot of uncertainty respected to big data application, we experienced  many failed attempts at getting the benchmark of 20 c4.8xlarge within half an hour for the entire datasets working. Although we managed to explore an extensive range of possibilities in AWS. These are the lists that we came through

- We found out that dataframe is tricky and risky to implement in combination with S3 AWS

- Discovered how to use persistence and serialization in practice 

- Manually calculate and implement the number of executor nodes that is likely necessary for optimal results.

- Deserialization could be one of the problem that causes many failured attempt in  our application.

- The level of uncertainties that could happen when using cloud services is really high. Even at the end of this assignment we are still guessing why we are still left with an failed that we are unable to fix – naturally we expected that if the data analysis could be run once, it could definitely be run by different (sometimes even more powerful) machines.

- Our RDD implementation managed to get our data fully analysed within 685 seconds (~ 12 mins) despite all of the problems and failures that we faced.


### References

1. Amazon Web Services (n.d.)  Configure Spark - To set maximizeResourceAllocation. Retrieved from: https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html#emr-spark-maximizeresourceallocation


2. Apache Spark. (n.d.). Tuning Spark. Retrieved from: https://spark.apache.org/docs/latest/tuning.html#data-serialization


3. Koliopoulos, A., Yiapanis, P., Tekiner, T., Nenadic, G., & Keane, J. (2016). Towards Automatic Memory Tuning for In-Memory Big Data Analytics in Clusters.


4. Man, H. (2017). Tuning My Apache Spark Data Processing Cluster on Amazon EMR. Retrieved from: https://aranair.github.io/posts/2017/03/10/tuning-my-apache-spark-cluster-on-aws-emr/


5. SparkNotes. (n.d.). Distribution of Executors, Cores and Memory for a Spark Application running in Yarn. Retrieved from: https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html



6. StackOverflow. (2018). Saving dataframe to local file system results in empty results. Retrieved from: https://stackoverflow.com/questions/51603404/saving-dataframe-to-local-file-system-results-in-empty-results#comment90664086_51603404


7. Grover, M. (2016). Top 5 Mistakes Made When Writing Spark Applications. Spark Summit, 2016. Retrieved from: https://www.youtube.com/watch?v=vfiJQ7wg81Y


8. Clapper, B. (2016). RDDs, DataFrames and Datasets in Apache Spark - NE Scala 2016 Retrieved from : https://www.youtube.com/watch?v=pZQsDloGB4w 
