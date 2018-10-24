> Gee, we thought DELving inTo big data was hard
>
> Why not process an entire GDELT dataset in 10 minutes?

Getting your feet wet in Big Data land
======================================
If you are anything like us, you didn't have much experience when it comes to Big Data. Of course you've heard about it and read about it, but you haven't experienced the real deal yet.

Well, like you, we've been introduced to the subject. Here's a short description of our journey into Big Data land, with GDELT and Apache Spark on the Amazon Web Services platform.

The GDELT Project
=================

Without getting too much into detail about [The GDELT Project](https://www.gdeltproject.org/), we would like to stress its value. You may have heard of the Open Access and Open Science movements. GDELT is a perfect example of Open Data, it is a huge database of the world's news media in a multitude of languages. This is not only a perfect playground for getting acquainted with Big Data, but it is also a valuable tool for various types of longitudinal research, where data gathered over many years show potential interesting trends that would not be discovered without it.

You may say, "but how about social media data, that is worth a lot isn't it?". Yes, you are right, that *is* worth a lot. In fact, their value becomes apparent when one sees the prices for getting historical data, from service providers that have built their business models around this data.

But how do we efficiently process **126,368** CSV files (size of the GKG v2 dataset on October 21st 2018) with over 4 terabytes of data?

Apache Spark to the rescue
==========================
So lets get back to the technical stuff, which is what we like. With Apache Spark, we (the developers) get a powerful tool for dealing with Big Data in a very developer friendly way. Well, developer friendly when you've gained some experience of course. The combination of Scala and Spark allows for a very neat way of specifying what data you want to select, filter, join and group, instead of writing a lot of non-problem related code that deals with communication and synchronization and so forth.

Getting to know Scala and Spark in a local runtime environment was very instructive. Especially the `spark-shell` proved to be valuable for getting our heads around the Scala and/or Spark data types.

And then we were set loose in the real world, being the Amazon Web Service platform, with a budget of no less than $150,-. It took us a bit of time to get used to the idea of working in the big league, apart from some humming and hawing and fighting to actually get the credits that were promised to us by Amazon. But in the end, they delivered and we were set free.

Our implementation
------------------
Let's just dive straight into the gist of it. We took the RDD implementation from the first lab assignment and ran it on various cluster sizes. This didn't work out very well at first. We have seen the error message *container is running beyond physical memory limits* too many times to be honest.

Luckily, we discovered the [maximizeResourceAllocation](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-configure.html#emr-spark-maximizeresourceallocation) setting, which is an EMR-specific option that helps you with automatic Spark settings for your application, based on the cluster size. This proved to be a big help, and allowed us to continue optimizing our application.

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

A second improvement for our application is using the [KryoSerializer](http://spark.apache.org/docs/2.3.0/tuning.html#data-serialization), instead of the basic Java `ObjectOutputStream` serialization. While this did improve our application, this proved to be a marginal optimization . According to our measurements, the KryoSerializer provided a 3.5% reduction of the time needed to analyze the entire dataset.

Our experimental results for our final solution with both optimizations are shown in the table below. The calculated costs are based on Spot instance prices.


| Nr of segments | Master node | Core nodes | Cluster size | Time(mm:ss) | Cost |
| -------------- | ----------- | ---------- | ------------ | ----------- | ---- |
| 126368         | c4.xlarge   | c4.8xlarge | 10           | 20:22       | $1.80 |
|  126368        | c4.2xlarge  | c4.8xlarge | 20           | 11:08       | $1.97 |


### An alternative that did not work

Spark comes with built-in S3 support, through a method that allows for glob syntax, which allows to pull hierarchical data as in `read.csv(s3://bucket/2015/*/*)`. Although this works well in a filesystem environment (such as XFS or HDFS), there is an underlying issue: S3 is not a file system, it the data locality is not similar to a regular filesystem. The keys that are hierarchically close, ex: 2015/03/01 and 2015/03/02 do not necessarily live in the same place. Moreover, listing objects by treating them like a directory tree and wildcard pattern matching (as done in Lab 1 implementation) can result to be very slow.

We tried to be smart about this and use Amazon Java JDK, then parallelize the process using Spark Context. It took painfully long time to achieve a working setup, and even worse, in the end it did not bring us the performance improvement that we hoped for.

-*Caspar and Ozan*-