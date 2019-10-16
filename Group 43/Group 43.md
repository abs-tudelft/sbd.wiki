Getting started
===============

Written by Thomas Kluiters (4495594, tmkluiters)

Setting up EMR
--------------

To get started, I went ahead and followed the instructions of the lab
manual. I created a cluster with two m4.large cores and master node. I
had to modify some of the code in order to get it working with EMR
(instead of using files locally, I uploaded a file with links to the
location of the analysis files in the s3 bucket).

When I submitted my application JAR initially, it failed after the step
was submitted. After logging into the master node and looking at the
application logs it became apparent that I still had a local master node
in the configuration. After changing this the step completed.

In order to get a feel of how EMR worked I first did a step with 100
segments. This took about a minute to complete. I wanted to see if I was
truly using multiple nodes by scaling down to only one core node and
observing the elapsed time. This time the step took a bit longer to
complete.

I then set-up ganglia through foxyproy on chrome to visually track what
the usage was of my nodes.

Attempts
--------

After the initial successful attempts with 100 segments, I created a new
cluster with 20 c4.x8 large nodes to see if I would pass the requirement
of processing the entire dataset under 30 minutes.

After submitting the jar (which would now do all segments) I observed
weird behaviour on ganglia. It appeared that only my Master node was
utilized while the rest of the nodes remained idle. This continued over
the next 30 minutes and I cancelled the task through the SSH connection
(yarn kill). It also appeared that ganglia wasn't the best tool to
monitor exactly what was going on so I decided to use the built-in Spark
monitoring web view to observe how many tasks were assigned to each node
and what their status was.

This behaviour was weird to me, so I decided to run the analysis again,
but this time, on 10,000 segments. After doing this, the same happened,
the master node was busy yet the rest of the cluster was idle. However,
this time, after 5 minutes, suddenly, all clusters were utilized and the
analysis was performed in 2 minutes.

It seemed like the master node was reading all the files before passing
them to the rest of the cluster. In order to verify this, I ran another
step, this time, with 25,000 segments. The same happened: after 16
minutes suddenly the entire cluster processed the data under 3 minutes.

Clearly, the way in which I was reading files was not efficient, I
researched how files are read in Spark and came up with a few reasons
why my cluster was behaving like this:

1.  The files are too small, perhaps we can aggregate the data into a
    bigger file

2.  The master node is not utilizing all of it's cores / knowledge of
    the power of the cluster

3.  The way in which I am passing files is not Spark-Friendly

Resolution
==========

Based on my research I figured my problem was a combination of 2 and 3.
As no matter how big the files were, the individual nodes have to read
the files, not the master node. Furthermore, the master node never
showed full CPU utilization, so I also expected some configuration issue
to be playing a role in this.

Reading multiple files
----------------------

My approach for reading multiple files in lab 1 was quite simple, and
allowed me to control the amount of segments read: read the
gdeltv2gkg.txt file for $n$ amount of lines, and directly use these
files with spark.csv by joining each line with a comma. Instead of using
this method, I decided to use a glob pattern:
s3://gdelt-open-data/v2/gkg/\*.gkg.csv. I could also control which
segments I used by changing the glob pattern.

After using this glob pattern my Master Node was attempting to
redistribute the workload of reading the lines to the rest of the
cluster. Though, quickly, the job failed, as the master node crashed.
After investigating the logs it seemed like the master node was running
out of memory trying to use glob to read the bucket.

Increasing memory and utilization
---------------------------------

Thankfully, I already had a suspicion that my nodes were under utilized,
and also using less memory than they are allowed to use (solving the
problem in the section mentioned earlier). After some research this
appeared to be a common problem and amazon has a great future for EMR
clusters for this exact issue. There is a configuration parameter called
maximizeResourceAllocation, when set to true, this will automatically
set the memory and cpu limits of spark applications to the maximum of
the chosen machine (c4.x8 large in my case) such that enough memory is
left for the OS.

Results
=======

After applying the before-mentioned changes, I ran the entire dataset
with 20 c4.x8 large machines and obtained a result of 6 minutes. After
obtaining this result I tried multiple configurations of clusters,
though, creating new clusters cost me quite a bit of credit (due to
rounding of AWS). It is interesting to see that 20 nodes is cheaper than
5 nodes. Though, 10 nodes seem to be the most efficient price-wise.

Personally, my choice of configuration is 10 x c4.x8 large. It is the
cheaper alternative while still being able to process the entire dataset
in a reasonable time. If time is not an issue, then I'd opt for 20 times
m5.xlarge instances. I have also tried some smaller machines, however,
it is difficult to find a configuration that is still quick but does not
exceed the maximum spot-pricing instances.

|  Machines           |Time      |Est. Cost|
|  ------------------| --------- |--------------|
|  20 x c4.x8 large  | 5.9 min  | 1.00 dollars|
|  10 x c4.x8 large  | 11 min   | 0.91 dollars|
|  5 x c4.x8 large   | 26 min   | 1.08 dollars|
|  20 x m5.xlarge    | 30 min    |0.81 dollars|

**costs are according to lowest possible rates

Possible improvements
=====================

Using ganglia it is still possible to find some possible improvements on
the cluster. For example, we are not fully utilizing the entire cluster.
In the picture it can be seen that only 50 percent of the cores are
utilized. I have tried many configurations and flags, but could not get
this number up (and I was worried I was running out of credits).

![Under utilized resources](./Group%2043/juUfn4u.png){width="10cm" height="10cm"}
