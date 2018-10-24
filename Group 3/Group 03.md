# SUPER Fun and Computing :computer: :desktop_computer: :space_invader:

## First things first..

In our first Lab exercise, we were asked to implement RDD and DataFrame(DF) version of a Scala code which will read segments of [GDelt data](https://www.gdeltproject.org/data.html) and find the 10 most mentioned named entities in a day.
Although both our implementations were __good__, we made a mistake in estimating the time for the RDD implementation. Perhaps, due to other heavy proccesses that were running at the time
or some memory issues, we estimated that the time taken by our RDD implementation would grow exponentially with data. This is __WRONG__, as pointed out by Robin and Dorus, time for both implementations should grow approximately linearly.
When you are running in your local, depending on your code, both implementations should give comparable performances.

On re running the RDD implementation in our local machine during Lab 2, we saw the correct time estimate of both the implementations and it should look something like ![this](https://github.com/roynirmal/SuperComputing/blob/master/SBD-2018/Lab%202/RDDvDF.png). 

Of course, the relative performance will vary depending on your code but if you find any plot that looks super weird or super different than this, kill all processes in your local, clear cache and re run the implementations ! 


## RDD wins round 1

If you see the figure above, our RDD implementation performed better when we tested our codes in the local with the mentioned number of files. Naturally, our first instinct was to use the same in the AWS EMR cluster. Our first goal was to make sure we could process the entire dataset under 30 minutes using 20 c4.8xlarge machines. To put some context, we would get passing grade :tada: :confetti_ball: if we could process the entire dataset with the mentioned settings. We wanted to have the 6 points in our bag, before we headed out for the optimisation routines. 

Of course, we tested the scalability of our RDD implementation before processing all the data. This step is a __MUST__. Do not waste your credits - 300 USD (if both the partners have access to the free credits) might seem a lot, they can deplete fast with the slightest bit of wrong planning. 

First we used 3 nodes (1 master and 2 slaves) and ran our application on 50, 500 and 5000 files. The application took *22 seconds, 40 seconds and 250 seconds* respectively.  Additionally, we checked the horizontal scalability of our application too. We  processed  *5000  files  using  3,  5  and  10  c4.8xlarge  nodes*.   The  application  took  *250  seconds,  140 seconds and 81 seconds* respectively - indicating approximately a linear decrease in time until it starts to stagnate.  As a result, if we follow rule of proportionality we can expect 20 nodes to execute 5000 files in 40 seconds.  Which means, to process the entire dataset which contains around 120,000 files, our implementation will take around 960 seconds which is around 16 minutes. All good! We thought we have bagged the passing grades - created clusters, added path to the [gdelt s3 bucket]("s3a://gdelt-open-data/v2/gkg/*.csv"), added settings and steps, waited for clusters to run, waited for steps to finish executing and ...

## It Failed.. :confounded:

Yes, it failed. Initilly, it was due to memory issue and network timeout issues which prompted us to change the following configurations of our cluster:
* Increased Executor Memory to 3G, as without this additional memory, some tasks could not be executed
* Increased driver memory to 16G, so that node communication in map-reduce operations could occur as well as the saving operation
* Increased driver maxResultSize to 2050
* Increased executor heartbeat interval to 10000s
* Network Timeout to 120000s 

The previously mentioned errors were solved and the application ran successfully for 50,000 files but it was immensely slow for the entire dataset and we terminated the cluster when the running time crossed 30 minutes. On inspecting Ganglia, we observed a long period of no activity which was the reason why we had to increase executor heartbeat and network timeout to prevent the application from failing.

![img](https://github.com/roynirmal/SuperComputing/blob/master/SBD-2018/Lab%202/RDDG.JPG), 

It seemed quite inexplicable to us.  Furthermore, we checked Spark Stages to see the job that was slow and we observed that, again inexplicably, the bottleneck seemed to be a 'map' operation.  

To make our code more efficient we modified our code and replaced 'groupbyKey' with 'aggregatebyKey' to reduce shuffling. We also changed data serialization to Kryo, as suggested in the [apache spark documentation](https://spark.apache.org/docs/latest/tuning.html). The code modification made our application faster on 150 files in our local machine by 4 seconds, although the Kryo serialization did not have any significant effect. However, the problem on the EMR server with the entire dataset still persisted. :pensive: :persevere:

### Few thoughts on why the RDD failed :thinking:
The period where the nodes are apparently stopped is hard to explain. We think that there is some issue/delay with network communication. In our RDD code, we perform a sequence of map-reduce-map operations and there might be too much overhead in the driver to process the data sent from the first map and also to deal with the map output status requests in the reduce phase efficiently. We got the idea from a brilliant [blog](https://www.indix.com/blog/engineering/lessons-from-using-spark-to-process-large-amounts-of-data-part-i/), which we completely recommend to deal with errors in AWS. However we did not have time to verify this reason or solve the issue :timer_clock: . With additional research we also found that one reason that might delay the RDD application is the step where we save our data into a single file. We use a collect operation and this is a rather unsafe operation as data is sent to the driver(reference to the same [blog](https://www.indix.com/blog/engineering/lessons-from-using-spark-to-process-large-amounts-of-data-part-i/)). This would explain why we obtained an out of memory error on the driver node when running with fewer files which was at least temporarily solved by increasing the driver memory. 

Hence, we decided to use our DF implementation for processing the entire dataset. This is because, firstly changing the RDD implementation would mean restructuring our entire code :worried:. Secondly, the dataFrame does not follow the problematic sequence of map-reduce-map. And lastly, the DF implementation writes the output in several parallel files. 

## Our Second and Last Hope - DataFrames

We performed similar scalability experiments with DF as we did for the RDD on the AWS EMR cluster. The implementation took *24 seconds, 40 seconds and 137 seconds to process 50, 500 and 5000 files* respectively using 3 nodes. Thus, we observe that it scales better than the RDD implementation on the cluster. For the horizontal scalability it took *137 seconds, 87 seconds and 59 seconds with 3, 5 and 10 nodes* respectively, again much faster than the RDD implementation. This advantage of the DF over RDD in the cluster setting can be explained  by the former's distributed collections of data having a defined schema (structured format) which enables Spark to make data distribution and computation much more efficient with Dataframes/Datasets. The scability experiments are summarised in the following table:
 
  Experiment | Variables | RDD | DF
------------ | ------------ |------------ | -------------
__More Data__ | 50 files | 22 seconds | 24 seconds
(3 nodes  | 500 files | 40 seconds | 40 seconds 
fixed) | 5000 files | 250 seconds | 137 seconds
__More Nodes__ | 3 nodes | 250 seconds | 137 seconds
(5000 files | 5 nodes | 142 seconds | 87 seconds
fixed) | 10 nodes | 81 seconds | 59 seconds

Again, if you do the math, we expect our DF implementation to process 120,000 files in around 12 minutes with 20 nodes __GREAT NEWS!__. Initially being prompted by out of memory error we increased the driver memory to 2G and executor memory to 4G (we tried lesser configuration, but our application did not run). The application processed the entire dataset in 11 minutes, as anticipated, out of which 4 minutes were taken by the nodes to communicate and 7 minutes for the stages of the scala job. This is sufficiently below the allocated run time of 30 minutes and cost of 12 USD. Hence, we confirmed that our DF implementation is __SUCCESSFUL__ :tada: :smile: in the task of processing the entire GDelt dataset. __6 points in the bag !! :sunglasses:__ 

The Ganglia plot shows a nice peak, our proccess utilising more than 90% of the CPU Load. ![img](https://github.com/roynirmal/SuperComputing/blob/master/SBD-2018/Lab%202/DFG.JPG)

### A word of advice.. 

Make sure __NOT__ to take the performance results obtained in our local machine as the *ground truth*. They are a good indicator of the perofrmance of your code, but trusting the comparison blindly might lead to inaccurate performance estimates on the AWS EMR cluster ( we learnt it the hard way :nerd_face: ). There might be other unforeseeable problems too. Hence, before processing the entire dataset, perform scalabality experiments on the cluster too :floppy_disk: . 

## Optimisation Routine
Now we move on to our quest of finding a more efficient solution :runner:. Just to be honest, due to our failed RDD experiments :no_mouth: in the beginning (not the best planning in the history of planning), we ended up consuming a fair bit of credits. Hence while we started our optimisation routine we had a slight credit crunch, but we managed! 

From the analysis of the Ganglia plots, we realised two main things:
* the application is not memory-bound, and
* although the application seems to be CPU-bound, the CPU power is not being used to the fullest in some periods

thus there is room for improvement. In addition, we also analysed the code in order to find performance bottlenecks, but we believe that changing types/number of machines would have a larger impact on total cost so we only followed this route, due to time constraints.

In Lab1 we had decided to optimise computation time and total cost i.e. find a good balance between the two. Keeping that in mind, we planned a series of experiments aimed at increasing the amount of computation per node without increasing the run time too much. We considered changing the type of instances used, however since our application needed essentially good compute/price ratio, we ended up using __compute-optimized instances__ only, as increases in memory, for instance, would not translate into a smaller runtime. The results of the experiments are summarised in the table below:

 Desc. | Instance Type | vCPU | Memory (Gb) | #nodes | Cost/instance|Runtime(min) |Total Cost |Performance Measure*
 ------------ | ------------ |------------ | ------------- | ------------- | ------------- | ------------- | ------------- | -------------
Baseline | c4.8xlarge    | 36   | 60 |20|1.591  | 12 |6.36 | 0   
Less CPU power per machine      |   c4.2xlarge    | 8    |15          | 20        |0.398| 32 |__4.24__  | -0.13 
Fewer nodes | c4.8xlarge | 36   | 60  |10 | 1.591 | 17 | 4.51 | __-0.22__
Less CPU power per machine \& fewer nodes |c4.4xlarge | 16 |30 |15 | 0.796 | 22 | 4.38  | -0.20
More CPU power per machine \& fewer nodes | c5.18xlarge | 72 | 144 |10 |3.06 | 11 | 5.61|-0.11 


(*) (1-&#955;) Total Cost + &#955; Runtime, with &#955; = 0.1, on-demand cost/instance was used

## Thoughts that provoked our experiments :bulb:
### :one: What did our experiments show?
All the experiments were successful in decreasing total cost (here used as a proxy of used resources)! The cheapest alternative we found to the baseline run was to replace c4.8xlarge machines with c4.2xlarge machines. This is because they are 4 times cheaper but not 4 times slower - hence, better value for money :moneybag:.  As we predicted, the substantial decrease in memory of the c4.2xlarge machines was not harmful for the application to run. However, the runtime increases to 32 min, so the time requirement was not fulfilled :cry:

### :two: What if we use lesser number of c4.8xlarge nodes?
Next, we decided to take a different approach and increase the amount of computation per node by using the same baseline machines but half of the nodes. With this approach the cost decreased around 30% while the run time increased around 40%, still being under the 30 min threshold. An important thing we observed here was that the initial period of setting up communication of nodes is comparatively smaller to the actual time of computation! For this good tradeoff between total cost decrease and runtime increase, this alternative was the best in terms of our performance measure :tada:

### :three: The time-money dilemma
Hoping to combine these two strategies, we ran an experiment with 15 c4.4xlarge machines -a good middle ground, or so we thought! The total cost was indeed between those obtained before; however the decrease in the run time was not sufficient to make this experiment score better in terms of our performance measure (at least with &#955; = 0.1). Nevertheless, this experiment shows that the two strategies can be combined, with successful results, depending on which one we value more - time or money. 

### :four: Is more power the answer?
Previous experiments focused on decreasing total cost without increasing the runtime too much. Just of curiosity, for our last experiment we thought *what happens if we use more powerful nodes? will there be sufficient decrease of time?*. Now we used c5.18xlarge nodes but half the numbers, as this comparatively reduces the initial setting up time and the nodes are slightly busier in the largest computation chunk. You get the idea, right? Indeed this approach reduces the total cost, however it does not decrease the runtime considerably :pensive:. Perhaps the optimal tradeoff would be achieved with 3/4 fewer nodes in this setting (we leave that on *future research*).

### Take home message.. 
Our experiments show that the baseline configuration definitely does not use the resources efficiently, as experiments ran with fewer nodes or less CPU powerful machines are considerably cheaper without increasing the runtime substantially. It is also possible to make the application run faster using less resources overall. However, we do realise that in practice, it might be more difficult to use 10 c5.18xlarge machines than 20 c4.8xlarge ones if the company has its own hardware. However, in Amazon services these two alternatives are equally doable. Hope that helped! :angel:

