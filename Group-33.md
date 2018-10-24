<div>

<span class="c26"></span>

</div>

<span class="c33">Supercomputing for Big Data: Lab2 Analysis</span>

<span>Priya Sarkar | </span><span class="c2">Lex Meulenkamp </span>

<span class="c2"></span>

<span class="c27 c12">1.Processing the dataset</span>

<span class="c7">1.1 Server Configuration</span>

<span class="c2">To process the entire dataset using the solution from
lab 1 (rdd implementation), we used 21 c4.8xlarge core nodes, each with
36 vCore, 60 GiB memory and EBS Storage of 32 GiB.  </span>

<span class="c2"></span>

<span class="c7">1.2 Command to run spark application </span>

<span class="c2">spark-submit --deploy-mode cluster --conf
spark.executor.memory=45g --conf spark.driver.memory=45g --class
program.Rdd s3://lab2buc/parent/jars/rdd.jar</span>

<span class="c2"></span>

<span class="c7">1.3 Approach</span>

<span class="c2">The implementation of lab 1 code is as follows: For
every article in a day create a list of distinct keywords. Then for
every day, count the occurence of each keyword from the distinct
keywords list. Lastly, pick the top 10 keywords for each day.</span>

<span class="c2"></span>

<span class="c7">1.4 Analysis and Result</span>

<span class="c2">Using the RDD implementation from lab1, we observed
that it took 22 minutes to process the entire dataset using the
configuration mentioned in section 1.1. We observed that the calculation
of raw data was around 13
minutes.</span>

<span class="c5"> </span><span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 80.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image2.png)</span>

<span class="c2"></span>

<span class="c2">With rdd.foreach(println) the application ran in 22
minutes.</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 61.33px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image10.png)</span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 399.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image6.png)</span>

<span class="c2">Fig 1. Screenshot from Ganglia for RDD
Implementation</span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2">We also tried to process the entire dataset using the
dataframe implementation from lab 1 and were able to achieve the result
using 19 c4.8xlarge core nodes in 34 minutes.
</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 673.50px; height: 207.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image12.png)</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 644.50px; height: 386.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image16.png)</span>

<span class="c5">Fig
2.</span><span class="c15 c12"> </span><span class="c2">Screenshot from
Ganglia for DataFrame
Implementation</span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 818.67px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image5.png)</span>

<span class="c2">The above figure is the DAG visualization using the
dataframe implementation from lab1. </span>

<span class="c2"></span>

<span class="c12 c27">2. Tests and Analysis</span>

<span class="c12 c15">2.1 Test on Machine configuration</span>

<span class="c2">Our first focus was to check the solution from Lab 1
for RDD and Dataframe implementation on different machine configuration
while keeping the size of the data constant. We picked two machine
configurations, m4.large and
c4.8xlarge</span>

<span class="c11"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 81.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image9.png)</span>

<span class="c2">Fig 3. m4.large vs c4.8xlarge</span>

<span class="c2"></span>

<span class="c2">We observe from Fig 3. that c4.8xlarge machines far
outperformed the m4.large machines while processing data of the same
size. For example, the RDD implementation took only 3 minutes on one
c4.8xlarge machine, whereas it took 18 minutes on 4 m4.large machines,
which approximates to 72 minutes. From this observation, we decided to
proceed with c4.8xlarge machines for further tests. This can also be
seen from ganglia as shown below.
</span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 623.50px; height: 375.00px;">![]https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/(images/image3.png)</span>

<span class="c2">Fig 3. Processing on c4.8xlarge
machine</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 327.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image1.png)</span>

<span class="c2">Fig 5. Processing on m4.large machine</span>

<span class="c2"></span>

<span class="c2">From this we conclude that processing the entire
dataset is resource intensive and m4.large machines will not be
sufficient. After testing machine configurations, we shifted our focus
towards optimizing the code, both RDD and Dataframe implementations.
</span>

<span class="c2"></span>

<span class="c7">2.2 Test using CSV Parser</span>

<span class="c5">For the dataframe implementation in lab 1, we used
</span><span class="c5 c10">textfile()</span><span class="c5"> to read
the csv file and convert to the required format. We were reading and
processing the data using RDD and Dataframe for only the final
computation.  Now, we tried using csv parsers for two reasons. First, to
use pure Dataframe implementation and use column operations to convert
the data to the required format. Second, to utilise the functionality of
csv parser and not worry about edge cases that arise when reading using
</span><span class="c5 c10">textfile()</span><span class="c2">. </span>

<span class="c2"></span>

<span class="c2">In the first approach, each line was split using tab,
filtered for size greater than 24 and then formatted using user defined
function, row(). This approach used RDD to create the data to the
desired format. Only the final computation for top 10 topics was
performed using
Dataframe.</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 621.50px; height: 245.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image7.png)</span>

<span class="c2">Fig 6. RDD approach</span>

<span class="c2"></span>

<span class="c5">In the new approach, the file is read as a csv file and
formatted to dataframe. The
</span><span class="c5 c10">select()</span><span class="c5"> and
</span><span class="c5 c10">withColumn()</span><span class="c2"> were
available to format the data. Hence, Dataframe were used for complete
program.</span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 233.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image13.png)</span>

<span class="c2">Fig 7. CSV Parser
approach</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 62.67px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image15.png)</span>

<span class="c2">Fig 8. RDD vs CSV parser</span>

<span class="c2"></span>

<span class="c2">To test the new implementation using csv parser and no
other changes on Lab 1 code, we performed the tests shown in Fig 8. We
observed that the time taken to process 3 months worth data increased 3
times when using csv parser. We conclude that LAB1 solution performed
better than csv parser approach. To understand why this happened we
decided to look into how Spark executes the instructions. </span>

<span class="c2"></span>

<span class="c7">2.3 Physical plan </span>

<span class="c2">To understand how Spark decides and executes
operations, we looked at the Logical and Physical plans\[2\]\[3\] of two
implementations, namely lab 1 dataframe implementation and lab 1
dataframe implementation with csv parser.
</span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 622.00px; height: 301.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image8.png)</span>

<span class="c2">Fig 9. Logical and Physical plan of LAB1 dataframe
implementation</span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 624.00px; height: 309.50px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image14.png)</span>

<span class="c2">Fig 10. Logical and Physical plan of LAB1 dataframe
implementation with csv parser</span>

<span class="c2"></span>

<span class="c2">Based on our tests and a brief understanding from
\[2\]\[3\], we observed that using a csv parser for the same operation
involves 3 steps namely, Filescancsv, Filter and Project whereas without
the csv parser Scan ExistingRDD is the only step in the Physical Plan.
With this we conclude that for the given size of data (3 months worth),
the 3 steps in the Physical plan of Fig 10 is time consuming compared to
the one in Fig 9.</span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c7">2.4 Further Optimizations</span>

<span class="c2">Spark Submit: We tried to optimize our application by
trying out certain values for the spark options: num-executors,
executor-cores and executor-memory based on blog
\[1\].</span>

<span class="c2"> </span>

<span id="t.1f1201964a5d7beaef4389c6071b2c578691aaa4"></span><span id="t.0"></span>

|                                                                     |                                 |                                       |                                 |                                                                                      |
| ------------------------------------------------------------------- | ------------------------------- | ------------------------------------- | ------------------------------- | ------------------------------------------------------------------------------------ |
| <span class="c16">lab1 RDD with no changes</span>                   | <span class="c16">2015\*</span> | <span class="c16">4 c4.8xlarge</span> | <span class="c16">8 min</span>  | <span class="c16"></span>                                                            |
| <span class="c16">lab1 RDD with spark executors optimization</span> | <span class="c16">2015\*</span> | <span class="c16">4 c4.8xlarge</span> | <span class="c16">10 min</span> | <span class="c16">--num-executors 34 --executor-cores 5 --executor-memory 9G.</span> |

<span class="c2">Fig 11. Spark submit options</span>

<span class="c2"></span>

<span class="c2">Cache : Caching showed no progress in our test, It
actually made the applications slower. The CPU is the main bottleneck
according to our analysis of the Ganglia pictures, thus we didn’t assume
caching would make a big difference, and it showed in the results. It
was slower by 3
minutes.</span>

<span class="c2"></span>

<span id="t.35395f65dddedddb4dd1fe4ada8735dc2590d532"></span><span id="t.1"></span>

|                                                   |                                 |                                       |                                 |
| ------------------------------------------------- | ------------------------------- | ------------------------------------- | ------------------------------- |
| <span class="c16">lab1 RDD with no changes</span> | <span class="c16">2015\*</span> | <span class="c16">4 c4.8xlarge</span> | <span class="c16">8 min</span>  |
| <span class="c16">lab1 RDD with cache</span>      | <span class="c16">2015\*</span> | <span class="c16">4 c4.8xlarge</span> | <span class="c16">11 min</span> |

<span class="c2">Fig 12. Cache observation</span>

<span class="c2"></span>

<span class="c2">Map vs MapPartitions : Based on \[4\], we replaced two
usages of map (Fig 13) with mapPartitions (Fig 14). However, we observed
that for even a small set of data, the performance degraded - the time
taken to process 4 files increased 2x. So we decided not to implement
this change in the final code.
</span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2"></span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 471.50px; height: 368.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image4.png)</span>

<span class="c2">Fig 13 Code using
map()</span>

<span class="c2"></span>

<span class="c2"></span>

<span style="overflow: hidden; display: inline-block; margin: 0.00px 0.00px; border: 0.00px solid #000000; transform: rotate(0.00rad) translateZ(0px); -webkit-transform: rotate(0.00rad) translateZ(0px); width: 507.50px; height: 600.00px;">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2033/images/image11.png)</span>

<span class="c2">Fig 14. Code using mapPartitions()</span>

<span class="c2"></span>

<span class="c27 c12">3. References</span>

<span class="c5">\[1\] Distribution of executors, cores and memory for a
spark application running in Yarn. \[Online\].Available:
</span><span class="c14 c12 c31">[https://spoddutur.github.io/spark-notes/distribution\_of\_executors\_cores\_and\_memory\_for\_spark\_application.html](https://www.google.com/url?q=https://spoddutur.github.io/spark-notes/distribution_of_executors_cores_and_memory_for_spark_application.html&sa=D&ust=1540324387639000)</span><span class="c8">.
\[Accessed: 20-10-2018\].</span>

<span class="c8"></span>

<span class="c12">\[2 \] </span><span class="c5">Andrew
Or</span><span class="c5">, Understand your apache spark application
through visualization. Available:
</span><span class="c14 c12">[https://databricks.com/blog/2015/06/22/understanding-your-spark-application-through-visualization.html](https://www.google.com/url?q=https://databricks.com/blog/2015/06/22/understanding-your-spark-application-through-visualization.html&sa=D&ust=1540324387639000)</span><span class="c8"> \[Accessed:
20-10-2018\].</span>

<span class="c8"></span>

<span class="c12">\[3\] Understanding optimized logical plan in
spark</span><span class="c5">\[Online\].Available:
</span><span class="c12"> </span><span class="c12 c14">[https://blog.knoldus.com/understanding-optimize-logical-plan-in-spark/](https://www.google.com/url?q=https://blog.knoldus.com/understanding-optimize-logical-plan-in-spark/&sa=D&ust=1540324387640000)</span><span class="c8"> \[Accessed:
20-10-2018\].</span>

<span class="c8"></span>

<span class="c12">\[4\] </span><span class="c5 c32">why spark's
mapPartitions transformation is faster than map (calls your function
once/partition, not once/element)
\[Online\].Available:</span>

<span class="c14 c12">[https://martin.atlassian.net/wiki/spaces/lestermartin/blog/2016/05/19/67043332/why+spark+s+mapPartitions+transformation+is+faster+than+map+calls+your+function+once+partition+not+once+element](https://www.google.com/url?q=https://martin.atlassian.net/wiki/spaces/lestermartin/blog/2016/05/19/67043332/why%2Bspark%2Bs%2BmapPartitions%2Btransformation%2Bis%2Bfaster%2Bthan%2Bmap%2Bcalls%2Byour%2Bfunction%2Bonce%2Bpartition%2Bnot%2Bonce%2Belement&sa=D&ust=1540324387641000)</span><span class="c12"> \[Accessed:
20-10-2018\].</span>